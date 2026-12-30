"""Tests for sending requests and for what each result proves."""

import json
import logging
import traceback
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from functools import partial

import httpx
import pytest
from fake_clock import FakeClock

import bluesky_blocker
from bluesky_blocker.limits import LimitHeaders
from bluesky_blocker.xrpc import (
    MAXIMUM_READS,
    READ_WINDOW,
    ExpiredTokenError,
    ProvenToken,
    RateLimitedError,
    RejectedError,
    UncertainError,
    XrpcClient,
    XrpcError,
    XrpcResult,
)

NOW = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
SECOND = timedelta(seconds=1)
MINUTE = timedelta(minutes=1)
HOUR = timedelta(hours=1)

PDS = "https://pds.example"
READ_METHOD = "com.atproto.repo.getRecord"
WRITE_METHOD = "com.atproto.repo.applyWrites"
TOKEN = "synthetic.access-token"
PASSWORD = "synthetic-password"

LIMIT = LimitHeaders(remaining=4_400, reset_at=NOW + HOUR)
LIMIT_HEADERS = {
    "RateLimit-Remaining": "4400",
    "RateLimit-Reset": str(int((NOW + HOUR).timestamp())),
}

Handler = Callable[[httpx.Request], httpx.Response]


class DroppedBody(httpx.SyncByteStream):
    """A response body whose connection fails after the first bytes."""

    def __iter__(self) -> Iterator[bytes]:
        yield b'{"results": '
        raise httpx.ReadError("synthetic failure")


def make_client(handler: Handler, clock: FakeClock | None = None) -> XrpcClient:
    return XrpcClient(clock or FakeClock(NOW), httpx.MockTransport(handler))


def answer(response: httpx.Response) -> XrpcClient:
    """Return a client whose every request gets this response."""
    return make_client(lambda request: response)


def fail(error: Exception) -> XrpcClient:
    """Return a client whose every request fails without a response."""

    def raise_error(request: httpx.Request) -> httpx.Response:
        raise error

    return make_client(raise_error)


def read(client: XrpcClient) -> XrpcResult:
    return client.query(PDS, READ_METHOD, {"rkey": "3aaaaaaaaaaaa"})


def write(client: XrpcClient) -> XrpcResult:
    return client.call_procedure(PDS, WRITE_METHOD, body={"writes": []}, token=TOKEN)


def test_successful_response_returns_its_object_and_limit() -> None:
    client = answer(httpx.Response(200, headers=LIMIT_HEADERS, json={"results": []}))

    result = write(client)

    assert result.body == {"results": []}
    assert result.limit == LIMIT


def test_query_sends_its_parameters_without_credentials() -> None:
    requests: list[httpx.Request] = []

    def record(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json={})

    make_client(record).query(PDS, READ_METHOD, {"repo": "did:plc:alice", "limit": 100})

    [request] = requests
    assert request.method == "GET"
    assert request.url.copy_with(query=None) == f"{PDS}/xrpc/{READ_METHOD}"
    assert dict(request.url.params) == {"repo": "did:plc:alice", "limit": "100"}
    assert "Authorization" not in request.headers
    assert request.headers["User-Agent"] == f"bluesky-blocker/{bluesky_blocker.__version__}"
    assert set(request.extensions["timeout"].values()) == {30}


def test_procedure_sends_its_body_and_token() -> None:
    requests: list[httpx.Request] = []

    def record(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json={})

    client = make_client(record)
    client.call_procedure(PDS, WRITE_METHOD, body={"repo": "did:plc:alice"}, token=TOKEN)
    client.call_procedure(PDS, "com.atproto.server.refreshSession", token=TOKEN)

    with_body, without_body = requests
    assert with_body.method == without_body.method == "POST"
    assert with_body.url == f"{PDS}/xrpc/{WRITE_METHOD}"
    assert json.loads(with_body.content) == {"repo": "did:plc:alice"}
    assert with_body.headers["Content-Type"] == "application/json"
    assert with_body.headers["Authorization"] == f"Bearer {TOKEN}"
    # The PDS refuses a body that a procedure does not expect.
    assert without_body.content == b""
    assert "Content-Type" not in without_body.headers


@pytest.mark.parametrize("status", [400, 401])
@pytest.mark.parametrize("name", ["ExpiredToken", "InvalidToken"])
def test_http_400_expired_token_is_not_a_rejection(status: int, name: str) -> None:
    client = answer(httpx.Response(status, headers=LIMIT_HEADERS, json={"error": name}))

    with pytest.raises(ExpiredTokenError) as caught:
        write(client)

    assert not isinstance(caught.value, RejectedError)
    assert caught.value.limit == LIMIT


@pytest.mark.parametrize(
    "response",
    [
        pytest.param(
            httpx.Response(401, headers=LIMIT_HEADERS, json={"error": "AuthMissing"}),
            id="other-name",
        ),
        pytest.param(httpx.Response(401, headers=LIMIT_HEADERS, text="<html>"), id="no-name"),
    ],
)
def test_any_401_for_a_token_is_an_expired_token(response: httpx.Response) -> None:
    with pytest.raises(ExpiredTokenError) as caught:
        write(answer(response))

    assert caught.value.limit == LIMIT


def test_401_without_a_token_is_a_rejection() -> None:
    client = answer(httpx.Response(401, json={"error": "AuthenticationRequired"}))

    with pytest.raises(RejectedError) as caught:
        client.call_procedure(PDS, "com.atproto.server.createSession", body={})

    assert caught.value.name == "AuthenticationRequired"


@pytest.mark.parametrize("send", [read, write])
def test_client_error_with_a_name_is_a_rejection(send: Callable[[XrpcClient], XrpcResult]) -> None:
    client = answer(httpx.Response(400, headers=LIMIT_HEADERS, json={"error": "InvalidRequest"}))

    with pytest.raises(RejectedError) as caught:
        send(client)

    assert caught.value.status == 400
    assert caught.value.name == "InvalidRequest"
    assert caught.value.limit == LIMIT


@pytest.mark.parametrize(
    "response",
    [
        pytest.param(httpx.Response(403, headers=LIMIT_HEADERS, text="<html>"), id="not-json"),
        pytest.param(
            httpx.Response(404, headers=LIMIT_HEADERS, json={"message": "x"}), id="no-name"
        ),
        pytest.param(httpx.Response(400, headers=LIMIT_HEADERS, json={"error": 7}), id="number"),
    ],
)
def test_client_error_without_a_name_is_uncertain_only_for_a_procedure(
    response: httpx.Response,
) -> None:
    with pytest.raises(UncertainError) as uncertain:
        write(answer(response))
    with pytest.raises(RejectedError) as rejected:
        read(answer(response))

    assert uncertain.value.limit == LIMIT
    assert rejected.value.status == response.status_code
    assert rejected.value.name is None


@pytest.mark.parametrize(
    ("message", "expected_message"), [("No such record", "No such record"), (7, None)]
)
def test_rejected_read_keeps_the_message(message: object, expected_message: str | None) -> None:
    response = httpx.Response(400, json={"error": "RecordNotFound", "message": message})

    with pytest.raises(RejectedError) as caught:
        read(answer(response))

    assert caught.value.name == "RecordNotFound"
    assert caught.value.message == expected_message


@pytest.mark.parametrize(
    ("make_client_that_fails", "expected_reason"),
    [
        pytest.param(
            lambda: answer(httpx.Response(400, json={"error": "RecordNotFound"})),
            "HTTP 400 RecordNotFound",
            id="error-name",
        ),
        pytest.param(lambda: answer(httpx.Response(502)), "HTTP 502", id="status-only"),
        pytest.param(
            lambda: answer(httpx.Response(200)), "HTTP 200 without a JSON object", id="no-object"
        ),
        pytest.param(
            lambda: answer(httpx.Response(200, stream=DroppedBody())),
            "ReadError",
            id="dropped-connection",
        ),
        pytest.param(
            lambda: fail(httpx.ConnectTimeout("synthetic timeout")), "ConnectTimeout", id="timeout"
        ),
    ],
)
def test_error_text_names_the_request_and_the_reason(
    make_client_that_fails: Callable[[], XrpcClient], expected_reason: str
) -> None:
    with pytest.raises(XrpcError) as caught:
        read(make_client_that_fails())

    # The query is absent, because it can name an account.
    assert str(caught.value) == f"GET {PDS}/xrpc/{READ_METHOD}: {expected_reason}"


@pytest.mark.parametrize(
    "timeout",
    [httpx.ConnectTimeout, httpx.WriteTimeout, httpx.ReadTimeout, httpx.PoolTimeout],
)
def test_timeout_is_uncertain(timeout: type[httpx.TimeoutException]) -> None:
    with pytest.raises(UncertainError) as caught:
        write(fail(timeout("synthetic timeout")))

    assert caught.value.limit is None


@pytest.mark.parametrize("failure", [httpx.ConnectError, httpx.RemoteProtocolError])
def test_failed_connection_is_uncertain(failure: type[httpx.TransportError]) -> None:
    with pytest.raises(UncertainError):
        write(fail(failure("synthetic failure")))


@pytest.mark.parametrize(
    "make_response",
    [
        pytest.param(lambda: httpx.Response(500, headers=LIMIT_HEADERS), id="server-error"),
        pytest.param(
            lambda: httpx.Response(502, headers=LIMIT_HEADERS, json={"error": "InvalidToken"}),
            id="server-error-with-a-client-error-name",
        ),
        pytest.param(lambda: httpx.Response(408, headers=LIMIT_HEADERS), id="timeout-status"),
        pytest.param(
            lambda: httpx.Response(202, headers=LIMIT_HEADERS, json={}), id="unexpected-success"
        ),
        pytest.param(lambda: httpx.Response(200, headers=LIMIT_HEADERS), id="empty-body"),
        pytest.param(
            lambda: httpx.Response(200, headers=LIMIT_HEADERS, text='{"results"'),
            id="truncated-body",
        ),
        pytest.param(
            lambda: httpx.Response(200, headers=LIMIT_HEADERS, content=b"[" * 200_000),
            id="deeply-nested-body",
        ),
        pytest.param(
            lambda: httpx.Response(200, headers=LIMIT_HEADERS, json=[]), id="body-not-an-object"
        ),
        pytest.param(
            lambda: httpx.Response(200, headers=LIMIT_HEADERS, stream=DroppedBody()),
            id="connection-dropped-in-the-body",
        ),
        pytest.param(
            lambda: httpx.Response(400, headers=LIMIT_HEADERS, stream=DroppedBody()),
            id="connection-dropped-in-an-error",
        ),
    ],
)
def test_response_that_proves_nothing_is_uncertain(
    make_response: Callable[[], httpx.Response],
) -> None:
    with pytest.raises(UncertainError) as caught:
        write(answer(make_response()))

    assert caught.value.limit == LIMIT


def test_redirect_is_uncertain_and_not_followed() -> None:
    requested_hosts: list[str] = []

    def redirect(request: httpx.Request) -> httpx.Response:
        requested_hosts.append(request.url.host)
        location = {"Location": f"https://other.example{request.url.path}"}
        return httpx.Response(307, headers=LIMIT_HEADERS | location)

    with pytest.raises(UncertainError) as caught:
        write(make_client(redirect))

    assert requested_hosts == ["pds.example"]
    assert caught.value.limit == LIMIT


@pytest.mark.parametrize(
    "headers",
    [
        pytest.param({}, id="missing"),
        pytest.param({"RateLimit-Remaining": "4400"}, id="no-reset"),
        pytest.param({"RateLimit-Reset": LIMIT_HEADERS["RateLimit-Reset"]}, id="no-remaining"),
        pytest.param(LIMIT_HEADERS | {"RateLimit-Remaining": "many"}, id="remaining-not-a-number"),
        pytest.param(LIMIT_HEADERS | {"RateLimit-Remaining": "-1"}, id="negative-remaining"),
        pytest.param(LIMIT_HEADERS | {"RateLimit-Reset": "soon"}, id="reset-not-a-number"),
        pytest.param(LIMIT_HEADERS | {"RateLimit-Reset": "9" * 400}, id="reset-too-large"),
    ],
)
def test_incomplete_limit_headers_are_ignored(headers: dict[str, str]) -> None:
    result = write(answer(httpx.Response(200, headers=headers, json={})))

    assert result.limit is None


@pytest.mark.parametrize(
    "headers",
    [
        pytest.param({}, id="missing"),
        pytest.param({"RateLimit-Remaining": "4400"}, id="remaining-only"),
        pytest.param({"Retry-After": "soon", "RateLimit-Reset": "later"}, id="malformed"),
        pytest.param({"Retry-After": "9" * 400}, id="too-large"),
    ],
)
def test_rate_limited_response_without_headers_gets_a_reset_time(headers: dict[str, str]) -> None:
    with pytest.raises(RateLimitedError) as caught:
        write(answer(httpx.Response(429, headers=headers)))

    assert caught.value.limit == LimitHeaders(remaining=0, reset_at=NOW + 10 * MINUTE)


@pytest.mark.parametrize(
    ("headers", "expected_wait"),
    [
        pytest.param(LIMIT_HEADERS, HOUR, id="reset-only"),
        pytest.param({"Retry-After": "90"}, 90 * SECOND, id="seconds"),
        pytest.param({"Retry-After": "Fri, 02 Jan 2026 03:06:05 GMT"}, 2 * MINUTE, id="date"),
        pytest.param(
            {"Retry-After": "Fri Jan  2 03:06:05 2026"}, 2 * MINUTE, id="date-without-a-zone"
        ),
        pytest.param(
            {"Retry-After": "Fri, 02 Jan 2026 04:06:05 +0100"}, 2 * MINUTE, id="date-with-an-offset"
        ),
        pytest.param(LIMIT_HEADERS | {"Retry-After": "60"}, HOUR, id="reset-is-later"),
        pytest.param(LIMIT_HEADERS | {"Retry-After": "7200"}, 2 * HOUR, id="retry-is-later"),
        pytest.param(LIMIT_HEADERS | {"Retry-After": "soon"}, HOUR, id="malformed-retry"),
    ],
)
def test_rate_limited_response_uses_the_later_time(
    headers: dict[str, str], expected_wait: timedelta
) -> None:
    with pytest.raises(RateLimitedError) as caught:
        write(answer(httpx.Response(429, headers=headers)))

    assert caught.value.limit == LimitHeaders(remaining=0, reset_at=NOW + expected_wait)


@pytest.mark.parametrize(
    ("headers", "expected_wait"),
    [
        pytest.param({"RateLimit-Reset": "0"}, MINUTE, id="reset-has-passed"),
        pytest.param({"Retry-After": "0"}, MINUTE, id="retry-now"),
        pytest.param({"Retry-After": "59"}, MINUTE, id="just-below-the-minimum"),
        pytest.param({"Retry-After": "61"}, MINUTE + SECOND, id="just-above-the-minimum"),
    ],
)
def test_rate_limited_response_waits_at_least_a_minute(
    headers: dict[str, str], expected_wait: timedelta
) -> None:
    with pytest.raises(RateLimitedError) as caught:
        write(answer(httpx.Response(429, headers=headers)))

    assert caught.value.limit == LimitHeaders(remaining=0, reset_at=NOW + expected_wait)


def test_reads_from_one_server_are_limited() -> None:
    clock = FakeClock(NOW)
    read_times: list[datetime] = []

    def record_time(request: httpx.Request) -> httpx.Response:
        read_times.append(clock.time)
        clock.time += timedelta(milliseconds=1)
        return httpx.Response(200, json={})

    client = make_client(record_time, clock)
    for _ in range(3 * MAXIMUM_READS):
        read(client)

    # The first ones do not wait, and no window ever has more than the maximum.
    assert read_times[MAXIMUM_READS - 1] - NOW < SECOND
    later_times = read_times[MAXIMUM_READS:]
    assert all(
        later - earlier >= READ_WINDOW
        for earlier, later in zip(read_times, later_times, strict=False)
    )
    assert read_times[-1] - NOW < 3 * READ_WINDOW


def test_each_server_has_its_own_limit() -> None:
    clock = FakeClock(NOW)
    client = make_client(lambda request: httpx.Response(200, json={}), clock)

    for _ in range(MAXIMUM_READS):
        read(client)
    client.fetch_document("https://directory.example", "/did:plc:alice")

    assert clock.time == NOW


def test_failed_reads_count_toward_the_limit() -> None:
    clock = FakeClock(NOW)
    client = make_client(lambda request: httpx.Response(500), clock)

    for _ in range(MAXIMUM_READS + 1):
        with pytest.raises(UncertainError):
            read(client)

    assert clock.time - NOW == READ_WINDOW


def test_slow_reads_do_not_wait() -> None:
    clock = FakeClock(NOW)

    def respond_slowly(request: httpx.Request) -> httpx.Response:
        clock.time += SECOND
        return httpx.Response(200, json={})

    client = make_client(respond_slowly, clock)
    for _ in range(2 * MAXIMUM_READS):
        read(client)

    assert clock.time - NOW == 2 * MAXIMUM_READS * SECOND


def test_clock_set_back_delays_reads_only_once() -> None:
    clock = FakeClock(NOW)
    client = make_client(lambda request: httpx.Response(200, json={}), clock)
    for _ in range(MAXIMUM_READS):
        read(client)
    clock.time = NOW - HOUR

    for _ in range(MAXIMUM_READS):
        read(client)

    assert clock.time == NOW - HOUR + READ_WINDOW


def test_writes_do_not_count_as_reads() -> None:
    clock = FakeClock(NOW)
    client = make_client(lambda request: httpx.Response(200, json={}), clock)

    for _ in range(MAXIMUM_READS):
        write(client)
        read(client)

    assert clock.time == NOW


@pytest.mark.parametrize(
    "origin",
    [
        "http://pds.example",
        "pds.example",
        "https://",
        "https://pds.example/",
        "https://pds.example/path",
        "https://pds.example?query",
        "https://user:password@pds.example",
        "https://pds.example\n",
    ],
)
def test_address_must_be_an_https_origin(origin: str) -> None:
    client = answer(httpx.Response(200, json={}))

    with pytest.raises(ValueError, match="https"):
        client.query(origin, READ_METHOD, {})
    with pytest.raises(ValueError, match="https"):
        client.fetch_document(origin, "/did:plc:alice")
    with pytest.raises(ValueError, match="https"):
        client.call_procedure(origin, WRITE_METHOD, token=TOKEN)


def test_port_is_part_of_an_origin() -> None:
    result = answer(httpx.Response(200, json={"port": True})).query(f"{PDS}:8443", READ_METHOD, {})

    assert result.body == {"port": True}


ECHO = f"{TOKEN} {PASSWORD}"


@pytest.mark.parametrize(
    "make_client_that_fails",
    [
        pytest.param(
            lambda: fail(httpx.LocalProtocolError(f"Illegal header value b'Bearer {ECHO}'")),
            id="transport-error",
        ),
        pytest.param(
            lambda: answer(httpx.Response(200, stream=DroppedBody())), id="dropped-connection"
        ),
        pytest.param(lambda: answer(httpx.Response(200, text=f'{{"{ECHO}"')), id="malformed-body"),
        pytest.param(lambda: answer(httpx.Response(500, text=ECHO)), id="server-error"),
        pytest.param(
            lambda: answer(httpx.Response(429, json={"error": "RateLimit", "message": ECHO})),
            id="rate-limited",
        ),
        pytest.param(
            lambda: answer(httpx.Response(401, json={"error": "ExpiredToken", "message": ECHO})),
            id="expired-token",
        ),
        pytest.param(
            lambda: answer(httpx.Response(400, json={"error": "InvalidRequest", "message": ECHO})),
            id="rejection-message",
        ),
        pytest.param(lambda: answer(httpx.Response(400, json={"error": TOKEN})), id="error-name"),
    ],
)
def test_errors_do_not_contain_tokens(
    make_client_that_fails: Callable[[], XrpcClient], caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    client = make_client_that_fails()

    with pytest.raises(XrpcError) as caught:
        client.call_procedure(PDS, WRITE_METHOD, body={"password": PASSWORD}, token=TOKEN)

    error = caught.value
    # An httpx error would give access to the request, even if its own text is harmless.
    assert error.__cause__ is None
    assert error.__context__ is None
    visible_text = "".join(
        [*traceback.format_exception(error), repr(error), repr(vars(error)), caplog.text]
    )
    assert TOKEN not in visible_text
    assert PASSWORD not in visible_text


@pytest.mark.parametrize("ending", ["\n", " ", "\u00e9"])
def test_token_that_no_header_can_hold_is_not_repeated(ending: str) -> None:
    client = answer(httpx.Response(200, json={}))

    with pytest.raises(ValueError, match="token") as caught:
        client.call_procedure(PDS, WRITE_METHOD, token=TOKEN + ending)

    assert caught.value.__context__ is None
    assert TOKEN not in repr(caught.value)


def test_password_with_undecodable_bytes_is_sent() -> None:
    # An environment variable with bytes that are not UTF-8 has such characters. The encoding
    # error would hold the whole body.
    password = f"{PASSWORD}\udcff"
    bodies: list[bytes] = []

    def record(request: httpx.Request) -> httpx.Response:
        bodies.append(request.content)
        return httpx.Response(200, json={})

    make_client(record).call_procedure(PDS, WRITE_METHOD, body={"password": password})

    assert [json.loads(body) for body in bodies] == [{"password": password}]


def test_result_repr_does_not_contain_tokens() -> None:
    result = write(answer(httpx.Response(200, json={"accessJwt": TOKEN})))

    assert result.body == {"accessJwt": TOKEN}
    assert TOKEN not in repr(result)


def make_proof(nonce: str | None) -> str:
    return f"proof-with-{nonce}"


def test_form_is_sent_again_with_the_nonce_that_the_server_wants() -> None:
    proofs: list[str] = []

    def handle(request: httpx.Request) -> httpx.Response:
        proofs.append(request.headers["DPoP"])
        assert request.content == b"code=synthetic+code"
        if len(proofs) == 1:
            headers = {"DPoP-Nonce": "nonce-1"}
            return httpx.Response(400, json={"error": "use_dpop_nonce"}, headers=headers)
        return httpx.Response(200, json={"a": 1}, headers={"DPoP-Nonce": "nonce-2"})

    client = make_client(handle)
    for _ in range(2):
        form = {"code": "synthetic code"}
        assert client.post_form(
            "https://auth.example/token", partial(dict, form), prove=make_proof
        ).body == {"a": 1}
    assert proofs == ["proof-with-None", "proof-with-nonce-1", "proof-with-nonce-2"]


def test_nonce_belongs_to_one_server() -> None:
    proofs: list[str] = []

    def handle(request: httpx.Request) -> httpx.Response:
        proofs.append(request.headers["DPoP"])
        return httpx.Response(201, headers={"DPoP-Nonce": f"from-{request.url.host}"})

    client = make_client(handle)
    for host in ("a.example", "b.example", "a.example"):
        assert client.post_form(f"https://{host}/x", dict, prove=make_proof).body == {}
    assert proofs == ["proof-with-None", "proof-with-None", "proof-with-from-a.example"]


def test_failed_form_is_not_sent_again() -> None:
    requests: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(302, headers={"Location": "https://other.example/"})

    with pytest.raises(UncertainError):
        make_client(handle).post_form("https://auth.example/token", dict, prove=make_proof)
    assert len(requests) == 1


@pytest.mark.parametrize(
    "url",
    ["http://auth.example/token", "https://auth.example/token?a=1", "https://a@auth.example/token"],
)
def test_form_needs_a_plain_https_address(url: str) -> None:
    with pytest.raises(ValueError, match="not an https address"):
        answer(httpx.Response(200)).post_form(url, dict, prove=make_proof)


def test_write_with_a_proven_token_uses_the_nonce_in_the_challenge() -> None:
    requests: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if len(requests) == 1:
            challenge = 'DPoP algs="ES256", error="use_dpop_nonce", error_description="synthetic"'
            headers = {"WWW-Authenticate": challenge, "DPoP-Nonce": "nonce-1"}
            return httpx.Response(401, headers=headers)
        return httpx.Response(200, json={"results": []})

    token = ProvenToken(text=TOKEN, prove=lambda url, nonce: f"{url}-{nonce}")
    client = make_client(handle)
    client.call_procedure(PDS, WRITE_METHOD, body={"repo": "a"}, token=token)

    url = f"{PDS}/xrpc/{WRITE_METHOD}"
    assert [request.headers["DPoP"] for request in requests] == [f"{url}-None", f"{url}-nonce-1"]
    assert {request.headers["Authorization"] for request in requests} == {f"DPoP {TOKEN}"}
    assert {request.content for request in requests} == {b'{"repo": "a"}'}
    assert TOKEN not in repr(token)


@pytest.mark.parametrize("status", [401, 500])
def test_write_with_another_problem_is_sent_once(status: int) -> None:
    requests: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        challenge = 'DPoP error="invalid_token"' if status == 401 else 'error="use_dpop_nonce"'
        return httpx.Response(status, headers={"WWW-Authenticate": challenge})

    token = ProvenToken(text=TOKEN, prove=lambda url, nonce: "proof")
    with pytest.raises(ExpiredTokenError if status == 401 else UncertainError):
        make_client(handle).call_procedure(PDS, WRITE_METHOD, token=token)
    assert len(requests) == 1
