"""Tests for signing in with OAuth, against a server that checks every proof."""

import json
import traceback
from base64 import urlsafe_b64decode
from datetime import UTC, datetime, timedelta
from hashlib import sha256

import httpx
import pytest
from fake_clock import FakeClock
from fake_oauth import FakeOAuthServer
from fake_pds import FakeBluesky

from bluesky_blocker.dpop import SessionKey, encode_base64url
from bluesky_blocker.oauth import (
    CALLBACK,
    Account,
    OAuthSession,
    PendingSignIn,
    SessionEndedError,
    SignInError,
    WrongAddressError,
    end_session,
    finish_sign_in,
    read_code,
    refresh_session,
    start_sign_in,
)
from bluesky_blocker.xrpc import RejectedError, UncertainError, XrpcClient

NOW = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
OWNER = Account(did=FakeBluesky.did, handle=FakeBluesky.handle)


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock(NOW)


@pytest.fixture
def server(clock: FakeClock) -> FakeOAuthServer:
    return FakeOAuthServer(FakeBluesky(clock), clock)


@pytest.fixture
def client(server: FakeOAuthServer) -> XrpcClient:
    return server.make_client()


def start(client: XrpcClient, clock: FakeClock) -> PendingSignIn:
    return start_sign_in(client, clock, OWNER, FakeBluesky.origin)


def sign_in(server: FakeOAuthServer, client: XrpcClient, clock: FakeClock) -> OAuthSession:
    pending = start(client, clock)
    return finish_sign_in(client, clock, pending, read_code(pending, server.approve(pending.link)))


def test_sign_in_gives_a_session_of_two_weeks(
    server: FakeOAuthServer, client: XrpcClient, clock: FakeClock
) -> None:
    pending = start(client, clock)
    code = read_code(pending, server.approve(pending.link))
    clock.sleep(60)
    exchanged_at = clock.now()
    session = finish_sign_in(client, clock, pending, code)

    assert session.account == OWNER
    assert session.issuer == server.issuer
    assert server.live_refresh_tokens == [session.refresh_token]
    assert session.access_expires_at == exchanged_at + timedelta(seconds=3_599)
    assert session.ends_at == exchanged_at + timedelta(weeks=2)


def test_only_the_permission_to_change_blocks_is_asked_for(
    server: FakeOAuthServer, client: XrpcClient, clock: FakeClock
) -> None:
    start(client, clock)

    ((name, form),) = server.forms
    assert name == "par"
    assert form["scope"] == "atproto repo:app.bsky.graph.block"
    assert form["login_hint"] == OWNER.handle


def test_changed_nonce_does_not_stop_a_sign_in(
    server: FakeOAuthServer, client: XrpcClient, clock: FakeClock
) -> None:
    pending = start(client, clock)
    code = read_code(pending, server.approve(pending.link))
    server.change_nonce()

    assert finish_sign_in(client, clock, pending, code).account == OWNER


def test_nonce_that_is_refused_twice_is_an_error(server: FakeOAuthServer, clock: FakeClock) -> None:
    requests: list[httpx.Request] = []

    def refuse_forms(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            return server.handle(request)
        requests.append(request)
        return httpx.Response(400, json={"error": "use_dpop_nonce"})

    client = XrpcClient(clock, httpx.MockTransport(refuse_forms))
    with pytest.raises(RejectedError, match="use_dpop_nonce"):
        start(client, clock)
    assert len(requests) == 2


@pytest.mark.parametrize("wrapping", ["{}", "  {}\n", '"{}"', "'{}'\n", "<{}>"])
def test_code_is_read_from_a_pasted_address(
    server: FakeOAuthServer, client: XrpcClient, clock: FakeClock, wrapping: str
) -> None:
    pending = start(client, clock)

    assert read_code(pending, wrapping.format(server.approve(pending.link))) == "code-0"


@pytest.mark.parametrize(
    "address",
    [
        "",
        "code-0",
        "https://bsky.social/oauth/authorize?request_uri=urn",
        CALLBACK,
        f"{CALLBACK}?",
        f"{CALLBACK}.example?state=x&iss=y&code=z",
    ],
)
def test_other_text_is_not_an_address(client: XrpcClient, clock: FakeClock, address: str) -> None:
    with pytest.raises(WrongAddressError):
        read_code(start(client, clock), address)


@pytest.mark.parametrize("missing", ["iss", "state", "code"])
def test_address_that_was_cut_off_can_be_pasted_again(
    server: FakeOAuthServer, client: XrpcClient, clock: FakeClock, missing: str
) -> None:
    pending = start(client, clock)

    with pytest.raises(WrongAddressError, match="not complete"):
        read_code(pending, server.approve(pending.link, **{missing: None}))


def test_address_of_another_sign_in_is_refused(
    server: FakeOAuthServer, client: XrpcClient, clock: FakeClock
) -> None:
    first, second = start(client, clock), start(client, clock)

    with pytest.raises(WrongAddressError, match="another sign-in"):
        read_code(second, server.approve(first.link))


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"iss": "https://other.example"}, "not from the server"),
        ({"code": None, "error": "access_denied"}, "was refused"),
        ({"code": None, "error": "server_error"}, "could not complete"),
    ],
)
def test_refused_sign_in_cannot_be_pasted_again(
    server: FakeOAuthServer,
    client: XrpcClient,
    clock: FakeClock,
    changes: dict[str, str | None],
    message: str,
) -> None:
    pending = start(client, clock)

    with pytest.raises(SignInError, match=message) as error_info:
        read_code(pending, server.approve(pending.link, **changes))
    assert not isinstance(error_info.value, WrongAddressError)


def test_code_works_once(server: FakeOAuthServer, client: XrpcClient, clock: FakeClock) -> None:
    pending = start(client, clock)
    code = read_code(pending, server.approve(pending.link))
    finish_sign_in(client, clock, pending, code)

    with pytest.raises(SignInError, match="refused the code") as error_info:
        finish_sign_in(client, clock, pending, code)
    assert code not in "".join(traceback.format_exception(error_info.value))


def test_other_rejection_of_the_code_is_not_called_an_old_code(
    server: FakeOAuthServer, client: XrpcClient, clock: FakeClock
) -> None:
    pending = start(client, clock)
    server.answers["token"] = httpx.Response(400, json={"error": "invalid_client"})

    with pytest.raises(RejectedError, match="invalid_client"):
        finish_sign_in(client, clock, pending, "code-0")


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"sub": "did:plc:other"}, "another account"),
        ({"sub": None}, "another account"),
        ({"scope": "atproto"}, "permission"),
        ({"scope": "atproto repo:app.bsky.graph.follow"}, "permission"),
        ({"scope": None}, "permission"),
    ],
)
def test_wrong_session_is_ended_at_once(
    server: FakeOAuthServer,
    client: XrpcClient,
    clock: FakeClock,
    changes: dict[str, object],
    message: str,
) -> None:
    server.token_changes = changes

    with pytest.raises(SignInError, match=message):
        sign_in(server, client, clock)
    assert server.live_refresh_tokens == []
    assert server.forms[-1][0] == "revoke"


@pytest.mark.parametrize(
    "changes",
    [
        {"access_token": None},
        {"refresh_token": None},
        {"refresh_token": "two words"},
        {"expires_in": None},
        {"token_type": "Bearer"},
    ],
)
def test_answer_without_usable_tokens_is_refused(
    server: FakeOAuthServer, client: XrpcClient, clock: FakeClock, changes: dict[str, object]
) -> None:
    server.token_changes = changes

    with pytest.raises(SignInError, match="no usable tokens"):
        sign_in(server, client, clock)


def test_request_that_gets_no_link_is_an_error(
    server: FakeOAuthServer, client: XrpcClient, clock: FakeClock
) -> None:
    server.answers["par"] = httpx.Response(201)

    with pytest.raises(SignInError, match="did not accept"):
        start(client, clock)


@pytest.mark.parametrize(
    "resource",
    [
        {},
        {"authorization_servers": []},
        {"authorization_servers": ["https://a.example", "https://b.example"]},
        {"authorization_servers": ["http://auth.example"]},
        {"authorization_servers": [7]},
    ],
)
def test_pds_must_name_one_server(
    server: FakeOAuthServer, client: XrpcClient, clock: FakeClock, resource: dict[str, object]
) -> None:
    server.resource = resource

    with pytest.raises(SignInError, match="does not name one server"):
        start(client, clock)


@pytest.mark.parametrize(
    "changes",
    [
        {"issuer": "https://other.example"},
        {"token_endpoint": None},
        {"token_endpoint": "http://auth.example/token"},
        {"authorization_endpoint": "https://auth.example/authorize?extra=1"},
        {"revocation_endpoint": 7},
    ],
)
def test_server_with_wrong_metadata_gets_no_request(
    server: FakeOAuthServer, client: XrpcClient, clock: FakeClock, changes: dict[str, object]
) -> None:
    server.metadata_changes = changes

    with pytest.raises(SignInError):
        start(client, clock)
    assert server.forms == []


def test_renewed_session_must_still_be_the_right_one(
    server: FakeOAuthServer, client: XrpcClient, clock: FakeClock
) -> None:
    session = sign_in(server, client, clock)
    server.token_changes = {"scope": "atproto"}

    with pytest.raises(SignInError, match="permission") as error_info:
        refresh_session(client, clock, session)
    assert not isinstance(error_info.value, SessionEndedError)


def test_only_a_refused_refresh_token_ends_the_session(
    server: FakeOAuthServer, client: XrpcClient, clock: FakeClock
) -> None:
    session = sign_in(server, client, clock)
    server.answers["token"] = httpx.Response(400, json={"error": "invalid_client"})
    with pytest.raises(RejectedError, match="invalid_client"):
        refresh_session(client, clock, session)

    renewed_session = refresh_session(client, clock, session)
    assert renewed_session.refresh_token != session.refresh_token
    with pytest.raises(SessionEndedError):
        refresh_session(client, clock, session)


def test_ended_session_is_of_no_use(
    server: FakeOAuthServer, client: XrpcClient, clock: FakeClock
) -> None:
    session = sign_in(server, client, clock)

    end_session(client, clock, session)
    assert server.live_refresh_tokens == []


def test_secrets_are_not_in_the_text_of_an_object(
    server: FakeOAuthServer, client: XrpcClient, clock: FakeClock
) -> None:
    pending = start(client, clock)
    session = finish_sign_in(
        client, clock, pending, read_code(pending, server.approve(pending.link))
    )

    text = repr((pending, session))
    for secret in (
        pending.verifier,
        pending.state,
        session.access_token,
        session.refresh_token,
        session.key.to_pem(),
    ):
        assert secret not in text


def test_lost_connection_does_not_show_the_code(server: FakeOAuthServer, clock: FakeClock) -> None:
    def drop_token_request(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/token":
            raise httpx.ReadTimeout("synthetic failure", request=request)
        return server.handle(request)

    client = XrpcClient(clock, httpx.MockTransport(drop_token_request))
    pending = start(client, clock)
    code = read_code(pending, server.approve(pending.link))

    with pytest.raises(UncertainError) as error_info:
        finish_sign_in(client, clock, pending, code)
    assert code not in "".join(traceback.format_exception(error_info.value))


def test_proof_names_the_token_that_it_goes_with() -> None:
    proof = SessionKey.generate().prove(
        "POST", "https://pds.example/x", NOW, nonce=None, token="synthetic-token"
    )

    claims_text = proof.split(".")[1]
    claims = json.loads(urlsafe_b64decode(claims_text + "=" * (-len(claims_text) % 4)))
    assert claims["ath"] == encode_base64url(sha256(b"synthetic-token").digest())
    assert "nonce" not in claims


@pytest.mark.parametrize("text", ["", "not a key", "-----BEGIN PRIVATE KEY-----\nAAAA\n"])
def test_other_text_is_not_a_key(text: str) -> None:
    with pytest.raises(ValueError, match="not a P-256 private key"):
        SessionKey.from_pem(text)
