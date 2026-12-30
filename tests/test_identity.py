"""Tests for resolving an account to its PDS."""

from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest
from fake_app_view import PROFILES, RESOLVE, FakeAppView, make_error
from fake_clock import FakeClock
from fake_pds import give_up

from bluesky_blocker.identity import (
    IdentityError,
    find_handle,
    find_pds,
    resolve_handle,
    resolve_handles,
)
from bluesky_blocker.xrpc import (
    RateLimitedError,
    RejectedError,
    UncertainError,
    XrpcClient,
    XrpcError,
)

NOW = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)

ALICE = "did:plc:alice"
DAVE = "did:web:dave.example"
PDS = "https://pds.example"
PDS_SERVICE = {
    "id": "#atproto_pds",
    "type": "AtprotoPersonalDataServer",
    "serviceEndpoint": PDS,
}
OTHER_SERVICE = {
    "id": "#synthetic_labeler",
    "type": "SyntheticLabeler",
    "serviceEndpoint": "https://labeler.example",
}


def make_client(handler: Callable[[httpx.Request], httpx.Response]) -> XrpcClient:
    return XrpcClient(FakeClock(NOW), httpx.MockTransport(handler))


def answer(status: int, body: object) -> XrpcClient:
    """Return a client whose every request gets this response."""
    return make_client(lambda request: httpx.Response(status, json=body))


def answer_at(url: str, body: object) -> XrpcClient:
    """Return a client that has one document, and gets a 404 for every other address."""

    def find(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=body) if request.url == url else httpx.Response(404)

    return make_client(find)


def make_document(did: str = ALICE, services: object = (PDS_SERVICE,)) -> dict[str, Any]:
    return {"id": did, "service": services}


@pytest.mark.parametrize("did", [ALICE, DAVE])
def test_handle_resolves_to_its_did(did: str) -> None:
    client = answer_at(
        "https://public.api.bsky.app/xrpc/com.atproto.identity.resolveHandle?handle=alice.example",
        {"did": did},
    )

    assert resolve_handle(client, "alice.example") == did


def test_unknown_handle_is_reported_as_not_found() -> None:
    client = answer(400, {"error": "InvalidRequest", "message": "Unable to resolve handle"})

    assert resolve_handle(client, "nobody.example") is None


@pytest.mark.parametrize(
    ("status", "body", "expected_error"),
    [
        pytest.param(500, {"error": "InternalServerError"}, UncertainError, id="server-error"),
        pytest.param(
            502,
            {"error": "InvalidRequest", "message": "Unable to resolve handle"},
            UncertainError,
            id="server-error-with-the-same-text",
        ),
        pytest.param(200, [], UncertainError, id="malformed"),
        pytest.param(429, {"error": "RateLimitExceeded"}, RateLimitedError, id="rate-limited"),
        pytest.param(404, {"message": "Not Found"}, RejectedError, id="wrong-address"),
        pytest.param(
            400,
            {"error": "InvalidRequest", "message": "handle must be a valid handle"},
            RejectedError,
            id="invalid-handle",
        ),
    ],
)
def test_failed_lookup_is_not_reported_as_not_found(
    status: int, body: object, expected_error: type[XrpcError]
) -> None:
    with pytest.raises(expected_error):
        resolve_handle(answer(status, body), "alice.example")


def test_timeout_is_not_reported_as_not_found() -> None:
    def time_out(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("synthetic timeout")

    with pytest.raises(UncertainError):
        resolve_handle(make_client(time_out), "alice.example")


@pytest.mark.parametrize(
    "body",
    [
        pytest.param({}, id="missing"),
        pytest.param({"did": 7}, id="not-text"),
        pytest.param({"did": "alice.example"}, id="not-a-did"),
        pytest.param({"did": "did:key:alice"}, id="unsupported-method"),
        pytest.param({"did": "did:plc:alice/../bob"}, id="path-after-the-did"),
    ],
)
def test_handle_without_a_valid_did_is_an_error(body: object) -> None:
    with pytest.raises(IdentityError, match=r"alice\.example"):
        resolve_handle(answer(200, body), "alice.example")


@pytest.mark.parametrize(
    ("did", "document_url"),
    [
        pytest.param(ALICE, "https://plc.directory/did:plc:alice", id="plc"),
        pytest.param(DAVE, "https://dave.example/.well-known/did.json", id="web"),
    ],
)
@pytest.mark.parametrize("prefix_with_did", [True, False])
def test_pds_is_read_from_the_did_document(
    did: str, document_url: str, prefix_with_did: bool
) -> None:
    service = PDS_SERVICE | {"id": f"{did}#atproto_pds" if prefix_with_did else "#atproto_pds"}
    client = answer_at(document_url, make_document(did, [OTHER_SERVICE, service]))

    assert find_pds(client, did) == PDS


@pytest.mark.parametrize(
    "document",
    [
        pytest.param({"id": ALICE}, id="no-service-list"),
        pytest.param(make_document(services=[]), id="no-services"),
        pytest.param(make_document(services="synthetic"), id="services-not-a-list"),
        pytest.param(make_document(services=["#atproto_pds"]), id="service-not-an-object"),
        pytest.param(make_document(services=[OTHER_SERVICE]), id="other-service"),
        pytest.param(
            make_document(services=[PDS_SERVICE | {"type": "SyntheticLabeler"}]), id="other-type"
        ),
        pytest.param(
            make_document(services=[PDS_SERVICE | {"id": "#synthetic_labeler"}]), id="other-id"
        ),
        pytest.param(make_document(services=[PDS_SERVICE | {"id": 7}]), id="id-not-text"),
    ],
)
def test_document_without_a_pds_is_an_error(document: object) -> None:
    with pytest.raises(IdentityError, match="has no PDS"):
        find_pds(answer(200, document), ALICE)


@pytest.mark.parametrize(
    "endpoint",
    [None, 7, "http://pds.example", "https://pds.example/path", "https://user@pds.example"],
)
def test_pds_without_an_https_origin_is_an_error(endpoint: object) -> None:
    document = make_document(services=[PDS_SERVICE | {"serviceEndpoint": endpoint}])

    with pytest.raises(IdentityError, match="https"):
        find_pds(answer(200, document), ALICE)


def test_document_of_another_account_is_an_error() -> None:
    client = answer(200, make_document("did:plc:bob"))

    with pytest.raises(IdentityError, match="did:plc:bob"):
        find_pds(client, ALICE)


def test_unknown_did_is_an_error() -> None:
    client = answer(404, {"message": "DID not registered: did:plc:alice"})

    with pytest.raises(IdentityError, match="has no DID document"):
        find_pds(client, ALICE)


@pytest.mark.parametrize(
    ("status", "expected_error"), [(403, RejectedError), (500, UncertainError)]
)
def test_failed_document_read_is_not_an_unknown_did(
    status: int, expected_error: type[XrpcError]
) -> None:
    with pytest.raises(expected_error):
        find_pds(answer(status, {}), ALICE)


@pytest.mark.parametrize(
    "did",
    [
        "alice.example",
        "did:key:alice",
        "did:plc:",
        "did:plc:../alice",
        "did:web:dave.example:path",
        "did:web:dave.example/path",
        "did:web:user@dave.example",
        "did:web:127.0.0.1",
    ],
)
def test_invalid_did_is_refused_before_a_request(did: str) -> None:
    requests: list[httpx.Request] = []

    def record(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json=make_document(did))

    with pytest.raises(IdentityError, match="not a valid"):
        find_pds(make_client(record), did)

    assert requests == []


def test_handle_is_the_first_one_in_the_did_document() -> None:
    names = ["https://alice.example", "at://alice.example", "at://old.example"]
    client = answer_at(f"https://plc.directory/{ALICE}", {"id": ALICE, "alsoKnownAs": names})

    assert find_handle(client, ALICE) == "alice.example"


@pytest.mark.parametrize("names", [None, [], "at://alice.example", [7], ["at://a b"], ["at://"]])
def test_did_document_without_a_handle_is_an_error(names: object) -> None:
    client = answer(200, {"id": ALICE, "alsoKnownAs": names})

    with pytest.raises(IdentityError, match="has no handle"):
        find_handle(client, ALICE)


def test_many_handles_take_few_requests() -> None:
    handles = [f"account-{number}.example" for number in range(60)]
    api = FakeAppView()
    api.handles = {handle: f"did:web:{handle}" for handle in handles}
    # Bluesky does not show this account, but it knows the handle.
    api.hidden_dids = {"did:web:account-3.example"}
    read_count = 0

    def count_read() -> None:
        nonlocal read_count
        read_count += 1

    dids = resolve_handles(
        make_client(api.handle), [*handles, "nobody.example"], give_up, count_read
    )

    assert dids == {**api.handles, "nobody.example": None}
    methods = [method for method, _ in api.requests]
    assert (methods.count(PROFILES), methods.count(RESOLVE)) == (3, 2)
    assert read_count == len(methods)


def test_handles_are_looked_up_one_by_one_if_bluesky_refuses_them_together() -> None:
    api = FakeAppView()
    api.handles = {"alice.example": ALICE, "bob.example": "did:plc:bob"}
    api.answers.append(make_error("a handle is not valid"))

    dids = resolve_handles(make_client(api.handle), ["alice.example", "bob.example"], give_up)

    assert dids == api.handles


@pytest.mark.parametrize("body", [{}, {"profiles": None}, {"profiles": ["alice"]}])
def test_answer_without_profiles_is_a_failure(body: object) -> None:
    with pytest.raises(UncertainError):
        resolve_handles(answer(200, body), ["alice.example"], give_up)
