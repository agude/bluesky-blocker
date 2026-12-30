"""Tests for asking Bluesky whom the user blocks."""

from collections.abc import Collection, Mapping

import httpx
import pytest
from fake_app_view import FakeAppView
from fake_clock import FakeClock
from fake_pds import FakePds, give_up
from test_account_lists import NOW

from bluesky_blocker.relationships import read_relationships
from bluesky_blocker.xrpc import UncertainError, XrpcClient, XrpcError

ALICE = "did:plc:alice"
BOB = "did:plc:bob"
CAROL = "did:plc:carol"


def read(
    api: FakeAppView, dids: Collection[str], counts: list[int] | None = None
) -> Mapping[str, str]:
    client = XrpcClient(FakeClock(NOW), httpx.MockTransport(api.handle))
    on_read = None if counts is None else counts.append
    return read_relationships(client, FakePds.did, dids, give_up, on_read).block_keys


def make_api(blocks: Mapping[str, str]) -> FakeAppView:
    api = FakeAppView()
    api.read_blocks = lambda owner_did: blocks if owner_did == FakePds.did else {}
    return api


def test_blocks_of_the_accounts_are_found_with_their_keys() -> None:
    api = make_api({"key1": ALICE, "key2": "did:plc:somebody-else"})
    # Bluesky says only that it does not show this account.
    api.hidden_dids = {CAROL}

    assert read(api, {ALICE, BOB, CAROL}) == {ALICE: "key1"}


def test_thirty_accounts_take_one_request() -> None:
    dids = {f"did:web:account-{number}.example" for number in range(61)}
    api = make_api({f"key-{number}": did for number, did in enumerate(sorted(dids))})
    counts: list[int] = []

    blocks = read(api, dids, counts)

    assert blocks.keys() == dids
    assert counts == [30, 60, 61]
    assert len(api.requests) == 3


def test_no_accounts_take_no_request() -> None:
    api = make_api({})

    assert read(api, set()) == {}
    assert api.requests == []


OWN_BLOCK = f"at://{FakePds.did}/app.bsky.graph.block"


@pytest.mark.parametrize(
    "body",
    [
        pytest.param({}, id="no-list"),
        pytest.param({"relationships": [ALICE]}, id="not-an-entry"),
        pytest.param({"relationships": [{"did": BOB}]}, id="another-account"),
        pytest.param({"actor": BOB, "relationships": [{"did": ALICE}]}, id="another-user"),
        pytest.param({"relationships": [{"did": ALICE, "blocking": f"{OWN_BLOCK}/"}]}, id="no-key"),
        pytest.param({"relationships": [{"did": ALICE, "blocking": 7}]}, id="not-an-address"),
        pytest.param(
            {
                "relationships": [
                    {"did": ALICE, "blocking": "at://did:plc:bob/app.bsky.graph.block/key"}
                ]
            },
            id="block-of-another-user",
        ),
    ],
)
def test_answer_that_proves_nothing_is_a_failure(body: object) -> None:
    api = make_api({})
    api.answers.append(httpx.Response(200, json=body))

    with pytest.raises(UncertainError):
        read(api, {ALICE})


def test_failed_request_is_sent_again() -> None:
    api = make_api({"key": ALICE})
    api.answers.append(httpx.Response(500))
    failures: list[int] = []

    def wait(error: XrpcError, failure_count: int) -> None:
        failures.append(failure_count)

    client = XrpcClient(FakeClock(NOW), httpx.MockTransport(api.handle))

    assert read_relationships(client, FakePds.did, {ALICE}, wait).block_keys == {ALICE: "key"}
    assert failures == [1]
