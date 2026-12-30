"""Tests for reading the ledger's account."""

from collections.abc import Callable, Iterator
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import cast

import httpx
import pytest
from fake_clock import FakeClock
from fake_pds import BLOCK, FOLLOW, FakeBluesky, Fault

from bluesky_blocker import account_access
from bluesky_blocker.account_access import AccountAccess
from bluesky_blocker.jobs import AccountLists
from bluesky_blocker.ledger import bind_owner, open_ledger
from bluesky_blocker.oauth import NotSignedInError
from bluesky_blocker.repository import MAXIMUM_PAGE_FAILURES
from bluesky_blocker.xrpc import RateLimitedError, XrpcError

START = datetime(2026, 12, 28, 12, tzinfo=UTC)
LIST_RECORDS = "com.atproto.repo.listRecords"
ACCOUNTS = frozenset({"did:plc:bob", "did:plc:carol"})


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock(START)


@pytest.fixture
def bluesky(clock: FakeClock) -> FakeBluesky:
    return FakeBluesky(clock)


@pytest.fixture
def messages() -> list[str]:
    return []


@pytest.fixture
def access(
    tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock, messages: list[str]
) -> Iterator[AccountAccess]:
    with closing(open_ledger(tmp_path / "state.db", clock.now())) as connection:
        bind_owner(connection, FakeBluesky.did)
        yield AccountAccess(connection, bluesky.make_client(), clock, messages.append)


def _server_error() -> httpx.Response:
    return httpx.Response(500, json={"error": "InternalServerError", "message": "Down"})


def test_failed_page_is_read_again_after_a_wait(
    access: AccountAccess,
    bluesky: FakeBluesky,
    clock: FakeClock,
    messages: list[str],
) -> None:
    block_key = bluesky.block("did:plc:bob")
    bluesky.fail_next(Fault.DROP_REQUEST)
    start = clock.now()

    current = access.read_current(ACCOUNTS)

    assert clock.now() - start >= timedelta(seconds=10)
    assert any("Trying again in 10 seconds" in message for message in messages)
    assert current.lists.block_records == {block_key: "did:plc:bob"}


def test_rate_limit_ends_the_listing_at_once(
    access: AccountAccess,
    bluesky: FakeBluesky,
    clock: FakeClock,
    messages: list[str],
) -> None:
    reset_at = clock.now() + timedelta(hours=1)
    bluesky.fail_next(
        httpx.Response(
            429,
            headers={
                "RateLimit-Remaining": "0",
                "RateLimit-Reset": str(int(reset_at.timestamp())),
            },
            json={"error": "RateLimitExceeded", "message": "Rate Limit Exceeded"},
        )
    )
    start = clock.now()

    with pytest.raises(RateLimitedError):
        access.read_current(ACCOUNTS)

    assert clock.now() - start < timedelta(hours=1)
    assert messages == []


def test_blocks_are_listed_with_their_values(access: AccountAccess, bluesky: FakeBluesky) -> None:
    block_key = bluesky.block("did:plc:bob")
    bluesky.follow("did:plc:carol")

    records = access.list_blocks()

    assert [record.key for record in records] == [block_key]
    assert {record.key: record.value for record in records} == bluesky.read_records(BLOCK)


def test_listing_time_is_from_before_the_first_page(
    access: AccountAccess, bluesky: FakeBluesky, clock: FakeClock
) -> None:
    # Each request moves the clock, so a time read after the listing would be too late.
    bluesky.before_request = lambda _request: clock.sleep(60)

    current = access.read_current(ACCOUNTS)

    first_request = bluesky.requests[0]
    assert first_request.method == LIST_RECORDS
    assert current.began_at <= first_request.time
    assert clock.now() - current.began_at >= timedelta(seconds=60)


def test_failed_lookup_of_the_account_is_repeated(
    access: AccountAccess,
    bluesky: FakeBluesky,
    clock: FakeClock,
    messages: list[str],
) -> None:
    bluesky.lookup_answers.append(_server_error())

    access.read_current(ACCOUNTS)

    assert len(bluesky.lookup_times) == 2
    assert clock.now() - START >= timedelta(seconds=10)
    assert any("Trying again in 10 seconds" in message for message in messages)


def test_lookup_gives_up_after_five_failures(
    access: AccountAccess, bluesky: FakeBluesky, messages: list[str]
) -> None:
    for _ in range(MAXIMUM_PAGE_FAILURES):
        bluesky.lookup_answers.append(_server_error())

    with pytest.raises(XrpcError):
        access.read_current(ACCOUNTS)

    assert len(bluesky.lookup_times) == MAXIMUM_PAGE_FAILURES
    assert len(messages) == MAXIMUM_PAGE_FAILURES - 1


def test_ledger_without_an_account_is_refused(
    tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock, messages: list[str]
) -> None:
    with closing(open_ledger(tmp_path / "new.db", clock.now())) as connection:
        access = AccountAccess(connection, bluesky.make_client(), clock, messages.append)
        with pytest.raises(NotSignedInError, match="sign-in HANDLE"):
            access.read_current(ACCOUNTS)

    assert bluesky.requests == []


def test_progress_is_shown_for_each_thousand_records(
    access: AccountAccess, bluesky: FakeBluesky, messages: list[str]
) -> None:
    for index in range(1_000):
        bluesky.add_record(
            FOLLOW, f"follow{index:04d}", {"$type": FOLLOW, "subject": f"did:plc:account{index}"}
        )

    current = access.read_current(ACCOUNTS)

    assert len(current.lists.followed_dids) == 1_000
    assert messages == ["Read 1,000 records"]


def test_progress_is_shown_after_a_short_page(
    access: AccountAccess, monkeypatch: pytest.MonkeyPatch, messages: list[str]
) -> None:
    def check(*arguments: object) -> AccountLists:
        on_read = cast("Callable[[int], None]", arguments[-1])
        # The follows, with a short first page, and then the accounts, which are counted again.
        for count in [*range(99, 2_100, 100), *range(99, 1_100, 100)]:
            on_read(count)
        return AccountLists(followed_dids=frozenset(), block_records={})

    monkeypatch.setattr(account_access, "check_accounts", check)

    access.read_current(ACCOUNTS)

    assert messages == ["Read 1,099 records", "Read 2,099 records", "Read 1,099 records"]


def test_handles_are_resolved_together(access: AccountAccess, bluesky: FakeBluesky) -> None:
    bluesky.other_handles = {"bob.example": "did:plc:bob", "nobody.example": None}

    dids = access.find_dids(["bob.example", "nobody.example"])

    assert dids == {"bob.example": "did:plc:bob", "nobody.example": None}
