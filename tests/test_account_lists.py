"""Tests for comparing the ledger with the account's live blocks and follows."""

import sqlite3
from collections.abc import Callable, Iterator
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest
from fake_clock import FakeClock
from fake_pds import BLOCK, FOLLOW, FakePds, ReceivedRequest, give_up

from bluesky_blocker.account_lists import reconcile_ledger, reconcile_started_jobs
from bluesky_blocker.clock import from_microseconds
from bluesky_blocker.jobs import (
    AccountLists,
    NamedAccount,
    cancel_job,
    list_items,
    preview_accounts,
    start_job,
)
from bluesky_blocker.ledger import bind_owner, open_ledger
from bluesky_blocker.repository import Repository
from bluesky_blocker.tid import next_record_key
from bluesky_blocker.xrpc import UncertainError, XrpcError

NOW = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
# The worker's records are newer than those made by hand, so a listing returns them first.
LATER = NOW + timedelta(minutes=1)
PAGE_SIZE = 100

ALICE = "did:plc:alice"
BOB = "did:plc:bob"
CAROL = "did:plc:carol"

NO_LISTS = AccountLists(followed_dids=frozenset(), block_records={})


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock(NOW)


@pytest.fixture
def pds(clock: FakeClock) -> FakePds:
    return FakePds(clock)


@pytest.fixture
def ledger(tmp_path: Path) -> Iterator[sqlite3.Connection]:
    with closing(open_ledger(tmp_path / "state.db", NOW)) as connection:
        bind_owner(connection, FakePds.did)
        yield connection


def open_repository(pds: FakePds) -> Repository:
    return Repository(pds.make_client(), pds.origin, pds.did)


def preview(ledger: sqlite3.Connection, *dids: str, lists: AccountLists = NO_LISTS) -> int:
    accounts = [NamedAccount(did=did) for did in dids]
    return preview_accounts(ledger, accounts, lists, NOW).job_id


def start(ledger: sqlite3.Connection, *dids: str) -> int:
    """Start a job that blocks these accounts, and return its ID."""
    job_id = preview(ledger, *dids)
    start_job(ledger, job_id, NO_LISTS, NOW, expected_count=len(dids))
    return job_id


def apply_items(
    ledger: sqlite3.Connection, pds: FakePds, job_id: int, now: datetime = LATER
) -> dict[str, str]:
    """Write a job's pending items as the worker would, and return the key for each DID."""
    dids = [item.did for item in list_items(ledger, job_id) if item.status == "pending"]
    keys: dict[str, str] = {}
    (last_key,) = ledger.execute("SELECT max(rkey) FROM items").fetchone()
    for did in dids:
        assert did is not None
        last_key = keys[did] = next_record_key(now, last_key)
        pds.add_record(BLOCK, last_key, {"$type": BLOCK, "subject": did})
        ledger.execute(
            "UPDATE items SET status = 'applied', rkey = ? WHERE job_id = ? AND subject_did = ?",
            (last_key, job_id, did),
        )
    return keys


def read_outcomes(ledger: sqlite3.Connection, job_id: int) -> dict[str | None, str]:
    """Return the exclusion of each skipped account, and the status of each other account."""
    return {item.did: item.exclusion or item.status for item in list_items(ledger, job_id)}


def act_before_page(pds: FakePds, collection: str, page: int, action: Callable[[], object]) -> None:
    """Run an action between two requests, just before one page of a listing is read."""
    pages_requested = 0

    def count_page(request: ReceivedRequest) -> None:
        nonlocal pages_requested
        if request.parameters.get("collection") == collection:
            pages_requested += 1
            if pages_requested == page:
                action()

    pds.before_request = count_page


def block_other_accounts(pds: FakePds, count: int) -> list[str]:
    """Block accounts that are in no job, and return their keys, oldest first."""
    return [pds.block(f"did:web:account-{number}.example") for number in range(count)]


def test_reload_marks_externally_unblocked_items_reverted(
    ledger: sqlite3.Connection, pds: FakePds
) -> None:
    job_id = start(ledger, ALICE, BOB)
    keys = apply_items(ledger, pds, job_id)
    pds.delete_record(BLOCK, keys[ALICE])

    lists = reconcile_ledger(ledger, open_repository(pds), give_up)

    assert read_outcomes(ledger, job_id) == {ALICE: "reverted", BOB: "applied"}
    rows = ledger.execute("SELECT subject_did, rkey, note FROM items").fetchall()
    # The key stays, so that an older listing with this record does not count as a block.
    assert rows == [(ALICE, keys[ALICE], "unblocked externally"), (BOB, keys[BOB], None)]
    assert read_outcomes(ledger, preview(ledger, ALICE, BOB, lists=lists)) == {
        ALICE: "pending",
        BOB: "already_blocked",
    }


def test_blocks_written_during_a_listing_are_not_marked_reverted(
    ledger: sqlite3.Connection, pds: FakePds
) -> None:
    block_other_accounts(pds, PAGE_SIZE + 1)
    job_id = start(ledger, ALICE)
    act_before_page(pds, BLOCK, 2, lambda: apply_items(ledger, pds, job_id))

    lists = reconcile_ledger(ledger, open_repository(pds), give_up)

    assert ALICE not in lists.block_records.values()
    assert read_outcomes(ledger, job_id) == {ALICE: "applied"}
    assert read_outcomes(ledger, preview(ledger, ALICE, lists=lists)) == {ALICE: "already_blocked"}


def test_deleted_record_in_an_old_page_does_not_count_as_blocked(
    ledger: sqlite3.Connection, pds: FakePds
) -> None:
    block_other_accounts(pds, PAGE_SIZE)
    job_id = start(ledger, ALICE)
    key = apply_items(ledger, pds, job_id)[ALICE]

    def revert() -> None:
        pds.delete_record(BLOCK, key)
        ledger.execute("UPDATE items SET status = 'reverted' WHERE job_id = ?", (job_id,))

    act_before_page(pds, BLOCK, 2, revert)

    lists = reconcile_ledger(ledger, open_repository(pds), give_up)

    assert lists.block_records[key] == ALICE
    assert read_outcomes(ledger, preview(ledger, ALICE, lists=lists)) == {ALICE: "pending"}


def test_reload_excludes_a_newly_followed_account_from_a_cancelled_job(
    ledger: sqlite3.Connection, pds: FakePds
) -> None:
    job_id = start(ledger, ALICE, BOB)
    cancel_job(ledger, job_id, NOW)
    pds.follow(ALICE)

    reconcile_started_jobs(ledger, open_repository(pds), NOW, give_up)

    assert read_outcomes(ledger, job_id) == {ALICE: "following", BOB: "pending"}


def test_older_listing_of_the_worker_leaves_no_accounts_out_of_a_new_job(
    ledger: sqlite3.Connection, pds: FakePds
) -> None:
    follow_key = pds.follow(ALICE)
    block_key = pds.block(BOB)
    block_other_accounts(pds, PAGE_SIZE - 1)
    old_job = start(ledger, ALICE, BOB)
    new_job = preview(ledger, ALICE, BOB)

    def start_after_changes_by_hand() -> None:
        pds.delete_record(FOLLOW, follow_key)
        pds.delete_record(BLOCK, block_key)
        start_job(ledger, new_job, NO_LISTS, LATER, expected_count=2)

    # The worker has already read the pages with both records.
    act_before_page(pds, BLOCK, 2, start_after_changes_by_hand)

    reconcile_started_jobs(ledger, open_repository(pds), NOW, give_up)

    assert read_outcomes(ledger, new_job) == {ALICE: "pending", BOB: "pending"}
    assert read_outcomes(ledger, old_job) == {ALICE: "following", BOB: "already_blocked"}


def test_block_removed_after_its_page_was_read_is_found_by_the_next_listing(
    ledger: sqlite3.Connection, pds: FakePds
) -> None:
    block_other_accounts(pds, PAGE_SIZE)
    job_id = start(ledger, ALICE)
    key = apply_items(ledger, pds, job_id)[ALICE]
    act_before_page(pds, BLOCK, 2, lambda: pds.delete_record(BLOCK, key))

    reconcile_ledger(ledger, open_repository(pds), give_up)
    assert read_outcomes(ledger, job_id) == {ALICE: "applied"}

    reconcile_ledger(ledger, open_repository(pds), give_up)
    assert read_outcomes(ledger, job_id) == {ALICE: "reverted"}


def test_applied_keys_are_saved_after_the_follows_are_listed(
    ledger: sqlite3.Connection, pds: FakePds
) -> None:
    job_id = start(ledger, ALICE)

    def block_and_unblock() -> None:
        pds.delete_record(BLOCK, apply_items(ledger, pds, job_id)[ALICE])

    act_before_page(pds, FOLLOW, 1, block_and_unblock)

    reconcile_ledger(ledger, open_repository(pds), give_up)

    assert read_outcomes(ledger, job_id) == {ALICE: "reverted"}


def test_record_without_a_readable_subject_is_still_a_live_key(
    ledger: sqlite3.Connection, pds: FakePds
) -> None:
    job_id = start(ledger, ALICE, BOB)
    keys = apply_items(ledger, pds, job_id)
    for did, value in ((ALICE, {}), (BOB, {"subject": 7})):
        pds.delete_record(BLOCK, keys[did])
        pds.add_record(BLOCK, keys[did], value)

    lists = reconcile_ledger(ledger, open_repository(pds), give_up)

    assert lists.block_records == {}
    assert read_outcomes(ledger, job_id) == {ALICE: "applied", BOB: "applied"}


def test_revert_during_a_listing_keeps_its_own_results(
    ledger: sqlite3.Connection, pds: FakePds
) -> None:
    job_id = start(ledger, ALICE)
    key = apply_items(ledger, pds, job_id)[ALICE]

    def revert() -> None:
        """Delete the record and settle the ledger, as a revert job would."""
        pds.delete_record(BLOCK, key)
        ledger.execute("UPDATE items SET status = 'reverted', note = 'synthetic revert'")
        ledger.execute(
            "INSERT INTO jobs (id, action, reverts_job_id, status, created_at, started_at)"
            " VALUES (2, 'revert', ?, 'completed', 0, 0)",
            (job_id,),
        )
        ledger.execute(
            "INSERT INTO items (job_id, operation, source_item_id, subject_did, rkey, status)"
            " SELECT 2, 'delete', id, subject_did, rkey, 'applied' FROM items"
        )

    # The keys are already saved, but the listing does not have the record.
    act_before_page(pds, BLOCK, 1, revert)

    reconcile_ledger(ledger, open_repository(pds), give_up)

    rows = ledger.execute("SELECT operation, status, note FROM items ORDER BY id").fetchall()
    assert rows == [("create", "reverted", "synthetic revert"), ("delete", "applied", None)]


def test_changes_before_a_failed_page_is_read_again_are_found(
    ledger: sqlite3.Connection, pds: FakePds, clock: FakeClock
) -> None:
    old_job = start(ledger, ALICE, CAROL)
    old_keys = apply_items(ledger, pds, old_job)
    # These fill the first page, so that the records of the job are on the second one.
    clock.time = LATER + timedelta(hours=1)
    last_key_of_page, *_ = block_other_accounts(pds, PAGE_SIZE)
    new_job = start(ledger, BOB)
    act_before_page(pds, BLOCK, 2, lambda: pds.fail_next(httpx.Response(500)))
    failure_counts: list[int] = []

    def change_records(error: XrpcError, failure_count: int) -> None:
        failure_counts.append(failure_count)
        apply_items(ledger, pds, new_job, clock.time + timedelta(minutes=1))
        pds.delete_record(BLOCK, old_keys[ALICE])
        # The next page still begins after this key.
        pds.delete_record(BLOCK, last_key_of_page)

    lists = reconcile_ledger(ledger, open_repository(pds), change_records)

    assert failure_counts == [1]
    assert lists.block_records.keys() >= {last_key_of_page, old_keys[CAROL]}
    assert set(lists.block_records.values()).isdisjoint({ALICE, BOB})
    assert read_outcomes(ledger, old_job) == {ALICE: "reverted", CAROL: "applied"}
    assert read_outcomes(ledger, new_job) == {BOB: "applied"}
    assert read_outcomes(ledger, preview(ledger, ALICE, BOB, CAROL, lists=lists)) == {
        ALICE: "pending",
        BOB: "already_blocked",
        CAROL: "already_blocked",
    }


def reconcile_as_command(ledger: sqlite3.Connection, repository: Repository) -> None:
    reconcile_ledger(ledger, repository, give_up)


def reconcile_as_worker(ledger: sqlite3.Connection, repository: Repository) -> None:
    reconcile_started_jobs(ledger, repository, NOW, give_up)


@pytest.mark.parametrize("reconcile", [reconcile_as_command, reconcile_as_worker])
@pytest.mark.parametrize(("collection", "page"), [(FOLLOW, 1), (BLOCK, 1), (BLOCK, 2)])
def test_failed_listing_changes_nothing(
    ledger: sqlite3.Connection,
    pds: FakePds,
    reconcile: Callable[[sqlite3.Connection, Repository], None],
    collection: str,
    page: int,
) -> None:
    block_other_accounts(pds, 1)
    job_id = start(ledger, ALICE)
    pds.delete_record(BLOCK, apply_items(ledger, pds, job_id)[ALICE])
    start(ledger, BOB)
    pds.follow(BOB)
    before = list(ledger.iterdump())
    act_before_page(pds, collection, page, lambda: pds.fail_next(httpx.Response(500)))

    with pytest.raises(UncertainError):
        reconcile(ledger, open_repository(pds))

    assert list(ledger.iterdump()) == before


def test_only_the_worker_records_when_the_listing_began(
    ledger: sqlite3.Connection, pds: FakePds, clock: FakeClock
) -> None:
    block_other_accounts(pds, 1)
    repository = open_repository(pds)

    reconcile_ledger(ledger, repository, give_up)
    assert ledger.execute("SELECT listed_at FROM ledger_meta").fetchone() == (None,)

    began_at = clock.time
    reconcile_started_jobs(ledger, repository, began_at, give_up)
    assert clock.time > began_at
    (listed_at,) = ledger.execute("SELECT listed_at FROM ledger_meta").fetchone()
    assert from_microseconds(listed_at) == began_at


def test_each_page_is_reported(ledger: sqlite3.Connection, pds: FakePds) -> None:
    block_other_accounts(pds, PAGE_SIZE + 1)
    pds.follow(CAROL)
    counts: list[int] = []

    reconcile_ledger(ledger, open_repository(pds), give_up, counts.append)
    reconcile_started_jobs(ledger, open_repository(pds), NOW, give_up, counts.append)

    assert counts == [1, PAGE_SIZE, PAGE_SIZE + 1] * 2
