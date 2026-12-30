"""Tests for checking only some accounts, instead of listing every block."""

import random
import sqlite3
from collections.abc import Callable, Iterator
from contextlib import closing
from datetime import timedelta
from pathlib import Path

import httpx
import pytest
from fake_app_view import make_error
from fake_clock import FakeClock
from fake_pds import BLOCK, FakeBluesky, give_up
from test_account_lists import (
    ALICE,
    BOB,
    CAROL,
    LATER,
    NOW,
    apply_items,
    preview,
    read_outcomes,
    start,
)

from bluesky_blocker import account_lists
from bluesky_blocker.account_lists import check_accounts, check_started_jobs, reconcile_ledger
from bluesky_blocker.jobs import (
    AccountLists,
    JobError,
    NamedAccount,
    cancel_job,
    preview_accounts,
    start_job,
)
from bluesky_blocker.ledger import JobAction, bind_owner, open_ledger
from bluesky_blocker.operations import (
    CurrentLists,
    Outcome,
    QueuedJob,
    Request,
    ResumeRequest,
    RevertRequest,
    StartRequest,
    carry_out,
    find_accounts_to_check,
)
from bluesky_blocker.repository import Repository
from bluesky_blocker.reverts import RevertSummary, preview_revert
from bluesky_blocker.xrpc import XrpcError

LIST = "com.atproto.repo.listRecords"
READ = "com.atproto.repo.getRecord"


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock(NOW)


@pytest.fixture
def bluesky(clock: FakeClock) -> FakeBluesky:
    return FakeBluesky(clock)


@pytest.fixture
def ledger(tmp_path: Path) -> Iterator[sqlite3.Connection]:
    with closing(open_ledger(tmp_path / "state.db", NOW)) as connection:
        bind_owner(connection, FakeBluesky.did)
        yield connection


def check(ledger: sqlite3.Connection, bluesky: FakeBluesky, *dids: str) -> AccountLists:
    client = bluesky.make_client()
    repository = Repository(client, bluesky.origin, bluesky.did)
    return check_accounts(ledger, client, repository, set(dids), give_up)


def count_block_pages(bluesky: FakeBluesky) -> int:
    return sum(
        request.method == LIST and request.parameters["collection"] == BLOCK
        for request in bluesky.requests
    )


def test_only_the_given_accounts_are_checked(
    ledger: sqlite3.Connection, bluesky: FakeBluesky
) -> None:
    job_id = start(ledger, ALICE, BOB, CAROL)
    keys = apply_items(ledger, bluesky, job_id)
    for did in (ALICE, BOB):
        bluesky.delete_record(BLOCK, keys[did])
    bluesky.follow("did:plc:dave")

    lists = check(ledger, bluesky, ALICE, CAROL)

    assert lists.followed_dids == {"did:plc:dave"}
    assert lists.block_records == {keys[CAROL]: CAROL}
    assert [lists.covers(did) for did in (ALICE, BOB, CAROL)] == [True, False, True]
    assert read_outcomes(ledger, job_id) == {ALICE: "reverted", BOB: "applied", CAROL: "applied"}
    assert count_block_pages(bluesky) == 0


def test_block_that_the_index_does_not_have_yet_is_not_gone(
    ledger: sqlite3.Connection, bluesky: FakeBluesky
) -> None:
    job_id = start(ledger, ALICE)
    apply_items(ledger, bluesky, job_id)
    bluesky.app_view.read_blocks = lambda owner_did: {}

    lists = check(ledger, bluesky, ALICE)

    assert read_outcomes(ledger, job_id) == {ALICE: "applied"}
    assert read_outcomes(ledger, preview(ledger, ALICE, lists=lists)) == {ALICE: "already_blocked"}


def test_second_block_of_an_account_does_not_hide_the_first(
    ledger: sqlite3.Connection, bluesky: FakeBluesky
) -> None:
    job_id = start(ledger, ALICE, BOB)
    keys = apply_items(ledger, bluesky, job_id)
    other_keys = {bluesky.block(did): did for did in (ALICE, BOB)}
    bluesky.app_view.read_blocks = lambda owner_did: other_keys
    bluesky.delete_record(BLOCK, keys[BOB])

    check(ledger, bluesky, ALICE, BOB)

    assert read_outcomes(ledger, job_id) == {ALICE: "applied", BOB: "reverted"}


def test_index_with_a_reverted_block_does_not_count(
    ledger: sqlite3.Connection, bluesky: FakeBluesky
) -> None:
    job_id = start(ledger, ALICE)
    key = apply_items(ledger, bluesky, job_id)[ALICE]
    bluesky.delete_record(BLOCK, key)
    ledger.execute("UPDATE items SET status = 'reverted'")
    bluesky.app_view.read_blocks = lambda owner_did: {key: ALICE}

    lists = check(ledger, bluesky, ALICE)

    assert read_outcomes(ledger, preview(ledger, ALICE, lists=lists)) == {ALICE: "pending"}


def list_everything_for_many(monkeypatch: pytest.MonkeyPatch, bluesky: FakeBluesky) -> None:
    monkeypatch.setattr(account_lists, "MAXIMUM_LOOKUP_SIZE", 1)


def list_everything_for_a_refused_account(
    monkeypatch: pytest.MonkeyPatch, bluesky: FakeBluesky
) -> None:
    bluesky.app_view.answers.append(make_error("an account is not valid"))


def list_everything_for_many_unknown_blocks(
    monkeypatch: pytest.MonkeyPatch, bluesky: FakeBluesky
) -> None:
    monkeypatch.setattr(account_lists, "MAXIMUM_UNCONFIRMED_BLOCKS", 1)
    bluesky.app_view.read_blocks = lambda owner_did: {}


@pytest.mark.parametrize(
    "prepare",
    [
        list_everything_for_many,
        list_everything_for_a_refused_account,
        list_everything_for_many_unknown_blocks,
    ],
)
def test_all_blocks_are_listed_when_that_is_better(
    ledger: sqlite3.Connection,
    bluesky: FakeBluesky,
    monkeypatch: pytest.MonkeyPatch,
    prepare: Callable[[pytest.MonkeyPatch, FakeBluesky], None],
) -> None:
    job_id = start(ledger, ALICE, BOB)
    keys = apply_items(ledger, bluesky, job_id)
    bluesky.delete_record(BLOCK, keys[ALICE])
    prepare(monkeypatch, bluesky)

    lists = check(ledger, bluesky, ALICE, BOB)

    assert lists == AccountLists(followed_dids=frozenset(), block_records={keys[BOB]: BOB})
    assert lists.covers(CAROL)
    assert read_outcomes(ledger, job_id) == {ALICE: "reverted", BOB: "applied"}
    assert count_block_pages(bluesky) > 0
    assert all(request.method != READ for request in bluesky.requests)


@pytest.mark.parametrize("failing_method", ["lookup", READ])
def test_failed_check_changes_nothing(
    ledger: sqlite3.Connection, bluesky: FakeBluesky, failing_method: str
) -> None:
    job_id = start(ledger, ALICE, BOB)
    keys = apply_items(ledger, bluesky, job_id)
    bluesky.delete_record(BLOCK, keys[ALICE])
    bluesky.delete_record(BLOCK, keys[BOB])
    if failing_method == "lookup":
        bluesky.app_view.answers.append(httpx.Response(500))
    reads = 0

    def fail_second_read(request: object) -> None:
        nonlocal reads
        reads += getattr(request, "method", None) == READ
        if reads == 2:
            bluesky.fail_next(httpx.Response(500))

    bluesky.before_request = fail_second_read

    with pytest.raises(XrpcError):
        check(ledger, bluesky, ALICE, BOB)

    assert read_outcomes(ledger, job_id) == {ALICE: "applied", BOB: "applied"}


def test_active_jobs_are_checked_with_a_request(
    ledger: sqlite3.Connection, bluesky: FakeBluesky
) -> None:
    active_job = start(ledger, ALICE, BOB)
    cancelled_job = start(ledger, CAROL)
    cancel_job(ledger, cancelled_job, NOW)
    for did in (BOB, CAROL):
        bluesky.block(did)
    client = bluesky.make_client()
    repository = Repository(client, bluesky.origin, bluesky.did)

    lists = check_started_jobs(ledger, client, repository, {"did:plc:dave"}, LATER, give_up)

    assert lists.checked_dids == {ALICE, BOB, "did:plc:dave"}
    assert read_outcomes(ledger, active_job) == {ALICE: "pending", BOB: "already_blocked"}
    # A resume checks this one.
    assert read_outcomes(ledger, cancelled_job) == {CAROL: "pending"}
    assert ledger.execute("SELECT listed_at FROM ledger_meta").fetchone() != (None,)


def test_job_that_starts_during_a_check_keeps_the_listing_due(
    ledger: sqlite3.Connection, bluesky: FakeBluesky
) -> None:
    client = bluesky.make_client()
    repository = Repository(client, bluesky.origin, bluesky.did)
    has_started = False

    def start_another_job(count: int) -> None:
        nonlocal has_started
        if not has_started:
            has_started = True
            start(ledger, BOB)

    check_started_jobs(ledger, client, repository, {ALICE}, LATER, give_up, start_another_job)

    assert has_started
    assert ledger.execute("SELECT listed_at FROM ledger_meta").fetchone() == (None,)


def test_follow_counts_for_an_account_whose_block_was_not_checked(
    ledger: sqlite3.Connection, bluesky: FakeBluesky
) -> None:
    bluesky.block(ALICE)
    lists = check(ledger, bluesky, ALICE)
    job_id = preview(ledger, ALICE, BOB, lists=lists)
    start_job(ledger, job_id, lists, NOW, expected_count=1)
    apply_items(ledger, bluesky, job_id)
    bluesky.follow(ALICE)
    client = bluesky.make_client()
    repository = Repository(client, bluesky.origin, bluesky.did)

    check_started_jobs(ledger, client, repository, {CAROL}, LATER, give_up)

    row = ledger.execute(
        "SELECT exclusion, is_followed, is_blocked FROM items WHERE subject_did = ?", (ALICE,)
    ).fetchone()
    assert row == ("following", 1, 1)


ACCOUNTS = [f"did:plc:account{number}" for number in range(6)]


def make_history(ledger: sqlite3.Connection, bluesky: FakeBluesky, choices: random.Random) -> None:
    """Let jobs block some accounts, and let the user change some of them by hand."""

    def choose() -> list[str]:
        return [did for did in ACCOUNTS if choices.random() < 0.5]

    now = LATER
    for did in choose():
        bluesky.block(did)
    for _ in range(3):
        now += timedelta(minutes=1)
        current = check(ledger, bluesky, *ACCOUNTS)
        accounts = [NamedAccount(did=did) for did in choose()]
        summary = preview_accounts(ledger, accounts, current, now)
        if choices.random() < 0.2:
            continue
        start_job(ledger, summary.job_id, current, now, expected_count=summary.accounts_to_block)
        if choices.random() < 0.7:
            apply_items(ledger, bluesky, summary.job_id, now)
        cancel_job(ledger, summary.job_id, now)
        for key, did in list(bluesky.blocks.items()):
            if did in choose():
                bluesky.delete_record(BLOCK, key)
        for did in choose()[:1]:
            bluesky.block(did)
    started_ids = [
        job_id for (job_id,) in ledger.execute("SELECT id FROM jobs WHERE started_at IS NOT NULL")
    ]
    # The user changes some blocks and follows between the preview of an undo and its start.
    for job_id in started_ids[:1]:
        preview_revert(
            ledger,
            job_id,
            check(ledger, bluesky, *ACCOUNTS),
            now,
            listing_began_at=now,
            include_overlapping=choices.random() < 0.5,
        )
    for key, did in list(bluesky.blocks.items()):
        if did in choose()[:3]:
            bluesky.delete_record(BLOCK, key)
    for did in choose()[:2]:
        bluesky.follow(did)


def carry_out_request(
    ledger: sqlite3.Connection, request: Request, lists: AccountLists
) -> tuple[Outcome | str, list[tuple[object, ...]]]:
    """Return the result, and the items of every job for the accounts that it depends on."""
    now = LATER + timedelta(hours=1)
    dids = find_accounts_to_check(ledger, request, ())
    outcome: Outcome | str
    try:
        outcome = carry_out(
            ledger,
            request,
            CurrentLists(lists=lists, began_at=now),
            now,
            accounts=(),
            maximum_job_size=100,
        )
    except JobError as error:
        outcome = f"{type(error).__name__}: {error}"
    job_id = request.job_id if isinstance(request, StartRequest | ResumeRequest) else None
    rows = ledger.execute(
        "SELECT job_id, operation, subject_did, rkey, status, exclusion, note FROM items ORDER BY id"
    ).fetchall()
    return outcome, [row for row in rows if row[0] == job_id or row[2] in dids]


def compare_with_a_complete_listing(path: Path, seed: int) -> Iterator[Outcome | str]:
    """Carry out every possible request on two copies of a ledger, and return the results."""
    choices = random.Random(seed)
    bluesky = FakeBluesky(FakeClock(NOW))
    client = bluesky.make_client()
    repository = Repository(client, bluesky.origin, bluesky.did)
    with closing(open_ledger(path / f"{seed}.db", NOW)) as ledger:
        bind_owner(ledger, FakeBluesky.did)
        make_history(ledger, bluesky, choices)
        for request in find_requests(ledger):
            results = []
            for is_complete in (True, False):
                with closing(sqlite3.connect(":memory:", isolation_level=None)) as copy:
                    ledger.backup(copy)
                    dids = find_accounts_to_check(copy, request, ())
                    lists = (
                        reconcile_ledger(copy, repository, give_up)
                        if is_complete
                        else check_accounts(copy, client, repository, dids, give_up)
                    )
                    results.append(carry_out_request(copy, request, lists))
            assert results[0] == results[1], (seed, request)
            yield results[0][0]


def find_requests(ledger: sqlite3.Connection) -> list[Request]:
    requests: list[Request] = []
    for job_id, status in ledger.execute("SELECT id, status FROM jobs").fetchall():
        if status == "preview":
            requests += [StartRequest(job_id=job_id, expected_count=count) for count in range(6)]
        else:
            requests += [
                ResumeRequest(job_id=job_id),
                RevertRequest(job_id=job_id),
                RevertRequest(job_id=job_id, include_overlapping=True),
            ]
    return requests


def test_check_decides_the_same_as_a_complete_listing(tmp_path: Path) -> None:
    outcomes = [
        outcome
        for seed in range(100)
        for outcome in compare_with_a_complete_listing(tmp_path, seed)
    ]

    # The histories have what makes a difference.
    reverts = [outcome for outcome in outcomes if isinstance(outcome, RevertSummary)]
    assert any(revert.records_to_delete for revert in reverts)
    assert any(revert.records_of_other_jobs for revert in reverts)
    assert any(revert.records_to_hand_over for revert in reverts)
    started_actions = {it.action for it in outcomes if isinstance(it, QueuedJob)}
    assert started_actions == {JobAction.BLOCK, JobAction.REVERT}
    assert any(isinstance(outcome, str) for outcome in outcomes)
