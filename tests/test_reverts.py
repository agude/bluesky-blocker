"""Tests for undoing block jobs."""

import sqlite3
from collections.abc import Callable, Iterator, Sequence
from collections.abc import Set as AbstractSet
from contextlib import closing
from datetime import UTC, datetime, timedelta
from itertools import permutations
from pathlib import Path
from typing import Any

import pytest
from fake_clock import FakeClock
from fake_pds import BLOCK, FakePds, give_up

from bluesky_blocker.account_lists import reconcile_ledger
from bluesky_blocker.batches import (
    Batch,
    JobCompleted,
    NothingToDo,
    SizeLimits,
    build_next_batch,
)
from bluesky_blocker.clock import to_microseconds
from bluesky_blocker.config import DEFAULT_DAILY_CAP, DEFAULT_HOURLY_CAP
from bluesky_blocker.exclusions import Choice
from bluesky_blocker.jobs import (
    AccountLists,
    JobError,
    JobStateError,
    NamedAccount,
    UnexpectedCountError,
    UnknownJobError,
    cancel_job,
    list_items,
    preview_accounts,
    resume_job,
    set_choice,
    start_job,
)
from bluesky_blocker.ledger import BatchOutcome, bind_owner, open_ledger
from bluesky_blocker.limits import Caps
from bluesky_blocker.repository import Repository
from bluesky_blocker.reverts import RevertSummary, preview_revert, resume_revert, start_revert
from bluesky_blocker.session import Session
from bluesky_blocker.settlement import Reply, Settled, send_batch, settle_batch

NOW = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
LATER = NOW + timedelta(hours=1)

OWNER = FakePds.did
ALICE = "did:plc:alice"
BOB = "did:plc:bob"
CAROL = "did:plc:carol"
DAVE = "did:web:dave.example"

CAPS = Caps(hourly=DEFAULT_HOURLY_CAP, daily=DEFAULT_DAILY_CAP)
NOBODY: frozenset[str] = frozenset()
UNKNOWN_JOB = 99


@pytest.fixture
def ledger(tmp_path: Path) -> Iterator[sqlite3.Connection]:
    with closing(open_ledger(tmp_path / "state.db", NOW)) as connection:
        bind_owner(connection, OWNER)
        yield connection


@pytest.fixture
def pds() -> FakePds:
    return FakePds(FakeClock(NOW))


def make_lists(followed: AbstractSet[str] = NOBODY) -> AccountLists:
    """Return lists without block records, because the ledger knows every block in these tests."""
    return AccountLists(followed_dids=followed, block_records={})


def preview(ledger: sqlite3.Connection, *dids: str) -> int:
    accounts = [NamedAccount(did=did) for did in dids]
    return preview_accounts(ledger, accounts, make_lists(), NOW).job_id


def start(
    ledger: sqlite3.Connection, *dids: str, followed: AbstractSet[str] = NOBODY, now: datetime = NOW
) -> int:
    """Start a job that blocks these accounts, and return its ID."""
    accounts = [NamedAccount(did=did) for did in dids]
    lists = make_lists(followed)
    summary = preview_accounts(ledger, accounts, lists, now)
    start_job(ledger, summary.job_id, lists, now, expected_count=summary.accounts_to_block)
    return summary.job_id


def run_jobs(
    ledger: sqlite3.Connection,
    pds: FakePds | None = None,
    *,
    before_batch: Callable[[], object] = lambda: None,
) -> None:
    """Do what the worker does when the server accepts every batch.

    Without a PDS, no request is sent.
    """
    clock = FakeClock(NOW)
    while True:
        before_batch()
        # A job that is completed is not looked at again, so it would never send these items.
        assert count_pending_items(ledger, "completed") == 0
        match build_next_batch(ledger, CAPS, SizeLimits(), clock):
            case Batch() as batch:
                reply = Reply(outcome=BatchOutcome.APPLIED, limit=None)
                if pds is not None:
                    reply = send_to(pds, clock, batch)
                assert settle_batch(ledger, batch, reply, CAPS, clock) == Settled(
                    outcome=BatchOutcome.APPLIED
                )
            case NothingToDo():
                return
            case result:
                assert isinstance(result, JobCompleted)


def send_to(pds: FakePds, clock: FakeClock, batch: Batch) -> Reply:
    client = pds.make_client()
    session = Session(client, clock, pds=pds.origin, did=pds.did, app_password=pds.app_password)
    repository = Repository(client, pds.origin, pds.did)
    return send_batch(repository, session, batch, pds.issue_token())


def count_pending_items(ledger: sqlite3.Connection, job_status: str) -> int:
    """Count the pending items of all jobs in one state."""
    (count,) = ledger.execute(
        """
        SELECT count(*) FROM items JOIN jobs ON jobs.id = items.job_id
        WHERE items.status = 'pending' AND jobs.status = ?
        """,
        (job_status,),
    ).fetchone()
    assert isinstance(count, int)
    return count


def block(
    ledger: sqlite3.Connection,
    *dids: str,
    followed: AbstractSet[str] = NOBODY,
    pds: FakePds | None = None,
) -> int:
    """Complete a job that blocks these accounts, and return its ID."""
    job_id = start(ledger, *dids, followed=followed)
    run_jobs(ledger, pds)
    return job_id


def save_revert(
    ledger: sqlite3.Connection, target_job: int, followed: AbstractSet[str] = NOBODY
) -> RevertSummary:
    return preview_revert(ledger, target_job, make_lists(followed), LATER, listing_began_at=NOW)


def start_saved_revert(
    ledger: sqlite3.Connection,
    revert_job: int,
    *,
    expected_count: int,
    followed: AbstractSet[str] = NOBODY,
) -> None:
    start_revert(
        ledger,
        revert_job,
        make_lists(followed),
        LATER,
        listing_began_at=NOW,
        expected_count=expected_count,
    )


def revert(ledger: sqlite3.Connection, target_job: int, followed: AbstractSet[str] = NOBODY) -> int:
    """Preview and start a revert of a job, and return the ID of the revert."""
    summary = save_revert(ledger, target_job, followed)
    start_saved_revert(
        ledger, summary.job_id, expected_count=summary.records_to_delete, followed=followed
    )
    return summary.job_id


def resume(ledger: sqlite3.Connection, revert_job: int) -> None:
    resume_revert(ledger, revert_job, make_lists(), listing_began_at=NOW)


def cancel(ledger: sqlite3.Connection, job_id: int) -> None:
    cancel_job(ledger, job_id, NOW)


def set_job_status(ledger: sqlite3.Connection, job_id: int, status: str) -> None:
    """Put a started job in a state without the transitions that lead to it."""
    ledger.execute("UPDATE jobs SET status = ? WHERE id = ?", (status, job_id))


def read_outcomes(ledger: sqlite3.Connection, job_id: int) -> dict[str | None, str]:
    """Return the exclusion of each skipped account, and the status of each other account."""
    return {item.did: item.exclusion or item.status for item in list_items(ledger, job_id)}


def read_job(ledger: sqlite3.Connection, job_id: int) -> dict[str, Any]:
    cursor = ledger.execute("SELECT * FROM jobs WHERE id = ?", (job_id,))
    return dict(zip((name for name, *_ in cursor.description), cursor.fetchone(), strict=True))


def read_items(ledger: sqlite3.Connection, job_id: int) -> list[Any]:
    return ledger.execute("SELECT * FROM items WHERE job_id = ? ORDER BY id", (job_id,)).fetchall()


def read_key(ledger: sqlite3.Connection, job_id: int, did: str) -> str | None:
    key: str | None
    (key,) = ledger.execute(
        "SELECT rkey FROM items WHERE job_id = ? AND subject_did = ?", (job_id, did)
    ).fetchone()
    return key


def dump(ledger: sqlite3.Connection) -> list[str]:
    return list(ledger.iterdump())


def test_revert_ignores_preview_and_discarded_preview_and_protects_started_cancelled_jobs(
    ledger: sqlite3.Connection,
) -> None:
    target_job = block(ledger, ALICE, BOB, CAROL)
    preview_job = preview(ledger, ALICE)
    discarded_job = preview(ledger, BOB)
    cancel(ledger, discarded_job)
    cancelled_job = start(ledger, CAROL)
    cancel(ledger, cancelled_job)

    revert_job = revert(ledger, target_job)

    assert read_outcomes(ledger, revert_job) == {ALICE: "pending", BOB: "pending"}
    assert read_outcomes(ledger, preview_job) == {ALICE: "already_blocked"}
    assert read_outcomes(ledger, discarded_job) == {BOB: "already_blocked"}
    assert read_outcomes(ledger, cancelled_job) == {CAROL: "applied"}


def test_revert_marks_covered_already_blocked_items_reverted(ledger: sqlite3.Connection) -> None:
    older_job = block(ledger, ALICE, BOB)
    target_job = block(ledger, ALICE, CAROL, DAVE, followed={DAVE})
    other_job = block(ledger, BOB)
    assert read_outcomes(ledger, target_job) == {
        ALICE: "already_blocked",
        CAROL: "applied",
        DAVE: "following",
    }

    revert(ledger, target_job)

    assert read_outcomes(ledger, target_job) == {
        ALICE: "reverted",
        CAROL: "applied",
        DAVE: "following",
    }
    assert read_outcomes(ledger, other_job) == {BOB: "already_blocked"}
    # The reverted job no longer wants the block that it shared.
    revert(ledger, older_job)
    assert read_outcomes(ledger, target_job)[ALICE] == "reverted"
    assert read_outcomes(ledger, older_job) == {ALICE: "applied", BOB: "reverted"}


@pytest.mark.parametrize("status", ["pending", "failed"])
def test_reverted_job_receives_no_record_after_a_resume(
    ledger: sqlite3.Connection, status: str
) -> None:
    reverted_job = start(ledger, ALICE)
    cancel(ledger, reverted_job)
    error = "InvalidRequest" if status == "failed" else None
    ledger.execute(
        "UPDATE items SET status = ?, error = ? WHERE job_id = ?", (status, error, reverted_job)
    )
    set_job_status(ledger, revert(ledger, reverted_job), "completed")
    assert ledger.execute("SELECT status, error FROM items").fetchall() == [("reverted", None)]
    last_job = block(ledger, ALICE)

    resume_job(ledger, reverted_job, make_lists())
    revert_job = revert(ledger, last_job)

    assert read_outcomes(ledger, reverted_job) == {ALICE: "reverted"}
    assert read_outcomes(ledger, revert_job) == {ALICE: "pending"}


@pytest.mark.parametrize("status", ["queued", "running", "cancelling"])
def test_revert_refuses_active_and_cancelling_jobs(ledger: sqlite3.Connection, status: str) -> None:
    target_job = block(ledger, ALICE)
    revert_job = save_revert(ledger, target_job).job_id
    set_job_status(ledger, target_job, status)
    saved_ledger = dump(ledger)

    with pytest.raises(JobStateError, match=f"job {target_job} is {status}"):
        save_revert(ledger, target_job)
    with pytest.raises(JobStateError, match=f"job {target_job} is {status}"):
        start_saved_revert(ledger, revert_job, expected_count=1)

    assert dump(ledger) == saved_ledger


@pytest.mark.parametrize("status", ["queued", "running", "cancelling"])
def test_resume_refused_while_revert_active(ledger: sqlite3.Connection, status: str) -> None:
    target_job = block(ledger, ALICE)
    set_job_status(ledger, target_job, "failed")
    revert_job = revert(ledger, target_job)
    set_job_status(ledger, revert_job, status)
    saved_ledger = dump(ledger)

    with pytest.raises(JobStateError, match=f"by job {revert_job}, which is {status}"):
        resume_job(ledger, target_job, make_lists())

    assert dump(ledger) == saved_ledger


def test_resumed_revert_rechecks_its_target(ledger: sqlite3.Connection) -> None:
    target_job = block(ledger, ALICE)
    set_job_status(ledger, target_job, "failed")
    first_revert = revert(ledger, target_job)
    cancel(ledger, first_revert)

    resume_job(ledger, target_job, make_lists())
    with pytest.raises(JobStateError, match=f"job {target_job} is queued"):
        resume(ledger, first_revert)

    cancel(ledger, target_job)
    second_revert = revert(ledger, target_job)
    with pytest.raises(JobStateError, match=f"by job {second_revert}, which is queued"):
        resume(ledger, first_revert)
    assert read_job(ledger, first_revert)["status"] == "cancelled"

    cancel(ledger, second_revert)
    resume(ledger, first_revert)
    assert read_job(ledger, first_revert)["status"] == "queued"


def test_deselected_account_never_receives_a_record(ledger: sqlite3.Connection) -> None:
    target_job = block(ledger, ALICE)
    other_job = preview(ledger, ALICE)
    set_choice(ledger, other_job, ALICE, Choice.DESELECTED)
    start_job(ledger, other_job, make_lists(), NOW, expected_count=0)

    revert_job = revert(ledger, target_job)

    assert read_outcomes(ledger, other_job) == {ALICE: "deselected"}
    assert read_outcomes(ledger, revert_job) == {ALICE: "pending"}


def test_preview_counts_the_records_and_changes_no_other_job(ledger: sqlite3.Connection) -> None:
    target_job = block(ledger, ALICE, BOB, CAROL)
    other_job = block(ledger, ALICE, BOB)
    saved_items = [read_items(ledger, job_id) for job_id in (target_job, other_job)]

    summary = save_revert(ledger, target_job, followed={ALICE})

    assert (summary.records_to_delete, summary.records_to_hand_over) == (2, 1)
    assert [read_items(ledger, job_id) for job_id in (target_job, other_job)] == saved_items
    assert read_items(ledger, summary.job_id) == []
    job = read_job(ledger, summary.job_id)
    assert (job["action"], job["reverts_job_id"]) == ("revert", target_job)
    assert (job["status"], job["created_at"]) == ("preview", to_microseconds(LATER))


def test_started_revert_has_a_delete_for_each_record(ledger: sqlite3.Connection) -> None:
    target_job = block(ledger, ALICE, BOB)
    block(ledger, CAROL)
    saved_target = read_items(ledger, target_job)

    revert_job = revert(ledger, target_job)

    job = read_job(ledger, revert_job)
    assert (job["status"], job["started_at"]) == ("queued", to_microseconds(LATER))
    deletes = ledger.execute(
        """
        SELECT operation, source_item_id, subject_did, rkey, status FROM items WHERE job_id = ?
        """,
        (revert_job,),
    ).fetchall()
    records = ledger.execute(
        "SELECT 'delete', id, subject_did, rkey, 'pending' FROM items WHERE job_id = ?",
        (target_job,),
    ).fetchall()
    assert deletes == records
    # The blocks still exist, so the target owns them until the deletes succeed.
    assert read_items(ledger, target_job) == saved_target


@pytest.mark.parametrize("status", ["pending", "failed", "reverted"])
def test_revert_adds_no_delete_for_an_item_without_a_record(
    ledger: sqlite3.Connection, status: str
) -> None:
    # An item keeps its key if the server rejected the block, or if the user removed it.
    target_job = block(ledger, ALICE, BOB)
    ledger.execute("UPDATE items SET status = ? WHERE subject_did = ?", (status, ALICE))
    set_job_status(ledger, target_job, "cancelled")

    revert_job = revert(ledger, target_job)

    assert read_outcomes(ledger, revert_job) == {BOB: "pending"}
    assert read_outcomes(ledger, target_job) == {ALICE: "reverted", BOB: "applied"}


def test_record_moves_to_the_other_job_with_its_key(ledger: sqlite3.Connection) -> None:
    target_job = block(ledger, ALICE)
    key = read_key(ledger, target_job, ALICE)
    other_job = block(ledger, ALICE)

    revert_job = revert(ledger, target_job)

    rows = ledger.execute("SELECT job_id, status, exclusion, rkey FROM items ORDER BY id")
    assert rows.fetchall() == [
        (target_job, "reverted", None, None),
        (other_job, "applied", None, key),
    ]
    assert read_job(ledger, revert_job)["status"] == "queued"


def test_oldest_started_job_receives_the_record(ledger: sqlite3.Connection) -> None:
    target_job = block(ledger, ALICE)
    never_started, older_job, newer_job = (preview(ledger, ALICE) for _ in range(3))
    # The jobs start in the other order, which makes no difference.
    start_job(ledger, newer_job, make_lists(), NOW, expected_count=0)
    start_job(ledger, older_job, make_lists(), LATER, expected_count=0)

    revert(ledger, target_job)

    assert read_outcomes(ledger, never_started) == {ALICE: "already_blocked"}
    assert read_outcomes(ledger, older_job) == {ALICE: "applied"}
    assert read_outcomes(ledger, newer_job) == {ALICE: "already_blocked"}


def test_job_that_had_not_blocked_the_account_yet_receives_the_record(
    ledger: sqlite3.Connection,
) -> None:
    other_job = start(ledger, ALICE)
    cancel(ledger, other_job)
    target_job = block(ledger, ALICE)
    assert read_outcomes(ledger, other_job) == {ALICE: "pending"}

    summary = save_revert(ledger, target_job)
    assert (summary.records_to_delete, summary.records_to_hand_over) == (0, 1)
    start_saved_revert(ledger, summary.job_id, expected_count=0)

    assert read_outcomes(ledger, other_job) == {ALICE: "applied"}


def test_account_followed_now_receives_no_record(ledger: sqlite3.Connection) -> None:
    target_job = block(ledger, ALICE, BOB)
    other_job = block(ledger, ALICE, BOB)

    revert_job = revert(ledger, target_job, followed={ALICE})

    assert read_outcomes(ledger, other_job) == {ALICE: "following", BOB: "applied"}
    assert read_outcomes(ledger, revert_job) == {ALICE: "pending"}


def test_older_listing_does_not_change_a_job_that_started_since(
    ledger: sqlite3.Connection,
) -> None:
    # The user unfollowed the account after the listing began, and then started the other job.
    target_job = block(ledger, ALICE)
    other_job = start(ledger, ALICE, now=LATER)

    revert(ledger, target_job, followed={ALICE})

    assert read_outcomes(ledger, other_job) == {ALICE: "applied"}


def test_handover_skips_the_deletes_that_earlier_reverts_left(ledger: sqlite3.Connection) -> None:
    target_job = block(ledger, ALICE, BOB)
    earlier_reverts = []
    for _ in range(2):
        earlier_reverts.append(revert(ledger, target_job))
        cancel(ledger, earlier_reverts[-1])
    ledger.execute(
        "UPDATE items SET status = 'failed', error = 'InvalidRequest' WHERE job_id = ?",
        (earlier_reverts[0],),
    )
    other_job = block(ledger, ALICE)

    revert(ledger, target_job)

    assert read_outcomes(ledger, other_job) == {ALICE: "applied"}
    note = f"handed over to job {other_job}"
    rows = ledger.execute(
        """
        SELECT job_id, subject_did, status, note, error FROM items
        WHERE job_id IN (?, ?) ORDER BY id
        """,
        earlier_reverts,
    )
    assert rows.fetchall() == [
        (earlier_reverts[0], ALICE, "skipped", note, None),
        (earlier_reverts[0], BOB, "failed", None, "InvalidRequest"),
        (earlier_reverts[1], ALICE, "skipped", note, None),
        (earlier_reverts[1], BOB, "pending", None, None),
    ]


def test_record_can_be_handed_over_again(ledger: sqlite3.Connection) -> None:
    first_job = block(ledger, ALICE)
    key = read_key(ledger, first_job, ALICE)
    cancelled_revert = revert(ledger, first_job)
    cancel(ledger, cancelled_revert)
    second_job = block(ledger, ALICE)
    third_job = block(ledger, ALICE)

    revert(ledger, first_job)
    revert(ledger, second_job)

    assert read_outcomes(ledger, second_job) == {ALICE: "reverted"}
    assert read_outcomes(ledger, third_job) == {ALICE: "applied"}
    # The first handover skipped this delete. The second one is about another item.
    (note,) = ledger.execute(
        "SELECT note FROM items WHERE job_id = ?", (cancelled_revert,)
    ).fetchone()
    assert note == f"handed over to job {second_job}"
    last_revert = revert(ledger, third_job)
    assert read_outcomes(ledger, last_revert) == {ALICE: "pending"}
    assert read_key(ledger, last_revert, ALICE) == key


@pytest.mark.parametrize("order", [(0, 1), (1, 0)])
def test_two_overlapping_reverts_delete_every_record_once(
    ledger: sqlite3.Connection, order: Sequence[int]
) -> None:
    jobs = [block(ledger, ALICE, BOB), block(ledger, ALICE, CAROL)]

    for index in order:
        revert(ledger, jobs[index])

    deletes = ledger.execute(
        """
        SELECT subject_did, source_item_id, rkey FROM items
        WHERE operation = 'delete' AND status = 'pending' ORDER BY subject_did
        """
    ).fetchall()
    records = ledger.execute(
        """
        SELECT subject_did, id, rkey FROM items
        WHERE operation = 'create' AND status = 'applied' ORDER BY subject_did
        """
    ).fetchall()
    assert [did for did, *_ in deletes] == [ALICE, BOB, CAROL]
    assert deletes == records


def test_revert_started_in_between_changes_the_count(ledger: sqlite3.Connection) -> None:
    first_job, second_job = block(ledger, ALICE), block(ledger, ALICE)
    first_revert, second_revert = save_revert(ledger, first_job), save_revert(ledger, second_job)
    assert (first_revert.records_to_delete, second_revert.records_to_delete) == (0, 0)
    start_saved_revert(ledger, first_revert.job_id, expected_count=0)

    with pytest.raises(UnexpectedCountError):
        start_saved_revert(ledger, second_revert.job_id, expected_count=0)
    start_saved_revert(ledger, second_revert.job_id, expected_count=1)

    assert read_outcomes(ledger, second_revert.job_id) == {ALICE: "pending"}


def test_unexpected_count_changes_nothing_but_exclusions(ledger: sqlite3.Connection) -> None:
    block(ledger, DAVE)
    target_job = block(ledger, ALICE, BOB, CAROL, DAVE)
    other_job = block(ledger, ALICE, BOB)
    summary = save_revert(ledger, target_job)
    saved_job = read_job(ledger, summary.job_id)
    saved_target = read_items(ledger, target_job)
    assert summary.records_to_delete == 1

    with pytest.raises(UnexpectedCountError, match=r"delete 2\b.*\b1$"):
        start_saved_revert(ledger, summary.job_id, expected_count=1, followed={ALICE})

    assert read_job(ledger, summary.job_id) == saved_job
    assert read_items(ledger, summary.job_id) == []
    assert read_items(ledger, target_job) == saved_target
    assert read_outcomes(ledger, other_job) == {ALICE: "following", BOB: "already_blocked"}


@pytest.mark.parametrize(
    "last_change",
    [
        pytest.param("INSERT ON items WHEN NEW.operation = 'delete'", id="adding-a-delete"),
        pytest.param("UPDATE ON items WHEN NEW.status = 'reverted'", id="reverting-an-item"),
        pytest.param("UPDATE ON items WHEN NEW.status = 'applied'", id="receiving-a-record"),
        pytest.param("UPDATE ON jobs", id="queuing-the-job"),
    ],
)
def test_failed_start_changes_nothing(ledger: sqlite3.Connection, last_change: str) -> None:
    block(ledger, DAVE)
    target_job = block(ledger, ALICE, BOB, CAROL, DAVE)
    block(ledger, ALICE, BOB)
    revert_job = save_revert(ledger, target_job).job_id
    ledger.execute(
        f"""
        CREATE TRIGGER fail BEFORE {last_change}
        BEGIN SELECT raise(ABORT, 'synthetic failure'); END
        """
    )
    saved_ledger = dump(ledger)

    with pytest.raises(sqlite3.IntegrityError, match="synthetic failure"):
        start_saved_revert(ledger, revert_job, expected_count=2, followed={ALICE})

    assert dump(ledger) == saved_ledger


@pytest.mark.parametrize("status", ["cancelled", "failed"])
def test_unfinished_job_can_be_reverted(ledger: sqlite3.Connection, status: str) -> None:
    target_job = block(ledger, ALICE)
    set_job_status(ledger, target_job, status)

    revert_job = revert(ledger, target_job)

    assert read_outcomes(ledger, revert_job) == {ALICE: "pending"}


def test_revert_refuses_a_job_that_never_started(ledger: sqlite3.Connection) -> None:
    job_id = preview(ledger, ALICE)
    with pytest.raises(JobStateError, match="is preview"):
        save_revert(ledger, job_id)

    cancel(ledger, job_id)
    with pytest.raises(JobStateError, match="cancelled before it started"):
        save_revert(ledger, job_id)

    assert ledger.execute("SELECT count(*) FROM jobs").fetchone() == (1,)


@pytest.mark.parametrize("status", ["queued", "running", "cancelling"])
def test_second_active_revert_of_a_job_is_refused(ledger: sqlite3.Connection, status: str) -> None:
    target_job = block(ledger, ALICE)
    waiting_revert = save_revert(ledger, target_job).job_id
    active_revert = revert(ledger, target_job)
    set_job_status(ledger, active_revert, status)
    saved_ledger = dump(ledger)

    with pytest.raises(JobStateError, match=f"by job {active_revert}, which is {status}"):
        save_revert(ledger, target_job)
    with pytest.raises(JobStateError, match=f"by job {active_revert}, which is {status}"):
        start_saved_revert(ledger, waiting_revert, expected_count=1)

    assert dump(ledger) == saved_ledger


@pytest.mark.parametrize("status", ["cancelled", "completed", "failed"])
def test_inactive_revert_prevents_neither_a_resume_nor_another_revert(
    ledger: sqlite3.Connection, status: str
) -> None:
    target_job = block(ledger, ALICE)
    set_job_status(ledger, target_job, "failed")
    set_job_status(ledger, revert(ledger, target_job), status)
    save_revert(ledger, target_job)

    cancel(ledger, revert(ledger, target_job))
    resume_job(ledger, target_job, make_lists())

    assert read_job(ledger, target_job)["status"] == "queued"


def test_revert_cannot_be_reverted(ledger: sqlite3.Connection) -> None:
    revert_job = revert(ledger, block(ledger, ALICE))
    set_job_status(ledger, revert_job, "completed")

    with pytest.raises(JobError, match="is a revert job, not a block job"):
        save_revert(ledger, revert_job)


def test_block_job_is_not_started_or_resumed_as_a_revert(ledger: sqlite3.Connection) -> None:
    preview_job = preview(ledger, ALICE)
    cancelled_job = start(ledger, ALICE)
    cancel(ledger, cancelled_job)
    saved_ledger = dump(ledger)

    with pytest.raises(JobError, match="is a block job, not a revert job"):
        start_saved_revert(ledger, preview_job, expected_count=0)
    with pytest.raises(JobError, match="is a block job, not a revert job"):
        resume(ledger, cancelled_job)

    assert dump(ledger) == saved_ledger


def start_expecting_one(ledger: sqlite3.Connection, revert_job: int) -> None:
    start_saved_revert(ledger, revert_job, expected_count=1)


@pytest.mark.parametrize(
    ("command", "status"),
    [
        *((start_expecting_one, status) for status in ("queued", "running", "cancelling")),
        *((start_expecting_one, status) for status in ("cancelled", "completed", "failed")),
        *((resume, status) for status in ("queued", "running", "cancelling", "completed")),
    ],
)
def test_command_in_the_wrong_state_changes_nothing(
    ledger: sqlite3.Connection, command: Callable[[sqlite3.Connection, int], None], status: str
) -> None:
    revert_job = revert(ledger, block(ledger, ALICE))
    set_job_status(ledger, revert_job, status)
    saved_ledger = dump(ledger)

    with pytest.raises(JobStateError, match=f"job {revert_job} is {status}"):
        command(ledger, revert_job)

    assert dump(ledger) == saved_ledger


def test_resume_refuses_a_revert_that_never_started(ledger: sqlite3.Connection) -> None:
    revert_job = save_revert(ledger, block(ledger, ALICE)).job_id
    cancel(ledger, revert_job)

    with pytest.raises(JobStateError, match="cancelled before it started"):
        resume(ledger, revert_job)

    assert read_job(ledger, revert_job)["status"] == "cancelled"


@pytest.mark.parametrize("command", [save_revert, start_expecting_one, resume])
def test_command_on_an_unknown_job_is_refused(
    ledger: sqlite3.Connection, command: Callable[[sqlite3.Connection, int], object]
) -> None:
    with pytest.raises(UnknownJobError, match=str(UNKNOWN_JOB)):
        command(ledger, UNKNOWN_JOB)


@pytest.mark.parametrize("status", ["cancelled", "failed"])
def test_resumed_revert_continues_with_its_failed_deletes(
    ledger: sqlite3.Connection, status: str
) -> None:
    revert_job = revert(ledger, block(ledger, ALICE, BOB, CAROL))
    ledger.execute(
        "UPDATE items SET status = 'applied' WHERE job_id = ? AND subject_did = ?",
        (revert_job, BOB),
    )
    saved_job = read_job(ledger, revert_job)
    saved_items = read_items(ledger, revert_job)
    ledger.execute(
        """
        UPDATE items SET status = 'failed', error = 'InvalidRequest', batch_id = 1
        WHERE job_id = ? AND subject_did = ?
        """,
        (revert_job, ALICE),
    )
    ledger.execute(
        "UPDATE jobs SET status = ?, finished_at = 1, error = 'InvalidRequest' WHERE id = ?",
        (status, revert_job),
    )

    resume(ledger, revert_job)

    assert read_job(ledger, revert_job) == saved_job
    # The delete that failed names its record again.
    assert read_items(ledger, revert_job) == saved_items


def test_resumed_revert_excludes_accounts_that_were_followed_since(
    ledger: sqlite3.Connection,
) -> None:
    revert_job = revert(ledger, block(ledger, ALICE))
    cancel(ledger, revert_job)
    older_job = start(ledger, ALICE)
    newer_job = start(ledger, ALICE, now=LATER)

    resume_revert(ledger, revert_job, make_lists(followed={ALICE}), listing_began_at=NOW)

    assert read_outcomes(ledger, older_job) == {ALICE: "following"}
    assert read_outcomes(ledger, newer_job) == {ALICE: "already_blocked"}


# Deletes


def read_notes(ledger: sqlite3.Connection, job_id: int) -> dict[str, str | None]:
    return dict(ledger.execute("SELECT subject_did, note FROM items WHERE job_id = ?", (job_id,)))


def test_revert_skips_records_already_deleted(ledger: sqlite3.Connection, pds: FakePds) -> None:
    target_job = block(ledger, ALICE, BOB, pds=pds)
    bob_key = read_key(ledger, target_job, BOB)
    alice_key = read_key(ledger, target_job, ALICE)
    assert alice_key is not None
    revert_job = revert(ledger, target_job)
    pds.delete_record(BLOCK, alice_key)
    reconcile_ledger(ledger, Repository(pds.make_client(), pds.origin, pds.did), give_up)

    run_jobs(ledger, pds)

    assert [write["rkey"] for write in pds.requests[-1].body["writes"]] == [bob_key]
    assert read_outcomes(ledger, revert_job) == {ALICE: "applied", BOB: "applied"}
    assert read_notes(ledger, revert_job) == {ALICE: "already absent", BOB: None}
    assert read_notes(ledger, target_job) == {ALICE: "unblocked externally", BOB: None}
    assert read_job(ledger, revert_job)["status"] == "completed"
    assert pds.blocks == {}


def test_resumed_revert_skips_what_a_later_revert_has_deleted(
    ledger: sqlite3.Connection, pds: FakePds
) -> None:
    target_job = block(ledger, ALICE, pds=pds)
    earlier_revert = revert(ledger, target_job)
    cancel(ledger, earlier_revert)
    revert(ledger, target_job)
    run_jobs(ledger, pds)
    request_count = len(pds.requests)

    resume(ledger, earlier_revert)
    run_jobs(ledger, pds)

    assert len(pds.requests) == request_count
    assert read_notes(ledger, earlier_revert) == {ALICE: "already absent"}
    assert read_job(ledger, earlier_revert)["status"] == "completed"


def test_revert_marks_original_item_reverted_so_later_job_blocks_again(
    ledger: sqlite3.Connection, pds: FakePds
) -> None:
    target_job = block(ledger, ALICE, pds=pds)
    old_blocks = pds.blocks
    revert(ledger, target_job)
    run_jobs(ledger, pds)
    assert read_outcomes(ledger, target_job) == {ALICE: "reverted"}

    # This listing began before the delete, so it still has the record.
    old_lists = AccountLists(followed_dids=NOBODY, block_records=old_blocks)
    summary = preview_accounts(ledger, [NamedAccount(did=ALICE)], old_lists, LATER)
    assert summary.accounts_to_block == 1
    start_job(ledger, summary.job_id, old_lists, LATER, expected_count=1)
    run_jobs(ledger, pds)

    assert list(pds.blocks.values()) == [ALICE]
    assert old_blocks.keys().isdisjoint(pds.blocks)
    assert read_outcomes(ledger, summary.job_id) == {ALICE: "applied"}


def test_revert_deletes_duplicate_when_other_job_already_applied(
    ledger: sqlite3.Connection, pds: FakePds
) -> None:
    target_job = block(ledger, ALICE, pds=pds)
    # The other job must not see this block, or it would leave the account out.
    ledger.execute("UPDATE items SET status = 'reverted'")
    other_job = block(ledger, ALICE, pds=pds)
    ledger.execute("UPDATE items SET status = 'applied'")
    other_key = read_key(ledger, other_job, ALICE)
    assert len(pds.blocks) == 2

    revert_job = revert(ledger, target_job)
    run_jobs(ledger, pds)

    assert pds.blocks == {other_key: ALICE}
    assert read_outcomes(ledger, revert_job) == {ALICE: "applied"}
    assert read_outcomes(ledger, target_job) == {ALICE: "reverted"}
    assert read_outcomes(ledger, other_job) == {ALICE: "applied"}


def test_job_started_during_a_revert_keeps_its_blocks(
    ledger: sqlite3.Connection, pds: FakePds
) -> None:
    target_job = block(ledger, ALICE, BOB, CAROL, pds=pds)
    keys = {did: read_key(ledger, target_job, did) for did in (ALICE, BOB, CAROL)}
    revert_job = revert(ledger, target_job)
    preview(ledger, CAROL)
    older_job = start(ledger, ALICE)
    newer_job = start(ledger, ALICE, BOB)
    blocks_before_batches = []

    run_jobs(ledger, pds, before_batch=lambda: blocks_before_batches.append(pds.blocks))

    # The records move to the other jobs, so the accounts are blocked all the time.
    assert pds.blocks == {keys[ALICE]: ALICE, keys[BOB]: BOB}
    assert all(pds.blocks.items() <= blocks.items() for blocks in blocks_before_batches)
    assert read_outcomes(ledger, older_job) == {ALICE: "applied"}
    assert read_outcomes(ledger, newer_job) == {ALICE: "already_blocked", BOB: "applied"}
    assert read_outcomes(ledger, revert_job) == {
        ALICE: "skipped",
        BOB: "skipped",
        CAROL: "applied",
    }
    assert read_notes(ledger, revert_job) == {
        ALICE: f"handed over to job {older_job}",
        BOB: f"handed over to job {newer_job}",
        CAROL: None,
    }
    assert read_outcomes(ledger, target_job) == dict.fromkeys((ALICE, BOB, CAROL), "reverted")
    # The new owner can be reverted like any other job.
    revert(ledger, newer_job)
    run_jobs(ledger, pds)
    assert pds.blocks == {keys[ALICE]: ALICE}


# Each two of these jobs share an account that no other job has, and all of them share one.
OVERLAPPING_JOBS = (
    ("all", "1", "1-2", "1-3", "1-4"),
    ("2", "1-2", "2-3", "all", "2-4"),
    ("1-3", "2-3", "3", "3-4", "all"),
    ("3-4", "all", "4", "1-4", "2-4"),
)
OVERLAPPING_JOB_DIDS = tuple(
    tuple(f"did:web:account-{name}.example" for name in names) for names in OVERLAPPING_JOBS
)


@pytest.mark.parametrize("runs_between", [True, False], ids=["one-by-one", "all-at-once"])
@pytest.mark.parametrize(
    "order",
    [order for count in range(1, 5) for order in permutations(range(count))],
    ids=lambda order: "-".join(str(index + 1) for index in order),
)
def test_reverting_all_overlapping_jobs_in_any_order_leaves_no_blocks(
    ledger: sqlite3.Connection, pds: FakePds, order: Sequence[int], runs_between: bool
) -> None:
    jobs_left = {
        block(ledger, *dids, pds=pds): set(dids) for dids in OVERLAPPING_JOB_DIDS[: len(order)]
    }
    job_ids = list(jobs_left)
    assert sorted(pds.blocks.values()) == sorted(set().union(*jobs_left.values()))

    # Each job is reverted once. A second revert would hide a record that it received later.
    for index in order:
        revert(ledger, job_ids[index])
        del jobs_left[job_ids[index]]
        if runs_between:
            run_jobs(ledger, pds)
            assert sorted(pds.blocks.values()) == sorted(set().union(*jobs_left.values()))
    run_jobs(ledger, pds)

    assert pds.blocks == {}
    owners = ledger.execute(
        "SELECT count(*) FROM items WHERE operation = 'create' AND status = 'applied'"
    )
    assert owners.fetchone() == (0,)


@pytest.mark.parametrize("order", list(permutations(range(4))))
def test_jobs_started_during_the_reverts_of_others_can_be_reverted_too(
    ledger: sqlite3.Connection, pds: FakePds, order: Sequence[int]
) -> None:
    """Start each job while a delete batch of the job before it is in flight."""
    clock = FakeClock(NOW)
    job_ids = [block(ledger, *OVERLAPPING_JOB_DIDS[order[0]], pds=pds)]
    for index in order[1:]:
        revert(ledger, job_ids[-1])
        batch = build_next_batch(ledger, CAPS, SizeLimits(), clock)
        assert isinstance(batch, Batch)
        dids = OVERLAPPING_JOB_DIDS[index]
        job_ids.append(start(ledger, *dids))
        settle_batch(ledger, batch, send_to(pds, clock, batch), CAPS, clock)
        run_jobs(ledger, pds)
        assert sorted(pds.blocks.values()) == sorted(dids)

    revert(ledger, job_ids[-1])
    run_jobs(ledger, pds)

    assert pds.blocks == {}
