"""Tests for the status report, which reads the ledger and changes nothing."""

import sqlite3
from collections.abc import Iterator, Sequence
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import assert_never

import pytest
from fake_clock import FakeClock

from bluesky_blocker.batches import (
    Batch,
    JobCompleted,
    NothingToDo,
    SizeLimits,
    Wait,
    build_next_batch,
)
from bluesky_blocker.clock import to_microseconds
from bluesky_blocker.config import DEFAULT_DAILY_CAP, DEFAULT_HOURLY_CAP
from bluesky_blocker.exclusions import Choice
from bluesky_blocker.jobs import (
    AccountLists,
    NamedAccount,
    UnknownJobError,
    cancel_job,
    preview_accounts,
    set_choices,
    start_job,
)
from bluesky_blocker.ledger import BatchOutcome, bind_owner, open_ledger
from bluesky_blocker.limits import Caps
from bluesky_blocker.repository import BlockCreate
from bluesky_blocker.reverts import preview_revert, start_revert
from bluesky_blocker.settlement import Reply, settle_batch, settle_from_records
from bluesky_blocker.status import Report, describe_job, describe_report, read_report

NOW = datetime(2026, 1, 2, 3, 4, tzinfo=UTC)
HOUR = timedelta(hours=1)
DAY = timedelta(hours=24)

OWNER = "did:plc:owner"
ALICE = "did:plc:alice"
BOB = "did:plc:bob"
CAROL = "did:plc:carol"
DEFAULT_CAPS = Caps(hourly=DEFAULT_HOURLY_CAP, daily=DEFAULT_DAILY_CAP)
NO_LISTS = AccountLists(followed_dids=frozenset(), block_records={})


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock(NOW)


@pytest.fixture
def ledger(tmp_path: Path) -> Iterator[sqlite3.Connection]:
    with closing(open_ledger(tmp_path / "state.db", NOW)) as connection:
        bind_owner(connection, OWNER)
        yield connection


def _dids(prefix: str, count: int) -> list[str]:
    return [f"did:plc:{prefix}{number:05d}" for number in range(count)]


def _block_job(connection: sqlite3.Connection, dids: Sequence[str], now: datetime) -> int:
    """Preview and start a block job of these accounts, and return its ID."""
    accounts = [NamedAccount(did=did) for did in dids]
    job_id = preview_accounts(connection, accounts, NO_LISTS, now).job_id
    start_job(connection, job_id, NO_LISTS, now, expected_count=len(dids))
    return job_id


def _build(connection: sqlite3.Connection, caps: Caps, clock: FakeClock) -> Batch:
    result = build_next_batch(connection, caps, SizeLimits(), clock)
    assert isinstance(result, Batch)
    return result


def _apply(connection: sqlite3.Connection, batch: Batch, caps: Caps, clock: FakeClock) -> None:
    reply = Reply(outcome=BatchOutcome.APPLIED, limit=None)
    settle_batch(connection, batch, reply, caps, clock)


def _text(connection: sqlite3.Connection, caps: Caps, now: datetime) -> str:
    return describe_report(read_report(connection, caps, now))


def _applied_block_job(
    connection: sqlite3.Connection, clock: FakeClock, dids: Sequence[str], sent_at: datetime
) -> tuple[int, Batch]:
    """Block the accounts in one batch that is applied at `sent_at`, and return the job and batch."""
    clock.time = sent_at
    job_id = _block_job(connection, dids, sent_at)
    batch = _build(connection, DEFAULT_CAPS, clock)
    _apply(connection, batch, DEFAULT_CAPS, clock)
    # Asking for the next batch completes the job, because nothing is pending.
    assert isinstance(build_next_batch(connection, DEFAULT_CAPS, SizeLimits(), clock), JobCompleted)
    clock.time = NOW
    return job_id, batch


def _run_to_end(connection: sqlite3.Connection, caps: Caps, clock: FakeClock) -> datetime:
    """Send every batch as the worker would, sleeping on the fake clock. Return the last send."""
    last_send_time = clock.now()
    while True:
        result = build_next_batch(connection, caps, SizeLimits(), clock)
        match result:
            case Batch():
                last_send_time = clock.now()
                _apply(connection, result, caps, clock)
            case Wait():
                clock.sleep((result.until - clock.now()).total_seconds())
            case JobCompleted() | NothingToDo():
                return last_send_time
            case _:
                assert_never(result)


def test_status_shows_the_daily_wait(ledger: sqlite3.Connection, clock: FakeClock) -> None:
    # Two accounts fill the daily cap, and the hourly cap also lets them through in an hour.
    caps = Caps(hourly=6, daily=6)
    _block_job(ledger, _dids("daily", 4), NOW)
    _apply(ledger, _build(ledger, caps, clock), caps, clock)

    text = _text(ledger, caps, NOW)

    assert "The rate limit has room for the next batch at 2026-01-03 03:04 UTC (in 24 h)." in text


def test_status_shows_the_hourly_wait(ledger: sqlite3.Connection, clock: FakeClock) -> None:
    caps = Caps(hourly=6, daily=600)
    _block_job(ledger, _dids("hourly", 4), NOW)
    _apply(ledger, _build(ledger, caps, clock), caps, clock)

    text = _text(ledger, caps, NOW)

    assert "The rate limit has room for the next batch at 2026-01-02 04:04 UTC (in 1 h)." in text


def test_no_wait_is_shown_while_a_batch_fits(ledger: sqlite3.Connection) -> None:
    _block_job(ledger, _dids("fits", 2), NOW)

    text = _text(ledger, DEFAULT_CAPS, NOW)

    assert "rate limit" not in text


def test_estimate_matches_the_batches_that_the_worker_would_send(
    ledger: sqlite3.Connection, clock: FakeClock
) -> None:
    # 40 accounts cost 120 points, which is four daily caps of 30 points.
    caps = Caps(hourly=15, daily=30)
    _block_job(ledger, _dids("estimate", 40), NOW)
    estimate = read_report(ledger, caps, NOW).jobs[0].finish_estimate

    last_send_time = _run_to_end(ledger, caps, clock)

    assert estimate is not None
    assert estimate == last_send_time
    assert last_send_time - NOW >= 3 * DAY


def test_estimate_counts_the_shorter_jobs_first(ledger: sqlite3.Connection) -> None:
    # Two accounts per hour. The longer job has the lower ID, so only the length decides.
    caps = Caps(hourly=6, daily=600)
    longer_job = _block_job(ledger, _dids("longer", 6), NOW)
    shorter_job = _block_job(ledger, _dids("shorter", 2), NOW)

    report = read_report(ledger, caps, NOW)
    estimates = {job.job_id: job.finish_estimate for job in report.jobs}

    shorter_estimate = estimates[shorter_job]
    longer_estimate = estimates[longer_job]
    assert shorter_estimate is not None
    assert longer_estimate is not None
    assert shorter_estimate == NOW
    assert shorter_estimate < longer_estimate


def test_estimate_of_a_revert_costs_one_point_for_each_block(
    ledger: sqlite3.Connection, clock: FakeClock
) -> None:
    # The blocks were sent more than 24 hours ago, so they do not use the caps now.
    block_job, batch = _applied_block_job(ledger, clock, _dids("revert", 4), NOW - 25 * HOUR)
    listing = AccountLists(
        followed_dids=frozenset(),
        block_records={
            write.key: write.subject_did for write in batch.writes if isinstance(write, BlockCreate)
        },
    )
    revert_job = preview_revert(ledger, block_job, listing, NOW, listing_began_at=NOW).job_id
    start_revert(ledger, revert_job, listing, NOW, listing_began_at=NOW, expected_count=4)

    # Four blocks fit in one batch of four points. At three points each they would not.
    caps = Caps(hourly=4, daily=600)
    report = read_report(ledger, caps, NOW)
    estimates = {job.job_id: job.finish_estimate for job in report.jobs}

    assert estimates[revert_job] == NOW


def test_worker_problem_is_shown_with_its_time(ledger: sqlite3.Connection) -> None:
    problem_at = datetime(2026, 1, 2, 3, 0, tzinfo=UTC)
    problem = "com.atproto.repo.listRecords: HTTP 502. Trying again at 2026-01-02T03:10:00+00:00"
    ledger.execute(
        "UPDATE ledger_meta SET worker_error = ?, worker_error_at = ?",
        (problem, to_microseconds(problem_at)),
    )

    first_paragraph = describe_report(read_report(ledger, DEFAULT_CAPS, NOW)).split("\n\n")[0]

    assert first_paragraph == f"Worker problem at 2026-01-02 03:00 UTC: {problem}"


def test_details_of_a_cancelling_job_show_the_worker_problem(
    ledger: sqlite3.Connection, clock: FakeClock
) -> None:
    caps = Caps(hourly=3, daily=600)
    cancelling_job = _block_job(ledger, [ALICE], NOW)
    waiting_job = _block_job(ledger, [BOB, CAROL], NOW)
    _build(ledger, caps, clock)
    cancel_job(ledger, cancelling_job, NOW)
    ledger.execute(
        "UPDATE ledger_meta SET worker_error = 'synthetic problem', worker_error_at = ?",
        (to_microseconds(NOW),),
    )
    report = read_report(ledger, caps, NOW)

    problem = "Worker problem at 2026-01-02 03:04 UTC: synthetic problem"
    assert describe_job(report, waiting_job).startswith(
        f"{problem}\n\nThe rate limit has room for the next batch at"
    )
    # This job sends no other batch, so it does not wait for the rate limit.
    assert describe_job(report, cancelling_job).startswith(
        f"{problem}\n\nJob 1 (block): cancelling"
    )


def test_failed_items_are_counted_as_done_and_shown(
    ledger: sqlite3.Connection, clock: FakeClock
) -> None:
    _block_job(ledger, [ALICE], NOW)
    batch = _build(ledger, DEFAULT_CAPS, clock)
    rejection = Reply(outcome=BatchOutcome.REJECTED, limit=None, error="InvalidRequest")
    settle_batch(ledger, batch, rejection, DEFAULT_CAPS, clock)
    settle_from_records(ledger, batch, frozenset(), DEFAULT_CAPS, clock)

    text = _text(ledger, DEFAULT_CAPS, NOW)

    assert "Job 1 (block): running, 1 of 1 done, 1 failed" in text


def test_batch_in_flight_is_shown(ledger: sqlite3.Connection, clock: FakeClock) -> None:
    _block_job(ledger, [ALICE, BOB], NOW)
    _build(ledger, DEFAULT_CAPS, clock)

    text = _text(ledger, DEFAULT_CAPS, NOW)

    assert (
        "Job 1 (block): running, 0 of 2 done, ends at about 2026-01-02 03:04 UTC, "
        "waiting for the result of a batch"
    ) in text


def test_preview_shows_what_it_would_block(ledger: sqlite3.Connection) -> None:
    accounts = [NamedAccount(did=OWNER), NamedAccount(did=ALICE), NamedAccount(did=BOB)]
    preview_accounts(ledger, accounts, NO_LISTS, NOW)

    text = _text(ledger, DEFAULT_CAPS, NOW)

    assert text == "Job 1 (block): preview, would block 2 accounts"


def test_preview_of_a_revert_shows_what_it_would_delete(
    ledger: sqlite3.Connection, clock: FakeClock
) -> None:
    block_job, batch = _applied_block_job(ledger, clock, [ALICE, BOB], NOW - 25 * HOUR)
    listing = AccountLists(
        followed_dids=frozenset(),
        block_records={
            write.key: write.subject_did for write in batch.writes if isinstance(write, BlockCreate)
        },
    )
    preview_revert(ledger, block_job, listing, NOW, listing_began_at=NOW)

    text = _text(ledger, DEFAULT_CAPS, NOW)

    assert text.endswith("Job 2 (revert of job 1): preview, would delete 2 blocks")
    # As in a ledger of an older version.
    ledger.execute("UPDATE jobs SET blocks_to_delete = NULL")
    assert _text(ledger, DEFAULT_CAPS, NOW).endswith("Job 2 (revert of job 1): preview")


def test_followed_accounts_are_counted_also_if_they_are_blocked_anyway(
    ledger: sqlite3.Connection,
) -> None:
    lists = AccountLists(followed_dids=frozenset({ALICE, BOB}), block_records={})
    accounts = [NamedAccount(did=did) for did in (ALICE, BOB, CAROL)]
    job_id = preview_accounts(ledger, accounts, lists, NOW).job_id
    set_choices(ledger, job_id, {ALICE}, Choice.SELECTED)

    (job,) = read_report(ledger, DEFAULT_CAPS, NOW).jobs

    assert (job.followed_count, job.followed_pending_count) == (2, 1)


def test_preview_shows_when_it_would_end(ledger: sqlite3.Connection) -> None:
    caps = Caps(hourly=6, daily=24)
    lists = AccountLists(followed_dids=frozenset(), block_records={})
    dids = [f"did:web:account-{n}.example" for n in range(6)]
    first, _ = (
        preview_accounts(ledger, [NamedAccount(did=did) for did in group], lists, NOW).job_id
        for group in (dids[:2], dids[2:])
    )
    start_job(ledger, first, lists, NOW, expected_count=2)

    started, preview = read_report(ledger, caps, NOW).jobs

    # Two blocks fit in an hour, and the shorter job goes first.
    assert (started.finish_estimate, started.preview_estimate) == (NOW, None)
    assert (preview.finish_estimate, preview.preview_estimate) == (None, NOW + 2 * HOUR)
    paused = read_report(ledger, caps, NOW, is_paused=True).jobs[1]
    assert paused.preview_estimate is None


def test_job_details_show_counts_and_reasons(ledger: sqlite3.Connection) -> None:
    lists = AccountLists(followed_dids=frozenset({ALICE}), block_records={})
    accounts = [NamedAccount(did=did) for did in (OWNER, ALICE, BOB, CAROL)]
    job_id = preview_accounts(ledger, accounts, lists, NOW).job_id
    start_job(ledger, job_id, lists, NOW, expected_count=2)

    text = describe_job(read_report(ledger, DEFAULT_CAPS, NOW), job_id)

    assert text == (
        "Job 1 (block): queued, 0 of 2 done, ends at about 2026-01-02 03:04 UTC\n"
        "\n"
        "Started: 2026-01-02 03:04 UTC\n"
        "\n"
        "Accounts:\n"
        "  pending: 2\n"
        "\n"
        "Left out:\n"
        "  following: 1\n"
        "  self: 1"
    )


def test_details_of_an_unknown_job_are_refused(ledger: sqlite3.Connection) -> None:
    report = read_report(ledger, DEFAULT_CAPS, NOW)

    with pytest.raises(UnknownJobError, match="there is no job 99"):
        describe_job(report, 99)


def test_empty_ledger_has_no_jobs(ledger: sqlite3.Connection) -> None:
    assert _text(ledger, DEFAULT_CAPS, NOW) == "There are no jobs."


@pytest.mark.parametrize(
    ("wait", "expected"),
    [
        (timedelta(seconds=1), "1 min"),
        (timedelta(minutes=59, seconds=1), "1 h"),
        (timedelta(hours=1), "1 h"),
        (timedelta(hours=47, minutes=59), "47 h 59 min"),
        (timedelta(hours=48), "2 d"),
        (timedelta(hours=48, seconds=1), "2 d 1 h"),
    ],
)
def test_durations_are_rounded_up(wait: timedelta, expected: str) -> None:
    report = Report(
        now=NOW,
        worker_error=None,
        worker_error_at=None,
        next_send_time=NOW + wait,
        jobs=(),
        are_ties_complete=False,
    )

    assert f"(in {expected})." in describe_report(report)


def test_reading_the_status_changes_nothing(ledger: sqlite3.Connection, clock: FakeClock) -> None:
    _block_job(ledger, _dids("read", 4), NOW)
    _apply(ledger, _build(ledger, DEFAULT_CAPS, clock), DEFAULT_CAPS, clock)
    before = list(ledger.iterdump())

    describe_report(read_report(ledger, Caps(hourly=6, daily=6), NOW))

    assert list(ledger.iterdump()) == before


def test_estimate_of_a_full_run_is_fast(ledger: sqlite3.Connection) -> None:
    _block_job(ledger, _dids("full", 27_600), NOW)

    estimate = read_report(ledger, DEFAULT_CAPS, NOW).jobs[0].finish_estimate

    assert estimate is not None
    assert 50 * HOUR <= estimate - NOW <= 56 * HOUR
