"""Tests for building batches."""

import sqlite3
from collections.abc import Iterator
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
    UnsettledBatchError,
    Wait,
    build_next_batch,
)
from bluesky_blocker.clock import to_microseconds
from bluesky_blocker.config import (
    DEFAULT_DAILY_CAP,
    DEFAULT_HOURLY_CAP,
    POINTS_PER_CREATE,
    POINTS_PER_DELETE,
)
from bluesky_blocker.jobs import (
    AccountLists,
    NamedAccount,
    list_items,
    preview_accounts,
    start_job,
)
from bluesky_blocker.ledger import BatchOutcome, bind_owner, open_ledger
from bluesky_blocker.limits import MAXIMUM_BATCH_SIZE, Caps, LimitHeaders
from bluesky_blocker.repository import BlockCreate, BlockDelete
from bluesky_blocker.tid import next_record_key

NOW = datetime(2026, 1, 2, 3, 4, 5, 678_901, tzinfo=UTC)
MINUTE = timedelta(minutes=1)
HOUR = timedelta(hours=1)
DAY = timedelta(hours=24)

OWNER = "did:plc:owner"
ALICE = "did:plc:alice"
BOB = "did:plc:bob"
CAROL = "did:plc:carol"
DAVE = "did:web:dave.example"
ERIN = "did:plc:erin"
FRANK = "did:plc:frank"

DEFAULT_CAPS = Caps(hourly=DEFAULT_HOURLY_CAP, daily=DEFAULT_DAILY_CAP)
# A batch has at most two accounts, and the next batch must wait for an hour.
TWO_PER_HOUR = Caps(hourly=2 * POINTS_PER_CREATE, daily=DEFAULT_DAILY_CAP)

# No batch was rejected, so every job can send full batches.
NO_SIZE_LIMITS = SizeLimits()

NO_LISTS = AccountLists(followed_dids=frozenset(), block_records={})


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock(NOW)


@pytest.fixture
def ledger(tmp_path: Path) -> Iterator[sqlite3.Connection]:
    with closing(open_ledger(tmp_path / "state.db", NOW)) as connection:
        bind_owner(connection, OWNER)
        yield connection


def preview(ledger: sqlite3.Connection, *dids: str) -> int:
    accounts = [NamedAccount(did=did) for did in dids]
    return preview_accounts(ledger, accounts, NO_LISTS, NOW).job_id


def start(ledger: sqlite3.Connection, *dids: str, expected_count: int | None = None) -> int:
    """Start a job that blocks these accounts, and return its ID."""
    job_id = preview(ledger, *dids)
    count = len(dids) if expected_count is None else expected_count
    start_job(ledger, job_id, NO_LISTS, NOW, expected_count=count)
    return job_id


def start_revert(ledger: sqlite3.Connection, target_job: int) -> int:
    """Start a job that deletes the applied blocks of another job, and return its ID."""
    job_id = ledger.execute(
        """
        INSERT INTO jobs (action, reverts_job_id, status, created_at, started_at)
        VALUES ('revert', ?, 'queued', 0, 0)
        """,
        (target_job,),
    ).lastrowid
    assert job_id is not None
    ledger.execute(
        """
        INSERT INTO items (job_id, operation, source_item_id, subject_did, rkey, status)
        SELECT ?, 'delete', id, subject_did, rkey, 'pending' FROM items
        WHERE job_id = ? AND status = 'applied'
        """,
        (job_id, target_job),
    )
    return job_id


def set_items(
    ledger: sqlite3.Connection, job_id: int, status: str, *, key: str | None = None
) -> None:
    """Put every item of a job in a state that only the worker sets."""
    ledger.execute(
        "UPDATE items SET status = ?, rkey = coalesce(?, rkey) WHERE job_id = ?",
        (status, key, job_id),
    )


def add_batch(
    ledger: sqlite3.Connection,
    job_id: int,
    sent_at: datetime,
    *,
    outcome: str | None = None,
    limit: LimitHeaders | None = None,
) -> None:
    """Record a request that used the points of one block."""
    ledger.execute(
        """
        INSERT INTO batches (job_id, sent_at, points, outcome, limit_remaining, limit_reset_at)
        VALUES (?, ?, ?, ?, ?, ?)
        """,
        (
            job_id,
            to_microseconds(sent_at),
            POINTS_PER_CREATE,
            outcome,
            None if limit is None else limit.remaining,
            None if limit is None else to_microseconds(limit.reset_at),
        ),
    )


def build(ledger: sqlite3.Connection, clock: FakeClock, caps: Caps = DEFAULT_CAPS) -> Batch:
    """Build a batch, and fail if there is a reason not to."""
    result = build_next_batch(ledger, caps, NO_SIZE_LIMITS, clock)
    assert isinstance(result, Batch)
    return result


def apply_batch(ledger: sqlite3.Connection, batch: Batch) -> None:
    """Settle a batch as if the server had written it."""
    ledger.execute("UPDATE items SET status = 'applied' WHERE batch_id = ?", (batch.batch_id,))


def run_jobs(
    ledger: sqlite3.Connection, clock: FakeClock, caps: Caps = DEFAULT_CAPS
) -> list[Batch | JobCompleted]:
    """Run until there is nothing to do, and return every batch and completion in order."""
    results: list[Batch | JobCompleted] = []
    while True:
        result = build_next_batch(ledger, caps, NO_SIZE_LIMITS, clock)
        match result:
            case Batch():
                results.append(result)
                apply_batch(ledger, result)
            case JobCompleted():
                results.append(result)
            case Wait():
                assert result.until > clock.time
                clock.time = result.until
            case NothingToDo():
                return results
            case _:
                assert_never(result)


def read_subjects(batch: Batch) -> list[str]:
    """Return the accounts that a batch blocks, in the order sent."""
    return [write.subject_did for write in batch.writes if isinstance(write, BlockCreate)]


def run_batches(ledger: sqlite3.Connection, clock: FakeClock) -> list[Batch]:
    """Run until there is nothing to do, and return every batch in order."""
    return [result for result in run_jobs(ledger, clock) if isinstance(result, Batch)]


def read_outcomes(ledger: sqlite3.Connection, job_id: int) -> dict[str | None, str]:
    """Return the exclusion of each skipped account, and the status of each other account."""
    return {item.did: item.exclusion or item.status for item in list_items(ledger, job_id)}


def read_table(ledger: sqlite3.Connection, table: str) -> list[tuple[object, ...]]:
    return ledger.execute(f"SELECT * FROM {table} ORDER BY id").fetchall()


def test_short_job_finishes_before_an_earlier_long_job(
    ledger: sqlite3.Connection, clock: FakeClock
) -> None:
    long_job = start(ledger, ALICE, BOB, CAROL, DAVE, ERIN, FRANK)
    first_batch = build(ledger, clock, TWO_PER_HOUR)
    apply_batch(ledger, first_batch)
    short_job = start(ledger, "did:plc:grace", "did:plc:heidi", "did:plc:ivan")

    results = run_jobs(ledger, clock, TWO_PER_HOUR)

    assert first_batch.job_id == long_job
    steps = [
        (result.job_id, len(result.writes) if isinstance(result, Batch) else "completed")
        for result in results
    ]
    assert steps == [
        (short_job, 2),
        (short_job, 1),
        (short_job, "completed"),
        (long_job, 2),
        (long_job, 2),
        (long_job, "completed"),
    ]


def test_short_job_overlap_does_not_create_duplicate_block(
    ledger: sqlite3.Connection, clock: FakeClock
) -> None:
    long_job = start(ledger, ALICE, BOB, CAROL, DAVE)
    short_job = start(ledger, CAROL, ALICE)

    batches = run_batches(ledger, clock)

    created = [did for batch in batches for did in read_subjects(batch)]
    assert created == [CAROL, ALICE, BOB, DAVE]
    assert read_outcomes(ledger, short_job) == {CAROL: "applied", ALICE: "applied"}
    assert read_outcomes(ledger, long_job) == {
        ALICE: "already_blocked",
        BOB: "applied",
        CAROL: "already_blocked",
        DAVE: "applied",
    }


@pytest.mark.parametrize(
    "status", ["queued", "running", "cancelling", "cancelled", "failed", "completed"]
)
def test_no_batch_is_built_while_one_is_unsettled(
    ledger: sqlite3.Connection, clock: FakeClock, status: str
) -> None:
    unsettled_job = start(ledger, ALICE, BOB)
    unsettled_batch = build(ledger, clock)
    ledger.execute("UPDATE jobs SET status = ? WHERE id = ?", (status, unsettled_job))
    waiting_job = start(ledger, CAROL)
    saved_tables = [read_table(ledger, table) for table in ("jobs", "items", "batches")]

    with pytest.raises(UnsettledBatchError, match=f"job {unsettled_job}"):
        build_next_batch(ledger, DEFAULT_CAPS, NO_SIZE_LIMITS, clock)

    assert [read_table(ledger, table) for table in ("jobs", "items", "batches")] == saved_tables
    apply_batch(ledger, unsettled_batch)
    assert [batch.job_id for batch in run_batches(ledger, clock)] == [waiting_job]


def test_batch_is_recorded_before_it_is_sent(ledger: sqlite3.Connection, clock: FakeClock) -> None:
    job_id = start(ledger, CAROL, ALICE, BOB)
    (created_at,) = ledger.execute("SELECT record_created_at FROM jobs").fetchone()

    batch = build(ledger, clock)

    keys = [write.key for write in batch.writes]
    assert batch.job_id == job_id
    assert batch.writes == tuple(
        BlockCreate(key=key, subject_did=did, created_at=created_at)
        for key, did in zip(keys, [CAROL, ALICE, BOB], strict=True)
    )
    items = ledger.execute(
        "SELECT subject_did, status, rkey, batch_id FROM items ORDER BY id"
    ).fetchall()
    assert items == [
        (did, "in_flight", key, batch.batch_id)
        for did, key in zip([CAROL, ALICE, BOB], keys, strict=True)
    ]
    batches = ledger.execute(
        "SELECT id, job_id, resend_of, sent_at, points, outcome FROM batches"
    ).fetchall()
    assert batches == [
        (batch.batch_id, job_id, None, to_microseconds(NOW), 3 * POINTS_PER_CREATE, None)
    ]
    assert ledger.execute("SELECT status FROM jobs").fetchone() == ("running",)


@pytest.mark.parametrize("status", ["applied", "failed", "reverted"])
def test_record_keys_are_later_than_every_key_in_the_ledger(
    ledger: sqlite3.Connection, clock: FakeClock, status: str
) -> None:
    # The clock was ahead when this key was made, or `rebuild` added it.
    last_key = next_record_key(NOW + DAY, None)
    earlier_job = start(ledger, ALICE)
    set_items(ledger, earlier_job, status, key=last_key)
    ledger.execute("UPDATE jobs SET status = 'completed'")
    start(ledger, BOB, CAROL, DAVE)

    keys = [write.key for write in build(ledger, clock).writes]

    assert keys == sorted(set(keys))
    assert keys[0] > last_key


def test_job_with_the_fewest_accounts_left_goes_first(
    ledger: sqlite3.Connection, clock: FakeClock
) -> None:
    nearly_done_job = start(ledger, ALICE, BOB, CAROL, DAVE)
    apply_batch(ledger, build(ledger, clock, TWO_PER_HOUR))
    start(ledger, "did:plc:grace", "did:plc:heidi", "did:plc:ivan")
    clock.time = NOW + HOUR

    assert build(ledger, clock, TWO_PER_HOUR).job_id == nearly_done_job


def test_equally_short_jobs_run_in_the_order_added(
    ledger: sqlite3.Connection, clock: FakeClock
) -> None:
    first_job = preview(ledger, ALICE)
    second_job = start(ledger, BOB)
    start_job(ledger, first_job, NO_LISTS, NOW, expected_count=1)

    assert [batch.job_id for batch in run_batches(ledger, clock)] == [first_job, second_job]


def test_job_whose_accounts_are_all_blocked_completes_without_a_batch(
    ledger: sqlite3.Connection, clock: FakeClock
) -> None:
    job_id = start(ledger, ALICE)
    earlier_job = start(ledger, ALICE)
    set_items(ledger, earlier_job, "applied", key=next_record_key(NOW, None))
    ledger.execute("UPDATE jobs SET status = 'completed' WHERE id = ?", (earlier_job,))
    clock.time = NOW + HOUR

    assert build_next_batch(ledger, DEFAULT_CAPS, NO_SIZE_LIMITS, clock) == JobCompleted(
        job_id=job_id
    )

    job = ledger.execute("SELECT status, finished_at FROM jobs WHERE id = ?", (job_id,)).fetchone()
    assert job == ("completed", to_microseconds(NOW + HOUR))
    assert build_next_batch(ledger, DEFAULT_CAPS, NO_SIZE_LIMITS, clock) == NothingToDo()
    assert read_table(ledger, "batches") == []


def test_account_is_blocked_again_after_a_revert_deleted_its_block(
    ledger: sqlite3.Connection, clock: FakeClock
) -> None:
    earlier_job = start(ledger, ALICE)
    set_items(ledger, earlier_job, "applied", key=next_record_key(NOW, None))
    revert_job = start_revert(ledger, earlier_job)
    set_items(ledger, revert_job, "applied")
    set_items(ledger, earlier_job, "reverted")
    ledger.execute("UPDATE jobs SET status = 'completed'")
    job_id = start(ledger, ALICE)

    batch = build(ledger, clock)

    assert batch.job_id == job_id
    assert read_subjects(batch) == [ALICE]


@pytest.mark.parametrize("status", ["preview", "cancelling", "cancelled", "completed", "failed"])
def test_only_a_queued_or_running_job_is_built(
    ledger: sqlite3.Connection, clock: FakeClock, status: str
) -> None:
    preview(ledger, ALICE)
    started_at = None if status == "preview" else 0
    ledger.execute("UPDATE jobs SET status = ?, started_at = ?", (status, started_at))
    saved_jobs = read_table(ledger, "jobs")

    assert build_next_batch(ledger, DEFAULT_CAPS, NO_SIZE_LIMITS, clock) == NothingToDo()

    assert read_table(ledger, "jobs") == saved_jobs


def block(ledger: sqlite3.Connection, clock: FakeClock, *dids: str) -> int:
    """Complete a job that blocks these accounts, and return its ID."""
    job_id = start(ledger, *dids)
    run_jobs(ledger, clock)
    return job_id


def test_block_and_revert_jobs_share_one_queue(
    ledger: sqlite3.Connection, clock: FakeClock
) -> None:
    first_target = block(ledger, clock, ALICE)
    second_target = block(ledger, clock, BOB, CAROL)
    long_job = start(ledger, "did:plc:grace", "did:plc:heidi", "did:plc:ivan")
    long_revert = start_revert(ledger, second_target)
    short_job = start(ledger, DAVE)
    short_revert = start_revert(ledger, first_target)

    batches = run_batches(ledger, clock)

    assert [(batch.job_id, len(batch.writes)) for batch in batches] == [
        (short_job, 1),
        (short_revert, 1),
        (long_revert, 2),
        (long_job, 3),
    ]


def test_revert_without_deletes_completes_without_a_batch(
    ledger: sqlite3.Connection, clock: FakeClock
) -> None:
    target_job = start(ledger, ALICE)
    ledger.execute("UPDATE jobs SET status = 'cancelled'")
    revert_job = start_revert(ledger, target_job)

    assert run_jobs(ledger, clock) == [JobCompleted(job_id=revert_job)]


def test_delete_batch_is_recorded_before_it_is_sent(
    ledger: sqlite3.Connection, clock: FakeClock
) -> None:
    target_job = block(ledger, clock, CAROL, ALICE)
    keys = [key for (key,) in ledger.execute("SELECT rkey FROM items ORDER BY id")]
    revert_job = start_revert(ledger, target_job)

    batch = build(ledger, clock)

    assert batch.job_id == revert_job
    assert batch.writes == tuple(BlockDelete(key=key) for key in keys)
    items = ledger.execute(
        "SELECT status, rkey, batch_id FROM items WHERE job_id = ? ORDER BY id", (revert_job,)
    )
    assert items.fetchall() == [("in_flight", key, batch.batch_id) for key in keys]
    row = ledger.execute(
        "SELECT job_id, resend_of, sent_at, points, outcome FROM batches WHERE id = ?",
        (batch.batch_id,),
    ).fetchone()
    assert row == (revert_job, None, to_microseconds(NOW), 2 * POINTS_PER_DELETE, None)


def test_delete_costs_less_than_a_block(ledger: sqlite3.Connection, clock: FakeClock) -> None:
    target_job = block(ledger, clock, ALICE, BOB, CAROL, DAVE)
    clock.time = NOW + HOUR
    start_revert(ledger, target_job)
    # A batch of blocks would have one account here, and the next one would have to wait.
    caps = Caps(hourly=3 * POINTS_PER_DELETE, daily=DEFAULT_DAILY_CAP)
    first_batch = build(ledger, clock, caps)
    assert len(first_batch.writes) == 3
    apply_batch(ledger, first_batch)

    assert build_next_batch(ledger, caps, NO_SIZE_LIMITS, clock) == Wait(until=clock.time + HOUR)

    one_more = Caps(hourly=4 * POINTS_PER_DELETE, daily=DEFAULT_DAILY_CAP)
    assert len(build(ledger, clock, one_more).writes) == 1


def test_points_left_on_the_server_can_be_enough_for_a_delete_but_not_for_a_block(
    ledger: sqlite3.Connection, clock: FakeClock
) -> None:
    target_job = block(ledger, clock, ALICE)
    reset_at = NOW + 10 * MINUTE
    limit = LimitHeaders(remaining=POINTS_PER_DELETE, reset_at=reset_at)
    add_batch(ledger, target_job, NOW, limit=limit)
    revert_job = start_revert(ledger, target_job)

    batch = build(ledger, clock)

    assert batch.job_id == revert_job
    apply_batch(ledger, batch)
    start(ledger, BOB)
    results = [build_next_batch(ledger, DEFAULT_CAPS, NO_SIZE_LIMITS, clock) for _ in range(2)]
    assert results == [JobCompleted(job_id=revert_job), Wait(until=reset_at)]


def test_failed_build_of_a_delete_batch_changes_nothing(
    ledger: sqlite3.Connection, clock: FakeClock
) -> None:
    target_job = block(ledger, clock, ALICE, BOB, CAROL)
    start_revert(ledger, target_job)
    start(ledger, ALICE, expected_count=0)
    ledger.execute(
        "UPDATE items SET status = 'reverted' WHERE job_id = ? AND subject_did = ?",
        (target_job, BOB),
    )
    # The job with nothing to send is completed first.
    build_next_batch(ledger, DEFAULT_CAPS, NO_SIZE_LIMITS, clock)
    ledger.execute(
        """
        CREATE TRIGGER fail BEFORE INSERT ON batches
        BEGIN SELECT raise(ABORT, 'synthetic failure'); END
        """
    )
    saved_items = read_table(ledger, "items")

    with pytest.raises(sqlite3.IntegrityError, match="synthetic failure"):
        build_next_batch(ledger, DEFAULT_CAPS, NO_SIZE_LIMITS, clock)

    assert read_table(ledger, "items") == saved_items


def test_requests_of_every_job_and_outcome_count_toward_the_cap(
    ledger: sqlite3.Connection, clock: FakeClock
) -> None:
    job_id = start(ledger, ALICE, BOB)
    earlier_job = start(ledger, ALICE)
    set_items(ledger, earlier_job, "applied", key=next_record_key(NOW, None))
    revert_job = start_revert(ledger, earlier_job)
    ledger.execute("UPDATE jobs SET status = 'cancelled' WHERE id <> ?", (job_id,))
    # Together these leave no room for one more block. Without either, there is room.
    add_batch(ledger, revert_job, NOW - 30 * MINUTE, outcome=None)
    add_batch(ledger, earlier_job, NOW - 20 * MINUTE, outcome="uncertain")
    saved_batches = read_table(ledger, "batches")

    result = build_next_batch(ledger, TWO_PER_HOUR, NO_SIZE_LIMITS, clock)

    assert result == Wait(until=NOW + 30 * MINUTE)
    assert read_table(ledger, "batches") == saved_batches
    # What it found out about the accounts is kept, but nothing is in flight.
    assert read_outcomes(ledger, job_id) == {ALICE: "already_blocked", BOB: "pending"}
    clock.time = NOW + 30 * MINUTE
    assert build(ledger, clock, TWO_PER_HOUR).job_id == job_id


def test_requests_of_the_last_day_count_toward_the_daily_cap(
    ledger: sqlite3.Connection, clock: FakeClock
) -> None:
    earlier_job = start(ledger, ALICE)
    ledger.execute("UPDATE jobs SET status = 'cancelled'")
    add_batch(ledger, earlier_job, NOW - 23 * HOUR)
    start(ledger, BOB)
    one_per_day = Caps(hourly=POINTS_PER_CREATE, daily=POINTS_PER_CREATE)

    assert build_next_batch(ledger, one_per_day, NO_SIZE_LIMITS, clock) == Wait(until=NOW + HOUR)


def test_requests_with_a_refused_token_use_no_points(
    ledger: sqlite3.Connection, clock: FakeClock
) -> None:
    job_id = start(ledger, ALICE)
    for _ in range(5):
        add_batch(ledger, job_id, NOW - MINUTE, outcome="token_refused")

    assert build(ledger, clock, TWO_PER_HOUR).job_id == job_id


def test_newest_response_decides_the_wait_for_a_reset(
    ledger: sqlite3.Connection, clock: FakeClock
) -> None:
    job_id = start(ledger, ALICE)
    reset_at = NOW + 10 * MINUTE
    earlier_limit = LimitHeaders(remaining=4_000, reset_at=reset_at)
    newest_limit = LimitHeaders(remaining=POINTS_PER_CREATE - 1, reset_at=reset_at)
    add_batch(ledger, job_id, NOW - 2 * MINUTE, limit=earlier_limit)
    add_batch(ledger, job_id, NOW - MINUTE, limit=newest_limit)

    assert build_next_batch(ledger, DEFAULT_CAPS, NO_SIZE_LIMITS, clock) == Wait(until=reset_at)


def test_build_reads_the_job_status_and_time_after_it_waits_for_the_ledger(
    ledger: sqlite3.Connection, clock: FakeClock, tmp_path: Path
) -> None:
    cancelled_job = start(ledger, ALICE)
    longer_job = start(ledger, BOB, CAROL)

    with closing(open_ledger(tmp_path / "state.db", NOW)) as command:
        command.execute("BEGIN IMMEDIATE")
        command.execute("UPDATE jobs SET status = 'cancelled' WHERE id = ?", (cancelled_job,))

        def finish_command(statement: str) -> None:
            """End the command when the build is about to wait for it."""
            if statement == "BEGIN IMMEDIATE":
                command.execute("COMMIT")
                clock.time = NOW + MINUTE

        ledger.set_trace_callback(finish_command)
        batch = build(ledger, clock)

    assert batch.job_id == longer_job
    sent_at = ledger.execute("SELECT sent_at FROM batches").fetchone()
    assert sent_at == (to_microseconds(NOW + MINUTE),)


def make_batch(job_id: int, size: int) -> Batch:
    write = BlockCreate(key="synthetic", subject_did=ALICE, created_at="synthetic")
    return Batch(batch_id=1, job_id=job_id, writes=(write,) * size)


def isolate(size_limits: SizeLimits, bad_position: int) -> list[int]:
    """Send a full batch with one bad record until it is alone, and return the batch sizes."""
    job_id = 1
    sizes = []
    first = 0
    for _ in range(2 * MAXIMUM_BATCH_SIZE):
        size = min(size_limits.get(job_id), MAXIMUM_BATCH_SIZE - first)
        sizes.append(size)
        is_rejected = first <= bad_position < first + size
        outcome = BatchOutcome.REJECTED if is_rejected else BatchOutcome.APPLIED
        size_limits.record(make_batch(job_id, size), outcome)
        if is_rejected and size == 1:
            return sizes
        if not is_rejected:
            first += size
    pytest.fail("the bad record was never alone")


def test_one_bad_record_is_isolated_in_few_requests() -> None:
    request_counts = [
        len(isolate(SizeLimits(), position)) for position in range(MAXIMUM_BATCH_SIZE)
    ]

    assert max(request_counts) == 10


def test_size_limit_ends_with_the_first_batch_written_after_a_bad_record() -> None:
    size_limits = SizeLimits()
    isolate(size_limits, bad_position=0)

    # The next record may be bad too, so it is sent alone.
    assert size_limits.get(1) == 1
    size_limits.record(make_batch(1, 1), BatchOutcome.APPLIED)

    assert size_limits.get(1) == MAXIMUM_BATCH_SIZE


def test_size_limit_changes_only_for_the_job_and_only_with_proof() -> None:
    size_limits = SizeLimits()
    size_limits.record(make_batch(1, 40), BatchOutcome.REJECTED)
    assert (size_limits.get(1), size_limits.get(2)) == (20, MAXIMUM_BATCH_SIZE)

    size_limits.record(make_batch(1, 20), BatchOutcome.RATE_LIMITED)
    size_limits.record(make_batch(2, 40), BatchOutcome.APPLIED)

    assert (size_limits.get(1), size_limits.get(2)) == (20, MAXIMUM_BATCH_SIZE)
