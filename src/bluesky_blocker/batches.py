"""Build the next batch of blocks to create or delete.

Only the worker builds batches, and only one can be unsettled. Building a batch commits it to
the ledger before it is sent, so its result can be found out after a crash.
"""

import sqlite3
from dataclasses import dataclass
from datetime import datetime, timedelta

from bluesky_blocker.clock import Clock, from_microseconds, to_microseconds
from bluesky_blocker.config import POINTS_PER_CREATE, POINTS_PER_DELETE
from bluesky_blocker.ledger import BatchOutcome, JobAction, transaction
from bluesky_blocker.limits import (
    MAXIMUM_BATCH_SIZE,
    Caps,
    LimitHeaders,
    SentBatch,
    choose_batch_size,
    find_next_send_time,
)
from bluesky_blocker.repository import BlockCreate, BlockDelete
from bluesky_blocker.reverts import drop_unneeded_deletes
from bluesky_blocker.tid import next_record_key

# A job has only one kind of write.
POINTS_PER_WRITE = {JobAction.BLOCK: POINTS_PER_CREATE, JobAction.REVERT: POINTS_PER_DELETE}

# The longest window that `find_next_send_time` checks.
_HISTORY_LENGTH = timedelta(hours=24)


class UnsettledBatchError(Exception):
    """A batch still has items in flight, so another one cannot be built."""


@dataclass(frozen=True, kw_only=True)
class Batch:
    """The writes of one request, now in flight in the ledger. Send them at once.

    All of them create blocks, or all of them delete blocks. There is at least one.
    """

    batch_id: int
    job_id: int
    writes: tuple[BlockCreate | BlockDelete, ...]

    @property
    def keys(self) -> frozenset[str]:
        return frozenset(write.key for write in self.writes)

    @property
    def action(self) -> JobAction:
        """What the job of this batch does."""
        is_create = isinstance(self.writes[0], BlockCreate)
        return JobAction.BLOCK if is_create else JobAction.REVERT

    @property
    def points(self) -> int:
        """What the server charges for each request to carry out the batch."""
        return len(self.writes) * POINTS_PER_WRITE[self.action]


@dataclass(frozen=True, kw_only=True)
class Wait:
    """The next batch does not fit in the rate limit until this time.

    Build again then, or earlier if there is a new job, because a shorter job goes first.
    """

    until: datetime


@dataclass(frozen=True, kw_only=True)
class JobCompleted:
    """A job had nothing left to send and is now completed. Other jobs may have more."""

    job_id: int


@dataclass(frozen=True, kw_only=True)
class NothingToDo:
    """No job is queued or running."""


class SizeLimits:
    """The largest batch that each job may send, to find a record that the server refuses.

    A rejection does not say which record is the problem, so smaller batches must show it. The
    items are always sent in the same order. The refused record is therefore among the first
    items of the job, as many as the rejected batch had, less those written since. Half of
    them go into the next batch.

    An item rejected alone keeps the limit at 1, because the next record may be refused for
    the same reason. The first batch written after it ends the limit.

    The limits are only in memory. After a restart, a job starts with a full batch again and
    repeats the search, which costs requests but changes no result.
    """

    def __init__(self) -> None:
        self._suspect_counts: dict[int, int] = {}

    def get(self, job_id: int) -> int:
        """Return the most items that the next batch of a job may have."""
        suspect_count = self._suspect_counts.get(job_id)
        if suspect_count is None:
            return MAXIMUM_BATCH_SIZE
        return max(1, suspect_count // 2)

    def record(self, batch: Batch, outcome: BatchOutcome | None) -> None:
        """Take the result of every settled batch into account.

        The outcome is None if the batch can never be carried out, which says nothing about the
        records that are left.
        """
        size = len(batch.writes)
        if outcome == BatchOutcome.REJECTED:
            self._suspect_counts[batch.job_id] = size
        elif outcome == BatchOutcome.APPLIED:
            suspect_count = self._suspect_counts.pop(batch.job_id, 0) - size
            if suspect_count > 0:
                self._suspect_counts[batch.job_id] = suspect_count


BuildResult = Batch | Wait | JobCompleted | NothingToDo


def build_next_batch(
    connection: sqlite3.Connection, caps: Caps, size_limits: SizeLimits, clock: Clock
) -> BuildResult:
    """Take the next items of the shortest job, if the rate limit has room for them.

    Raises UnsettledBatchError, and changes nothing, if any job has items in flight.
    """
    with transaction(connection):
        # Read the time here, because the transaction can wait for a command to finish.
        now = clock.now()
        _refuse_unsettled_batch(connection)
        job = _find_shortest_job(connection)
        if job is None:
            return NothingToDo()

        job_id, action = job
        if action == JobAction.BLOCK:
            _skip_blocked_accounts(connection, job_id)
        else:
            drop_unneeded_deletes(connection, job_id)
        items_left = _count_pending_items(connection, job_id)
        if items_left == 0:
            _complete_job(connection, job_id, now)
            return JobCompleted(job_id=job_id)

        points_per_write = POINTS_PER_WRITE[action]
        size = choose_batch_size(min(items_left, size_limits.get(job_id)), points_per_write, caps)
        history = read_history(connection, now)
        send_time = find_next_send_time(history, size * points_per_write, caps, now)
        if send_time > now:
            return Wait(until=send_time)
        return _add_batch(connection, job_id, action, size, now)


def complete_finished_job(connection: sqlite3.Connection, clock: Clock) -> int | None:
    """Complete an active job that has nothing left to send, and return its ID, if there is one.

    This needs no sign-in, unlike the batch that `build_next_batch` can return.

    Raises UnsettledBatchError, and changes nothing, if any job has items in flight.
    """
    with transaction(connection):
        _refuse_unsettled_batch(connection)
        job = _find_shortest_job(connection)
        if job is None:
            return None
        job_id, _ = job
        if _count_pending_items(connection, job_id) != 0:
            return None
        _complete_job(connection, job_id, clock.now())
        return job_id


def _refuse_unsettled_batch(connection: sqlite3.Connection) -> None:
    # Look in each job, because the index on the status of items starts with the job.
    unsettled_job = connection.execute(
        """
        SELECT id FROM jobs WHERE EXISTS (
            SELECT 1 FROM items WHERE job_id = jobs.id AND status = 'in_flight'
        )
        """
    ).fetchone()
    if unsettled_job is not None:
        raise UnsettledBatchError(f"job {unsettled_job[0]} has a batch that is not settled")


def _find_shortest_job(connection: sqlite3.Connection) -> tuple[int, JobAction] | None:
    """Return the ID and the action of the active job with the fewest pending items, if any."""
    row = connection.execute(
        """
        SELECT id, action FROM jobs
        WHERE status IN ('queued', 'running')
        ORDER BY (SELECT count(*) FROM items WHERE job_id = jobs.id AND status = 'pending'), id
        LIMIT 1
        """
    ).fetchone()
    if row is None:
        return None
    job_id, action = row
    return job_id, JobAction(action)


def _skip_blocked_accounts(connection: sqlite3.Connection, job_id: int) -> None:
    """Leave out the pending accounts that another job has blocked since this one started."""
    connection.execute(
        """
        UPDATE items SET status = 'skipped', exclusion = 'already_blocked'
        WHERE job_id = ? AND status = 'pending' AND EXISTS (
            SELECT 1 FROM items AS other
            WHERE other.subject_did = items.subject_did
                AND other.operation = 'create' AND other.status = 'applied'
        )
        """,
        (job_id,),
    )


def _count_pending_items(connection: sqlite3.Connection, job_id: int) -> int:
    (count,) = connection.execute(
        "SELECT count(*) FROM items WHERE job_id = ? AND status = 'pending'", (job_id,)
    ).fetchone()
    assert isinstance(count, int)
    return count


def _complete_job(connection: sqlite3.Connection, job_id: int, now: datetime) -> None:
    connection.execute(
        "UPDATE jobs SET status = 'completed', finished_at = ? WHERE id = ?",
        (to_microseconds(now), job_id),
    )


def read_history(connection: sqlite3.Connection, now: datetime) -> list[SentBatch]:
    """Return every request of the last 24 hours that used points, in the order sent.

    Bluesky charges for a request before it tries the writes, but only after it accepts the
    token.
    """
    rows = connection.execute(
        """
        SELECT sent_at, points, limit_remaining, limit_reset_at FROM batches
        WHERE sent_at > ? AND outcome IS NOT 'token_refused' ORDER BY id
        """,
        (to_microseconds(now - _HISTORY_LENGTH),),
    )
    return [
        SentBatch(
            sent_at=from_microseconds(sent_at),
            points=points,
            limit=None
            if remaining is None
            else LimitHeaders(remaining=remaining, reset_at=from_microseconds(reset_at)),
        )
        for sent_at, points, remaining, reset_at in rows
    ]


def _add_batch(
    connection: sqlite3.Connection, job_id: int, action: JobAction, size: int, now: datetime
) -> Batch:
    """Put the first pending items of a job in flight, in the order of their IDs."""
    items = connection.execute(
        """
        SELECT id, subject_did, rkey FROM items
        WHERE job_id = ? AND status = 'pending' ORDER BY id LIMIT ?
        """,
        (job_id, size),
    ).fetchall()
    writes: tuple[BlockCreate | BlockDelete, ...]
    if action == JobAction.BLOCK:
        writes = _make_creates(connection, job_id, [did for _, did, _ in items], now)
    else:
        writes = tuple(BlockDelete(key=key) for _, _, key in items)

    batch_id = connection.execute(
        "INSERT INTO batches (job_id, sent_at, points) VALUES (?, ?, ?)",
        (job_id, to_microseconds(now), len(writes) * POINTS_PER_WRITE[action]),
    ).lastrowid
    assert batch_id is not None
    connection.executemany(
        "UPDATE items SET status = 'in_flight', rkey = ?, batch_id = ? WHERE id = ?",
        (
            (write.key, batch_id, item_id)
            for write, (item_id, _, _) in zip(writes, items, strict=True)
        ),
    )
    connection.execute("UPDATE jobs SET status = 'running' WHERE id = ?", (job_id,))
    return Batch(batch_id=batch_id, job_id=job_id, writes=writes)


def _make_creates(
    connection: sqlite3.Connection, job_id: int, dids: list[str], now: datetime
) -> tuple[BlockCreate, ...]:
    """Return a new record for each account."""
    (created_at,) = connection.execute(
        "SELECT record_created_at FROM jobs WHERE id = ?", (job_id,)
    ).fetchone()
    keys = _choose_record_keys(connection, len(dids), now)
    return tuple(
        BlockCreate(key=key, subject_did=did, created_at=created_at)
        for key, did in zip(keys, dids, strict=True)
    )


def _choose_record_keys(connection: sqlite3.Connection, count: int, now: datetime) -> list[str]:
    """Return new keys in increasing order, all later than every key in the ledger."""
    (last_key,) = connection.execute("SELECT max(rkey) FROM items").fetchone()
    keys = []
    for _ in range(count):
        last_key = next_record_key(now, last_key)
        keys.append(last_key)
    return keys
