"""Send a batch, decide what the result proves, and record it in the ledger.

These are separate functions, because commands can change the ledger while a request is under
way. A batch stays unsettled, with its items in flight, until its result is known.

If a request has no clear result, the records on the server show whether it carried out the
batch. The same is true after a restart, for the batch that `load_unsettled_batch` returns.

Everything that decides about a resend is in the ledger, so it survives a restart. Each
request for a batch has its own row in `batches`, which names the request before it.
"""

import sqlite3
from collections.abc import Iterable, Sequence
from collections.abc import Set as AbstractSet
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from enum import Enum, auto
from itertools import takewhile
from typing import Protocol

from bluesky_blocker.batches import Batch, Wait, read_history
from bluesky_blocker.clock import Clock, from_microseconds, to_microseconds
from bluesky_blocker.jobs import finish_cancellation
from bluesky_blocker.ledger import BatchOutcome, JobAction, transaction
from bluesky_blocker.limits import Caps, LimitHeaders, find_next_send_time
from bluesky_blocker.repository import BLOCK_COLLECTION, BlockCreate, BlockDelete, Repository
from bluesky_blocker.retry import choose_retry_delay
from bluesky_blocker.reverts import give_up_deleted_records
from bluesky_blocker.xrpc import (
    AccessToken,
    ExpiredTokenError,
    RateLimitedError,
    RejectedError,
    XrpcError,
)

_WROTE_NOTHING = frozenset(
    {BatchOutcome.RATE_LIMITED, BatchOutcome.TOKEN_REFUSED, BatchOutcome.REJECTED}
)
# This many items rejected alone in a row, with the same error, show that the job is the problem.
_MAXIMUM_REPEATED_REJECTIONS = 5
# After these, the same request may work later. A rate limit has its own time to wait for.
_FAILURES = frozenset({None, BatchOutcome.UNCERTAIN, BatchOutcome.TOKEN_REFUSED})
# No token lasts longer, so the server refuses a request that arrives later than this.
_LONGEST_DELIVERY = timedelta(hours=2)


class StaleBatchError(Exception):
    """The ledger's unsettled batch is no longer the one whose records were read."""


class Action(Enum):
    """What to do with the items of a batch after a request for it."""

    APPLY = auto()
    RETURN_TO_PENDING = auto()
    RESEND = auto()
    READ_RECORDS = auto()


@dataclass(frozen=True, kw_only=True)
class Reply:
    """The result of one request to write a batch.

    `limit` is None if the response had no limit headers. `problem` describes a failure
    without naming an account or a token, and is None if there was none. `error` is the XRPC
    error name of a rejection, and is None for every other outcome.
    """

    outcome: BatchOutcome
    limit: LimitHeaders | None
    problem: str | None = None
    error: str | None = None


@dataclass(frozen=True, kw_only=True)
class Settled:
    """No item of the batch is in flight any more. Another batch can be built.

    The outcome is that of the whole batch: applied, rate limited, or rejected. Pass it to
    `SizeLimits.record`, or a rejected batch would be built again as it was.

    It is None if the batch was given up, and its items are pending again. Either nothing may be
    sent before a new listing, or the user removed some of the records of a delete batch before
    the server could, and the server then refuses the whole batch.
    """

    outcome: BatchOutcome | None


@dataclass(frozen=True, kw_only=True)
class ResendNeeded:
    """The same records must be sent again, but not before this time, which can be now.

    Wait first, then get an access token, and then call `build_resend`.
    """

    wait_until: datetime


@dataclass(frozen=True, kw_only=True)
class Unsettled:
    """The batch is still in flight. Only the records on the server can show its result.

    Pass what `find_existing_records` returns to `settle_from_records`.
    """


@dataclass(frozen=True, kw_only=True)
class LateRequestPossible:
    """The batch may not be sent again, but an earlier request for it can still arrive.

    Read the records again at this time.
    """

    wait_until: datetime


Settlement = Settled | ResendNeeded | Unsettled | LateRequestPossible


@dataclass(frozen=True, kw_only=True)
class _Attempt:
    """An earlier or the latest request for a batch. The outcome is None if it is unknown."""

    sent_at: datetime
    outcome: BatchOutcome | None


class TokenSource(Protocol):
    """Where the token for a write comes from."""

    def discard_access_token(self) -> None:
        """Do not give out the last token again, because the server refused it."""
        ...


def send_batch(
    repository: Repository, source: TokenSource, batch: Batch, token: AccessToken
) -> Reply:
    """Send a batch once, and tell the source if the server refuses the token.

    Get the token before the batch is built. A sign-in that fails then leaves nothing in
    flight, and its rate limit cannot be mistaken for the one on writes.
    """
    try:
        limit = repository.apply_writes(batch.writes, token)
    except XrpcError as error:
        outcome = _classify_error(error)
        if outcome == BatchOutcome.TOKEN_REFUSED:
            source.discard_access_token()
        return Reply(
            outcome=outcome,
            limit=error.limit,
            problem=str(error),
            error=error.name if isinstance(error, RejectedError) else None,
        )
    return Reply(outcome=BatchOutcome.APPLIED, limit=limit)


def choose_action(outcome: BatchOutcome, earlier: Sequence[BatchOutcome | None]) -> Action:
    """Decide from the latest outcome, and from those of all earlier requests for the batch.

    An earlier request without a known result may have written the batch. A rate limit on the
    latest request does not prove otherwise, so the record keys must then stay the same.
    """
    if outcome == BatchOutcome.APPLIED:
        return Action.APPLY
    if outcome == BatchOutcome.TOKEN_REFUSED:
        return Action.RESEND
    if outcome == BatchOutcome.RATE_LIMITED:
        is_unwritten = _WROTE_NOTHING.issuperset(earlier)
        return Action.RETURN_TO_PENDING if is_unwritten else Action.RESEND
    return Action.READ_RECORDS


def settle_batch(
    connection: sqlite3.Connection, batch: Batch, reply: Reply, caps: Caps, clock: Clock
) -> Settlement:
    """Record the result of the latest request for a batch, and settle the batch if possible."""
    with transaction(connection):
        now = clock.now()
        _record_reply(connection, batch, reply)
        attempts = _read_attempts(connection, batch)
        action = choose_action(reply.outcome, [attempt.outcome for attempt in attempts[1:]])
        if action == Action.READ_RECORDS:
            return Unsettled()
        if action == Action.RESEND:
            return ResendNeeded(wait_until=_find_resend_time(connection, batch, caps, now))

        if action == Action.APPLY:
            _mark_applied(connection, batch)
        else:
            _return_to_pending(connection, batch)
        finish_cancellation(connection, batch.job_id, now)
        return Settled(outcome=reply.outcome)


def load_unsettled_batch(connection: sqlite3.Connection) -> Batch | None:
    """Return the batch that has items in flight, as it was built, or None if there is none.

    Items that have been settled already are not part of it.
    """
    rows = connection.execute(
        """
        SELECT items.batch_id, jobs.id, jobs.action,
            items.rkey, items.subject_did, jobs.record_created_at
        FROM jobs JOIN items ON items.job_id = jobs.id
        WHERE items.status = 'in_flight' ORDER BY items.id
        """
    ).fetchall()
    if not rows:
        return None
    [(batch_id, job_id, action)] = {tuple(row[:3]) for row in rows}
    writes: tuple[BlockCreate | BlockDelete, ...]
    if action == JobAction.BLOCK:
        writes = tuple(
            BlockCreate(key=key, subject_did=did, created_at=created_at)
            for *_, key, did, created_at in rows
        )
    else:
        writes = tuple(BlockDelete(key=key) for *_, key, _, _ in rows)
    return Batch(batch_id=batch_id, job_id=job_id, writes=writes)


def find_existing_records(repository: Repository, batch: Batch) -> AbstractSet[str]:
    """Return the keys of the batch's records that exist now.

    Raises XrpcError if any read fails, because the records found until then prove nothing
    about the others. Wait, and then read them all again.
    """
    existing_keys = _read_existing_keys(repository, batch.keys)
    # A late request can carry out the batch between two reads. It changes all of the records at
    # once, so when one has changed, a second look shows whether the others have too.
    if batch.action == JobAction.BLOCK and existing_keys:
        existing_keys |= _read_existing_keys(repository, batch.keys - existing_keys)
    elif batch.action == JobAction.REVERT and existing_keys != batch.keys:
        existing_keys = _read_existing_keys(repository, existing_keys)
    return existing_keys


def settle_from_records(
    connection: sqlite3.Connection,
    batch: Batch,
    existing_keys: AbstractSet[str],
    caps: Caps,
    clock: Clock,
    *,
    may_resend: bool = True,
) -> Settlement:
    """Settle a batch whose result was unknown, from the keys of its records that exist.

    The server carries out all of a batch or nothing. If a record that the batch creates exists,
    the whole batch was written, and the user has removed the others. If only some of the records
    that the batch deletes are missing, the user has removed those, and the server refuses the
    batch from now on. Its deletes then return to pending, and the next build drops those that
    have nothing left to delete.

    Otherwise nothing has happened, and the batch must be sent again, unless the server rejected
    it. Then its items return to pending for a smaller batch, or a single item fails.

    Without `may_resend`, the items return to pending as soon as no earlier request can arrive any
    more. The user may have followed one of the accounts since the last listing, and a batch that
    is sent again must not change.

    Raises StaleBatchError, and changes nothing, if the batch has changed since it was read.
    """
    with transaction(connection):
        now = clock.now()
        if load_unsettled_batch(connection) != batch:
            raise StaleBatchError(f"batch {batch.batch_id} changed while its records were read")
        missing_keys = batch.keys - existing_keys
        if batch.action == JobAction.BLOCK and existing_keys:
            _mark_reverted(connection, missing_keys)
            _mark_applied(connection, batch)
            finish_cancellation(connection, batch.job_id, now)
            return Settled(outcome=BatchOutcome.APPLIED)
        if batch.action == JobAction.REVERT and not existing_keys:
            _mark_applied(connection, batch)
            finish_cancellation(connection, batch.job_id, now)
            return Settled(outcome=BatchOutcome.APPLIED)
        if batch.action == JobAction.REVERT and missing_keys:
            _mark_reverted(connection, missing_keys)
            _return_to_pending(connection, batch)
            finish_cancellation(connection, batch.job_id, now)
            return Settled(outcome=None)

        attempts = _read_attempts(connection, batch)
        if attempts[0].outcome == BatchOutcome.REJECTED:
            if len(batch.writes) == 1:
                _fail_item(connection, batch, now)
            else:
                _return_to_pending(connection, batch)
            finish_cancellation(connection, batch.job_id, now)
            return Settled(outcome=BatchOutcome.REJECTED)
        if may_resend:
            return ResendNeeded(wait_until=_find_resend_time(connection, batch, caps, now))

        latest_arrival = _find_latest_arrival(attempts)
        if latest_arrival is not None and latest_arrival > now:
            return LateRequestPossible(wait_until=latest_arrival)
        _return_to_pending(connection, batch)
        finish_cancellation(connection, batch.job_id, now)
        return Settled(outcome=None)


def build_resend(
    connection: sqlite3.Connection, batch: Batch, caps: Caps, clock: Clock
) -> Batch | Wait:
    """Record another request for the same records, if the rate limit has room for it.

    Pass the latest version of the batch, and send the returned one at once. If the worker
    stops before it does so, the new row has no outcome, so its result counts as unknown.
    """
    with transaction(connection):
        now = clock.now()
        send_time = _find_resend_time(connection, batch, caps, now)
        if send_time > now:
            return Wait(until=send_time)

        batch_id = connection.execute(
            """
            INSERT INTO batches (job_id, resend_of, sent_at, points) VALUES (?, ?, ?, ?)
            """,
            (batch.job_id, batch.batch_id, to_microseconds(now), batch.points),
        ).lastrowid
        assert batch_id is not None
        connection.execute(
            """
            UPDATE items SET batch_id = ? WHERE job_id = ? AND status = 'in_flight'
            """,
            (batch_id, batch.job_id),
        )
    return replace(batch, batch_id=batch_id)


def _classify_error(error: XrpcError) -> BatchOutcome:
    if isinstance(error, RateLimitedError):
        return BatchOutcome.RATE_LIMITED
    if isinstance(error, ExpiredTokenError):
        return BatchOutcome.TOKEN_REFUSED
    if isinstance(error, RejectedError):
        return BatchOutcome.REJECTED
    return BatchOutcome.UNCERTAIN


def _read_existing_keys(repository: Repository, keys: Iterable[str]) -> set[str]:
    return {key for key in sorted(keys) if repository.get_record(BLOCK_COLLECTION, key)}


def _record_reply(connection: sqlite3.Connection, batch: Batch, reply: Reply) -> None:
    limit = reply.limit
    connection.execute(
        """
        UPDATE batches SET outcome = ?, error = ?, limit_remaining = ?, limit_reset_at = ?
        WHERE id = ?
        """,
        (
            reply.outcome,
            reply.error,
            None if limit is None else limit.remaining,
            None if limit is None else to_microseconds(limit.reset_at),
            batch.batch_id,
        ),
    )


def _read_attempts(connection: sqlite3.Connection, batch: Batch) -> list[_Attempt]:
    """Return every request for a batch, latest first."""
    rows = connection.execute(
        """
        WITH RECURSIVE attempts (id, resend_of, sent_at, outcome) AS (
            SELECT id, resend_of, sent_at, outcome FROM batches WHERE id = ?
            UNION ALL
            SELECT batches.id, batches.resend_of, batches.sent_at, batches.outcome
            FROM batches JOIN attempts ON batches.id = attempts.resend_of
        )
        SELECT sent_at, outcome FROM attempts ORDER BY id DESC
        """,
        (batch.batch_id,),
    )
    return [
        _Attempt(
            sent_at=from_microseconds(sent_at),
            outcome=None if outcome is None else BatchOutcome(outcome),
        )
        for sent_at, outcome in rows
    ]


def _find_resend_time(
    connection: sqlite3.Connection, batch: Batch, caps: Caps, now: datetime
) -> datetime:
    """Return the first time, from now on, when the batch may be sent again."""
    # A cap can be lowered after the batch was built, but the batch must stay the same. It
    # then waits until no other request counts.
    raised_caps = Caps(hourly=max(caps.hourly, batch.points), daily=max(caps.daily, batch.points))
    limit_time = find_next_send_time(read_history(connection, now), batch.points, raised_caps, now)
    return max(limit_time, _find_retry_time(_read_attempts(connection, batch)))


def _find_latest_arrival(attempts: Sequence[_Attempt]) -> datetime | None:
    """Return when the last request without a known result is refused, or None if all are known."""
    times = [attempt.sent_at for attempt in attempts if attempt.outcome not in _WROTE_NOTHING]
    return max(times) + _LONGEST_DELIVERY if times else None


def _find_retry_time(attempts: Sequence[_Attempt]) -> datetime:
    """Return when to try again after the latest request. It can be in the past.

    The wait grows with the number of failures in a row. It also keeps the number of sign-ins
    below the server's limits, because each refused token costs one.
    """
    latest = attempts[0]
    failures = takewhile(lambda attempt: attempt.outcome in _FAILURES, attempts)
    failure_count = len(list(failures))
    if latest.outcome == BatchOutcome.TOKEN_REFUSED:
        # A token can expire at any time, and a new one usually works.
        failure_count -= 1
    if failure_count == 0:
        return latest.sent_at
    return latest.sent_at + choose_retry_delay(failure_count)


def _mark_applied(connection: sqlite3.Connection, batch: Batch) -> None:
    """Mark the items of the batch that are still in flight, and the owners of deleted records."""
    if batch.action == JobAction.REVERT:
        give_up_deleted_records(connection, batch.job_id)
    connection.execute(
        """
        UPDATE items SET status = 'applied' WHERE job_id = ? AND status = 'in_flight'
        """,
        (batch.job_id,),
    )


def _mark_reverted(connection: sqlite3.Connection, removed_keys: Iterable[str]) -> None:
    """Mark the items whose records were written and then removed by the user.

    They are in flight if the batch wrote the records, and applied if the batch deletes them.
    """
    connection.executemany(
        """
        UPDATE items SET status = 'reverted', note = 'unblocked externally'
        WHERE rkey = ? AND operation = 'create' AND status IN ('in_flight', 'applied')
        """,
        ((key,) for key in removed_keys),
    )


def _return_to_pending(connection: sqlite3.Connection, batch: Batch) -> None:
    """Take the items out of the batch.

    A block gets a new key in the next one, but a delete keeps the key of the record that it
    removes.
    """
    connection.execute(
        """
        UPDATE items SET status = 'pending', batch_id = NULL,
            rkey = CASE operation WHEN 'delete' THEN rkey END
        WHERE job_id = ? AND status = 'in_flight'
        """,
        (batch.job_id,),
    )


def _fail_item(connection: sqlite3.Connection, batch: Batch, now: datetime) -> None:
    """Give up the only item of a rejected batch, and its job if this keeps happening.

    A cancelling job does not fail, because it is about to be cancelled.
    """
    (error,) = connection.execute(
        """
        SELECT error FROM batches WHERE id = ?
        """,
        (batch.batch_id,),
    ).fetchone()
    connection.execute(
        """
        UPDATE items SET status = 'failed', error = ? WHERE job_id = ? AND status = 'in_flight'
        """,
        (error, batch.job_id),
    )
    if _count_repeated_rejections(connection, batch.job_id) >= _MAXIMUM_REPEATED_REJECTIONS:
        connection.execute(
            """
            UPDATE jobs SET status = 'failed', error = ?, finished_at = ?
            WHERE id = ? AND status = 'running'
            """,
            (error, to_microseconds(now), batch.job_id),
        )


def _count_repeated_rejections(connection: sqlite3.Connection, job_id: int) -> int:
    """Count the latest failed items of a job with the same error, since its last written batch.

    A written batch leaves items that are applied, or reverted if the user removed the block.
    """
    rows = connection.execute(
        """
        SELECT error FROM items
        WHERE job_id = :job_id AND status = 'failed' AND batch_id > (
            SELECT coalesce(max(batch_id), 0) FROM items
            WHERE job_id = :job_id AND status IN ('applied', 'reverted')
        )
        ORDER BY batch_id DESC
        """,
        {"job_id": job_id},
    )
    errors = [error for (error,) in rows]
    return len(list(takewhile(lambda error: error == errors[0], errors)))
