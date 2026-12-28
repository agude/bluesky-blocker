"""Send a batch, decide what the result proves, and record it in the ledger.

These are separate functions, because commands can change the ledger while a request is under
way. A batch stays unsettled, with its items in flight, until its result is known.

Everything that decides about a resend is in the ledger, so it survives a restart. Each
request for a batch has its own row in `batches`, which names the request before it.
"""

import sqlite3
from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import datetime
from enum import Enum, auto
from itertools import takewhile

from bluesky_blocker.batches import Batch, Wait, read_history
from bluesky_blocker.clock import Clock, from_microseconds, to_microseconds
from bluesky_blocker.config import POINTS_PER_CREATE
from bluesky_blocker.jobs import finish_cancellation
from bluesky_blocker.ledger import BatchOutcome, transaction
from bluesky_blocker.limits import Caps, LimitHeaders, find_next_send_time
from bluesky_blocker.repository import Repository
from bluesky_blocker.retry import choose_retry_delay
from bluesky_blocker.session import Session
from bluesky_blocker.xrpc import ExpiredTokenError, RateLimitedError, RejectedError, XrpcError

_WROTE_NOTHING = frozenset(
    {BatchOutcome.RATE_LIMITED, BatchOutcome.TOKEN_REFUSED, BatchOutcome.REJECTED}
)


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
    without naming an account or a token, and is None if there was none.
    """

    outcome: BatchOutcome
    limit: LimitHeaders | None
    problem: str | None = None


@dataclass(frozen=True, kw_only=True)
class Settled:
    """No item of the batch is in flight any more. Another batch can be built."""


@dataclass(frozen=True, kw_only=True)
class ResendNeeded:
    """The same records must be sent again, but not before this time, which can be now.

    Wait first, then get an access token, and then call `build_resend`.
    """

    wait_until: datetime


@dataclass(frozen=True, kw_only=True)
class Unsettled:
    """The batch is still in flight. Only the records on the server can show its result."""


Settlement = Settled | ResendNeeded | Unsettled


@dataclass(frozen=True, kw_only=True)
class _Attempt:
    """An earlier or the latest request for a batch. The outcome is None if it is unknown."""

    sent_at: datetime
    outcome: BatchOutcome | None


def send_batch(repository: Repository, session: Session, batch: Batch, token: str) -> Reply:
    """Send a batch once, and tell the session if the server refuses the token.

    Get the token before the batch is built. A sign-in that fails then leaves nothing in
    flight, and its rate limit cannot be mistaken for the one on writes.
    """
    try:
        limit = repository.apply_writes(batch.writes, token)
    except XrpcError as error:
        outcome = _classify_error(error)
        if outcome == BatchOutcome.TOKEN_REFUSED:
            session.discard_access_token()
        return Reply(outcome=outcome, limit=error.limit, problem=str(error))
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
        return Settled()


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
            (batch.job_id, batch.batch_id, to_microseconds(now), _count_points(batch)),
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


def _record_reply(connection: sqlite3.Connection, batch: Batch, reply: Reply) -> None:
    limit = reply.limit
    connection.execute(
        """
        UPDATE batches SET outcome = ?, limit_remaining = ?, limit_reset_at = ? WHERE id = ?
        """,
        (
            reply.outcome,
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
    points = _count_points(batch)
    # A cap can be lowered after the batch was built, but the batch must stay the same. It
    # then waits until no other request counts.
    raised_caps = Caps(hourly=max(caps.hourly, points), daily=max(caps.daily, points))
    limit_time = find_next_send_time(read_history(connection, now), points, raised_caps, now)
    return max(limit_time, _find_renewal_time(_read_attempts(connection, batch)))


def _find_renewal_time(attempts: Sequence[_Attempt]) -> datetime:
    """Return when the session may be renewed after the latest request. It can be in the past.

    A token can expire at any time, so the first refusal causes no wait. If the server
    refuses new tokens too, the waits keep the number of sign-ins below its limits.
    """
    refusals = takewhile(lambda attempt: attempt.outcome == BatchOutcome.TOKEN_REFUSED, attempts)
    failed_renewal_count = len(list(refusals)) - 1
    latest = attempts[0]
    if failed_renewal_count < 1:
        return latest.sent_at
    return latest.sent_at + choose_retry_delay(failed_renewal_count)


def _count_points(batch: Batch) -> int:
    return len(batch.writes) * POINTS_PER_CREATE


def _mark_applied(connection: sqlite3.Connection, batch: Batch) -> None:
    connection.execute(
        """
        UPDATE items SET status = 'applied' WHERE job_id = ? AND status = 'in_flight'
        """,
        (batch.job_id,),
    )


def _return_to_pending(connection: sqlite3.Connection, batch: Batch) -> None:
    """Take the items out of the batch. They get new record keys in the next one."""
    connection.execute(
        """
        UPDATE items SET status = 'pending', rkey = NULL, batch_id = NULL
        WHERE job_id = ? AND status = 'in_flight'
        """,
        (batch.job_id,),
    )
