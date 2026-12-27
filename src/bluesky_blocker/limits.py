"""Batch sizes and rate-limit waits, computed from the batches already sent.

Bluesky charges points for each write and limits them per rolling hour and per rolling
24 hours. Its response headers describe only the window with the fewest points left, so
the job caps are checked against the batch history as well.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta

MAXIMUM_BATCH_SIZE = 200

_HOUR = timedelta(hours=1)
_DAY = timedelta(hours=24)


@dataclass(frozen=True, kw_only=True)
class Caps:
    """The most points that jobs may use in each rolling window."""

    hourly: int
    daily: int


@dataclass(frozen=True, kw_only=True)
class LimitHeaders:
    """The rate limit that Bluesky reported in one response."""

    remaining: int
    reset_at: datetime


@dataclass(frozen=True, kw_only=True)
class SentBatch:
    """One write request, whatever its result.

    `limit` is None if no response arrived or the response had no limit headers.
    """

    sent_at: datetime
    points: int
    limit: LimitHeaders | None = None


def choose_batch_size(items_left: int, points_per_item: int, caps: Caps) -> int:
    """Return the number of items to put in the next batch."""
    return min(MAXIMUM_BATCH_SIZE, items_left, caps.hourly // points_per_item)


def find_next_send_time(
    history: Sequence[SentBatch], points: int, caps: Caps, now: datetime
) -> datetime:
    """Return the first time, from now on, when a batch of this many points may be sent.

    The history must be in the order sent, oldest first, and include every request of the
    last 24 hours, rejected ones and resends too. A batch counts toward a window until it
    is exactly as old as the window is long. At that moment it no longer counts.

    Raises ValueError if the batch costs more than the hourly cap.
    """
    if points > caps.hourly:
        raise ValueError(
            f"a batch of {points} points can never fit in an hourly cap of {caps.hourly}"
        )
    earliest_times = [
        now,
        _find_time_with_room(history, points, caps.hourly, _HOUR),
        _find_time_with_room(history, points, caps.daily, _DAY),
        _find_reset_time(history, points),
    ]
    return max(time for time in earliest_times if time is not None)


def _find_time_with_room(
    history: Sequence[SentBatch], points: int, cap: int, window: timedelta
) -> datetime | None:
    """Return when enough batches have left the window, or None if all of them fit.

    The time can be in the past.
    """
    room = cap - points
    for batch in reversed(history):
        room -= batch.points
        if room < 0:
            return batch.sent_at + window
    return None


def _find_reset_time(history: Sequence[SentBatch], points: int) -> datetime | None:
    """Return the reported reset time if too few points remained, or None.

    Only the newest response counts, because it replaces what earlier ones reported. A
    request without a response reports nothing, so it is passed over. The time can be in
    the past.
    """
    for batch in reversed(history):
        if batch.limit is not None:
            return batch.limit.reset_at if batch.limit.remaining < points else None
    return None
