"""Tests for batch sizes and rate-limit waits."""

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta

import pytest
from hypothesis import given
from hypothesis import strategies as st

from bluesky_blocker.config import DEFAULT_DAILY_CAP, DEFAULT_HOURLY_CAP, POINTS_PER_CREATE
from bluesky_blocker.limits import (
    MAXIMUM_BATCH_SIZE,
    Caps,
    LimitHeaders,
    SentBatch,
    choose_batch_size,
    find_next_send_time,
)

NOW = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
MICROSECOND = timedelta(microseconds=1)
MINUTE = timedelta(minutes=1)
HOUR = timedelta(hours=1)
DAY = timedelta(hours=24)

POINTS_PER_DELETE = 1
FULL_BATCH = MAXIMUM_BATCH_SIZE * POINTS_PER_CREATE
DEFAULT_CAPS = Caps(hourly=DEFAULT_HOURLY_CAP, daily=DEFAULT_DAILY_CAP)
# Large enough that neither cap causes a wait in tests of the limit headers.
UNREACHED_CAPS = Caps(hourly=100 * FULL_BATCH, daily=100 * FULL_BATCH)
MAXIMUM_REPLAYED_BATCHES = 80


def batches_that_fill_the_day_but_not_the_hour() -> list[SentBatch]:
    """Return a day's worth of batches, the last of them sent two hours before NOW.

    Each has headers like the ones Bluesky sends while the hourly window is the tightest.
    """
    batch_count = DEFAULT_DAILY_CAP // FULL_BATCH
    last_sent_at = NOW - 2 * HOUR
    sent_times = [last_sent_at - age * 9 * MINUTE for age in reversed(range(batch_count))]
    return [
        SentBatch(
            sent_at=sent_at,
            points=FULL_BATCH,
            limit=LimitHeaders(remaining=4_400, reset_at=sent_at + HOUR),
        )
        for sent_at in sent_times
    ]


def sum_window(history: Sequence[SentBatch], end: datetime, length: timedelta) -> int:
    """Add up the points sent in a window that includes its end but not its start."""
    return sum(batch.points for batch in history if end - length < batch.sent_at <= end)


@pytest.mark.parametrize(
    ("items_left", "points_per_item", "hourly_cap", "expected_size"),
    [
        pytest.param(1_000, POINTS_PER_CREATE, 4_500, MAXIMUM_BATCH_SIZE, id="largest-batch"),
        pytest.param(199, POINTS_PER_CREATE, 4_500, 199, id="last-items"),
        pytest.param(1_000, POINTS_PER_CREATE, 500, 166, id="creates-within-hourly-cap"),
        pytest.param(1_000, POINTS_PER_DELETE, 150, 150, id="deletes-within-hourly-cap"),
        pytest.param(1_000, POINTS_PER_CREATE, POINTS_PER_CREATE, 1, id="smallest-cap"),
    ],
)
def test_batch_size_is_the_smallest_limit(
    items_left: int, points_per_item: int, hourly_cap: int, expected_size: int
) -> None:
    caps = Caps(hourly=hourly_cap, daily=DEFAULT_DAILY_CAP)

    assert choose_batch_size(items_left, points_per_item, caps) == expected_size


def test_first_batch_is_sent_immediately() -> None:
    assert find_next_send_time([], FULL_BATCH, DEFAULT_CAPS, NOW) == NOW


def test_daily_cap_holds_when_headers_show_only_the_hourly_window() -> None:
    history = batches_that_fill_the_day_but_not_the_hour()

    send_time = find_next_send_time(history, FULL_BATCH, DEFAULT_CAPS, NOW)

    assert send_time == history[0].sent_at + DAY


def test_rejected_requests_count_toward_the_daily_cap() -> None:
    accepted = batches_that_fill_the_day_but_not_the_hour()[:-1]
    rejected = SentBatch(
        sent_at=NOW - HOUR,
        points=FULL_BATCH,
        limit=LimitHeaders(remaining=0, reset_at=NOW - MINUTE),
    )

    assert find_next_send_time(accepted, FULL_BATCH, DEFAULT_CAPS, NOW) == NOW
    assert (
        find_next_send_time([*accepted, rejected], FULL_BATCH, DEFAULT_CAPS, NOW)
        == accepted[0].sent_at + DAY
    )


def test_raised_cap_recalculates_wait_immediately() -> None:
    history = [SentBatch(sent_at=NOW - MINUTE, points=FULL_BATCH)]
    full_caps = Caps(hourly=FULL_BATCH, daily=FULL_BATCH)
    raised_caps = Caps(hourly=2 * FULL_BATCH, daily=2 * FULL_BATCH)

    assert find_next_send_time(history, FULL_BATCH, full_caps, NOW) > NOW
    assert find_next_send_time(history, FULL_BATCH, raised_caps, NOW) == NOW


@pytest.mark.parametrize(
    ("caps", "window"),
    [
        pytest.param(Caps(hourly=FULL_BATCH, daily=DEFAULT_DAILY_CAP), HOUR, id="hour"),
        pytest.param(Caps(hourly=FULL_BATCH, daily=FULL_BATCH), DAY, id="day"),
    ],
)
def test_batch_stops_counting_when_it_is_as_old_as_the_window(
    caps: Caps, window: timedelta
) -> None:
    history = [SentBatch(sent_at=NOW, points=FULL_BATCH)]
    window_end = NOW + window

    just_before = find_next_send_time(history, 1, caps, window_end - MICROSECOND)
    at_the_end = find_next_send_time(history, 1, caps, window_end)
    just_after = find_next_send_time(history, 1, caps, window_end + MICROSECOND)

    assert just_before == at_the_end == window_end
    assert just_after == window_end + MICROSECOND


def test_reset_time_is_ignored_when_enough_points_remain() -> None:
    reset_at = NOW + HOUR
    enough = SentBatch(
        sent_at=NOW, points=1, limit=LimitHeaders(remaining=FULL_BATCH, reset_at=reset_at)
    )
    too_few = SentBatch(
        sent_at=NOW, points=1, limit=LimitHeaders(remaining=FULL_BATCH - 1, reset_at=reset_at)
    )

    assert find_next_send_time([enough], FULL_BATCH, UNREACHED_CAPS, NOW) == NOW
    assert find_next_send_time([too_few], FULL_BATCH, UNREACHED_CAPS, NOW) == reset_at


def test_reset_time_that_has_passed_is_ignored() -> None:
    limited = SentBatch(
        sent_at=NOW - HOUR,
        points=1,
        limit=LimitHeaders(remaining=0, reset_at=NOW - MICROSECOND),
    )

    assert find_next_send_time([limited], FULL_BATCH, UNREACHED_CAPS, NOW) == NOW


def test_timeout_does_not_hide_an_earlier_reset_time() -> None:
    reset_at = NOW + HOUR
    limited = SentBatch(
        sent_at=NOW - 2 * MINUTE, points=1, limit=LimitHeaders(remaining=0, reset_at=reset_at)
    )
    timed_out = SentBatch(sent_at=NOW - MINUTE, points=1)

    assert find_next_send_time([limited, timed_out], 1, UNREACHED_CAPS, NOW) == reset_at


def test_newer_response_replaces_an_earlier_reset_time() -> None:
    limited = SentBatch(
        sent_at=NOW - 2 * MINUTE, points=1, limit=LimitHeaders(remaining=0, reset_at=NOW + DAY)
    )
    accepted = SentBatch(
        sent_at=NOW - MINUTE, points=1, limit=LimitHeaders(remaining=100, reset_at=NOW + HOUR)
    )

    assert find_next_send_time([limited, accepted], 1, UNREACHED_CAPS, NOW) == NOW


def test_reset_time_does_not_shorten_a_wait_for_a_cap() -> None:
    limited = SentBatch(
        sent_at=NOW,
        points=FULL_BATCH,
        limit=LimitHeaders(remaining=0, reset_at=NOW + MINUTE),
    )
    caps = Caps(hourly=FULL_BATCH, daily=DEFAULT_DAILY_CAP)

    assert find_next_send_time([limited], FULL_BATCH, caps, NOW) == NOW + HOUR


def test_batch_larger_than_the_hourly_cap_is_rejected() -> None:
    caps = Caps(hourly=FULL_BATCH - 1, daily=DEFAULT_DAILY_CAP)

    with pytest.raises(ValueError, match="never fit"):
        find_next_send_time([], FULL_BATCH, caps, NOW)


# Small caps fill within a few batches, so schedules reach both of them.
caps_strategy = st.builds(
    lambda hourly, full_hours, extra: Caps(hourly=hourly, daily=hourly * full_hours + extra),
    hourly=st.integers(POINTS_PER_CREATE, 1_000) | st.integers(POINTS_PER_CREATE, 5_000),
    full_hours=st.integers(1, 8),
    extra=st.integers(0, 1_000),
)

# Each job has a number of items, the points for one item, and a pause before each batch.
jobs_strategy = st.lists(
    st.tuples(
        st.integers(1, 3_000),
        st.sampled_from([POINTS_PER_CREATE, POINTS_PER_DELETE]),
        st.timedeltas(timedelta(0), 2 * HOUR) | st.just(timedelta(0)),
    ),
    min_size=1,
    max_size=6,
)


def replay_jobs(
    caps: Caps, jobs: list[tuple[int, int, timedelta]]
) -> list[tuple[SentBatch, datetime]]:
    """Send every batch at the first allowed time.

    Return each batch with the time at which its wait was computed.
    """
    replayed: list[tuple[SentBatch, datetime]] = []
    now = NOW
    for item_count, points_per_item, pause in jobs:
        items_left = item_count
        while items_left and len(replayed) < MAXIMUM_REPLAYED_BATCHES:
            asked_at = now + pause
            size = choose_batch_size(items_left, points_per_item, caps)
            points = size * points_per_item
            history = [batch for batch, _ in replayed]
            now = find_next_send_time(history, points, caps, asked_at)
            replayed.append((SentBatch(sent_at=now, points=points), asked_at))
            items_left -= size
    return replayed


@given(caps=caps_strategy, jobs=jobs_strategy)
def test_no_schedule_exceeds_either_cap(caps: Caps, jobs: list[tuple[int, int, timedelta]]) -> None:
    schedule = [batch for batch, _ in replay_jobs(caps, jobs)]

    # A window's sum is greatest when the window ends at a batch, so these are enough.
    assert max(sum_window(schedule, batch.sent_at, HOUR) for batch in schedule) <= caps.hourly
    assert max(sum_window(schedule, batch.sent_at, DAY) for batch in schedule) <= caps.daily


@given(caps=caps_strategy, jobs=jobs_strategy)
def test_no_wait_is_longer_than_the_caps_require(
    caps: Caps, jobs: list[tuple[int, int, timedelta]]
) -> None:
    replayed = replay_jobs(caps, jobs)
    schedule = [batch for batch, _ in replayed]

    for index, (batch, asked_at) in enumerate(replayed):
        assert batch.sent_at >= asked_at
        if batch.sent_at == asked_at:
            continue
        earlier = batch.sent_at - MICROSECOND
        hourly_points = sum_window(schedule[:index], earlier, HOUR) + batch.points
        daily_points = sum_window(schedule[:index], earlier, DAY) + batch.points
        assert hourly_points > caps.hourly or daily_points > caps.daily
