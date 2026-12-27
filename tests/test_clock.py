"""Tests for the clock and for converting times."""

from datetime import UTC, datetime, timedelta, timezone

from hypothesis import given
from hypothesis import strategies as st

from bluesky_blocker.clock import SystemClock, from_microseconds, to_microseconds

times = st.datetimes(timezones=st.sampled_from([UTC, timezone(timedelta(hours=-8))]))


def test_system_clock_reports_utc() -> None:
    assert SystemClock().now().utcoffset() == timedelta(0)


@given(first=times, second=times)
def test_microseconds_are_exact_and_sort_by_time(first: datetime, second: datetime) -> None:
    assert from_microseconds(to_microseconds(first)) == first
    assert (to_microseconds(first) < to_microseconds(second)) == (first < second)
