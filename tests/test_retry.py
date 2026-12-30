"""Tests for the delays between attempts."""

from datetime import timedelta

from bluesky_blocker.retry import choose_retry_delay


def test_retry_delay_doubles_from_ten_seconds_to_ten_minutes() -> None:
    delays = [choose_retry_delay(failure_count).total_seconds() for failure_count in range(1, 9)]

    assert delays == [10, 20, 40, 80, 160, 320, 600, 600]
    # An outage has no limit on the number of failures.
    assert choose_retry_delay(100_000) == timedelta(minutes=10)
