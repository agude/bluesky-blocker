"""The current time, sleep, and the conversion of times to whole microseconds.

The time and sleep are in one place so that tests can replace them.
"""

import time
from datetime import UTC, datetime, timedelta
from typing import Protocol

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_MICROSECOND = timedelta(microseconds=1)


class Clock(Protocol):
    """A source of the current time that can also wait."""

    def now(self) -> datetime:
        """Return the current time as an aware datetime in UTC.

        The time can repeat or go back, because the system clock can be corrected.
        """
        ...

    def sleep(self, seconds: float) -> None:
        """Wait for a number of seconds, which must not be negative."""
        ...


class SystemClock:
    """The operating system's clock."""

    def now(self) -> datetime:
        return datetime.now(UTC)

    def sleep(self, seconds: float) -> None:
        time.sleep(seconds)


def to_microseconds(moment: datetime) -> int:
    """Return the whole microseconds from 1970 in UTC to an aware datetime."""
    return (moment - _EPOCH) // _MICROSECOND


def from_microseconds(microseconds: int) -> datetime:
    """Return the aware datetime in UTC that is this many microseconds after 1970."""
    return _EPOCH + microseconds * _MICROSECOND
