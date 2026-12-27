"""The current time and sleep, in one place so that tests can replace them."""

import time
from datetime import UTC, datetime
from typing import Protocol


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
