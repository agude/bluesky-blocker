"""A clock for tests."""

from datetime import datetime, timedelta


class FakeClock:
    """A clock that moves only when something sleeps or a test sets it."""

    def __init__(self, time: datetime) -> None:
        self.time = time

    def now(self) -> datetime:
        return self.time

    def sleep(self, seconds: float) -> None:
        assert seconds >= 0
        self.time += timedelta(seconds=seconds)
