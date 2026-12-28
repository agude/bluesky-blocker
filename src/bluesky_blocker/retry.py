"""How long to wait before trying again after a failure."""

from datetime import timedelta

_FIRST_DELAY = timedelta(seconds=10)
_LONGEST_DELAY = timedelta(minutes=10)


def choose_retry_delay(failure_count: int) -> timedelta:
    """Return the delay after this many failures in a row, which must be at least 1.

    The delay doubles with each failure, up to a limit. At that rate, sign-ins that keep
    failing stay below Bluesky's limits of 30 per 5 minutes and 300 per day.
    """
    delay = _FIRST_DELAY
    for _ in range(failure_count - 1):
        delay *= 2
        if delay >= _LONGEST_DELAY:
            return _LONGEST_DELAY
    return delay
