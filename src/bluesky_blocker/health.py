"""Tells whether the worker runs, from the time that it last checked in.

The worker sets the time of its heartbeat file before each request and during each wait. This
module only reads that file, so it never opens the ledger.
"""

from datetime import datetime, timedelta
from pathlib import Path

from bluesky_blocker.clock import from_microseconds

# The worker sets the time of this file in the data directory.
HEARTBEAT_FILE = "heartbeat"

# A worker that is waiting still checks in, so a longer silence means it is stuck or stopped.
LONGEST_SILENCE = timedelta(minutes=5)


def read_last_check_in(directory: Path) -> datetime | None:
    """Return the time of the heartbeat file in UTC, or None if the worker has never run.

    Raises OSError if the file exists but cannot be read.
    """
    try:
        modified_at_ns = (directory / HEARTBEAT_FILE).stat().st_mtime_ns
    except FileNotFoundError:
        return None
    return from_microseconds(modified_at_ns // 1000)


def describe_silence(directory: Path, now: datetime) -> str | None:
    """Say that the worker does not run, or return None if it checked in recently.

    Raises OSError if the heartbeat file exists but cannot be read.
    """
    last_check_in = read_last_check_in(directory)
    if last_check_in is None:
        return "The worker has never run."
    # A check-in in the future means that one of the clocks is wrong. A live worker corrects its
    # heartbeat within seconds, so such a check-in does not count.
    if abs(now - last_check_in) <= LONGEST_SILENCE:
        return None
    return f"The worker is not running. It last checked in at {last_check_in:%Y-%m-%d %H:%M} UTC."
