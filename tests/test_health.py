"""Tests for telling whether the worker runs, from its heartbeat file."""

import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

from bluesky_blocker.clock import to_microseconds
from bluesky_blocker.health import LONGEST_SILENCE, describe_silence
from bluesky_blocker.worker import HEARTBEAT_FILE

NOW = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
MICROSECOND = timedelta(microseconds=1)


def write_heartbeat(directory: Path, checked_in_at: datetime) -> None:
    """Set the heartbeat file to a time, as the worker does."""
    path = directory / HEARTBEAT_FILE
    path.touch()
    nanoseconds = to_microseconds(checked_in_at) * 1000
    os.utime(path, ns=(nanoseconds, nanoseconds))


def test_healthcheck_fails_without_a_heartbeat(tmp_path: Path) -> None:
    assert describe_silence(tmp_path, NOW) == "The worker has never run."


def test_worker_is_alive_until_five_minutes_of_silence(tmp_path: Path) -> None:
    write_heartbeat(tmp_path, NOW)

    assert describe_silence(tmp_path, NOW + LONGEST_SILENCE) is None

    assert describe_silence(tmp_path, NOW + LONGEST_SILENCE + MICROSECOND) is not None


def test_heartbeat_far_in_the_future_is_not_a_live_worker(tmp_path: Path) -> None:
    write_heartbeat(tmp_path, NOW + timedelta(hours=1))

    assert describe_silence(tmp_path, NOW) is not None


def test_silence_names_the_last_check_in(tmp_path: Path) -> None:
    write_heartbeat(tmp_path, NOW)

    assert describe_silence(tmp_path, NOW + timedelta(minutes=10)) == (
        "The worker is not running. It last checked in at 2026-01-02 03:04 UTC."
    )
