"""Copies of the ledger that another program can take, while the worker keeps writing.

A snapshot is one file. The ledger uses WAL, which keeps changes in two more files, and a copy
of only the main file can miss them.
"""

import logging
import os
import sqlite3
from datetime import datetime, timedelta
from pathlib import Path

from bluesky_blocker.clock import Clock

SNAPSHOT_DIRECTORY = "backup"
SNAPSHOT_FILE = "state.db"
_TEMPORARY_FILE = "state.db.tmp"

_LOGGER = logging.getLogger(__name__)
_SNAPSHOT_INTERVAL = timedelta(hours=1)
_UNFINISHED_STATUSES = ("queued", "running", "cancelling")
_ENDED_STATUSES = ("completed", "cancelled", "failed")


def save_snapshot(connection: sqlite3.Connection, directory: Path) -> None:
    """Replace the snapshot in `directory` with a copy of the ledger of `connection`.

    Raises OSError or sqlite3.Error, and keeps the previous snapshot, if the copy fails.
    """
    backup_directory = directory / SNAPSHOT_DIRECTORY
    backup_directory.mkdir(exist_ok=True)
    temporary_path = backup_directory / _TEMPORARY_FILE
    # An interrupted snapshot can leave this file, and SQLite's journal for it.
    for leftover_path in backup_directory.glob(f"{_TEMPORARY_FILE}*"):
        leftover_path.unlink()

    target = sqlite3.connect(temporary_path, isolation_level=None)
    try:
        connection.backup(target)
        # A copy in WAL mode would need the two extra files to be read.
        target.execute("PRAGMA journal_mode = DELETE")
        # A restored ledger does not know the blocks made after the copy. The worker must list
        # them before its next batch, or it would block the same accounts again.
        target.execute("UPDATE ledger_meta SET listed_at = NULL")
    finally:
        target.close()

    with temporary_path.open("rb") as file:
        os.fsync(file.fileno())
    # The rename is the only step that changes the snapshot that exists.
    temporary_path.replace(backup_directory / SNAPSHOT_FILE)


class SnapshotSchedule:
    """Decides when the worker saves a snapshot, and saves it.

    A snapshot is due an hour after the last attempt while a job can still run, and after the
    end of any job since the last attempt. Each attempt counts, even if it fails, so that a
    full disk does not cause an attempt in every round.
    """

    def __init__(self, connection: sqlite3.Connection, directory: Path, clock: Clock) -> None:
        self._connection = connection
        self._directory = directory
        self._clock = clock
        self._last_attempt_at: datetime | None = None
        # Before the first attempt of this process, any job that has ended is news.
        self._ended_jobs_at_last_attempt: tuple[int, int | None] = (0, None)

    def save_if_due(self) -> None:
        """Save a snapshot if one is due. A failed snapshot is logged, and the jobs go on."""
        if not self._is_due():
            return
        ended_jobs = self._read_ended_jobs()
        self._last_attempt_at = self._clock.now()
        self._ended_jobs_at_last_attempt = ended_jobs
        try:
            save_snapshot(self._connection, self._directory)
        except (OSError, sqlite3.Error) as error:
            _LOGGER.warning("Could not save a snapshot of the ledger: %s", error)

    def _is_due(self) -> bool:
        if self._read_ended_jobs() != self._ended_jobs_at_last_attempt:
            return True
        if not self._has_unfinished_jobs():
            return False
        if self._last_attempt_at is None:
            return True
        return self._clock.now() - self._last_attempt_at >= _SNAPSHOT_INTERVAL

    def _read_ended_jobs(self) -> tuple[int, int | None]:
        """Return how many jobs have ended, and when the last one ended."""
        placeholders = ", ".join("?" for _ in _ENDED_STATUSES)
        row = self._connection.execute(
            f"SELECT count(*), max(finished_at) FROM jobs WHERE status IN ({placeholders})",
            _ENDED_STATUSES,
        ).fetchone()
        count, last_finished_at = row
        return count, last_finished_at

    def _has_unfinished_jobs(self) -> bool:
        placeholders = ", ".join("?" for _ in _UNFINISHED_STATUSES)
        (has_unfinished_jobs,) = self._connection.execute(
            f"SELECT EXISTS (SELECT 1 FROM jobs WHERE status IN ({placeholders}))",
            _UNFINISHED_STATUSES,
        ).fetchone()
        return bool(has_unfinished_jobs)
