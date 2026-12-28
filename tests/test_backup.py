"""Tests for the snapshot of the ledger that another program can copy."""

import os
import sqlite3
from collections.abc import Iterator
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path

import pytest

from bluesky_blocker.backup import SNAPSHOT_DIRECTORY, SNAPSHOT_FILE, save_snapshot
from bluesky_blocker.jobs import AccountLists, NamedAccount, preview_accounts
from bluesky_blocker.ledger import bind_owner, open_ledger
from bluesky_blocker.worker import LEDGER_FILE

NOW = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
OWNER = "did:plc:owner"
NO_LISTS = AccountLists(followed_dids=frozenset(), block_records={})
TEMPORARY_FILE = "state.db.tmp"


@pytest.fixture
def connection(tmp_path: Path) -> Iterator[sqlite3.Connection]:
    with closing(open_ledger(tmp_path / LEDGER_FILE, NOW)) as ledger:
        bind_owner(ledger, OWNER)
        add_account(ledger, "did:web:account-1.example")
        yield ledger


def add_account(connection: sqlite3.Connection, did: str) -> None:
    """Save a preview job with one more account, so that the ledger changes."""
    preview_accounts(connection, [NamedAccount(did=did)], NO_LISTS, NOW)


def read_snapshot(directory: Path) -> list[str]:
    """Return the dump of the snapshot, opened read-only so that it stays one file."""
    path = directory / SNAPSHOT_DIRECTORY / SNAPSHOT_FILE
    with closing(sqlite3.connect(f"file:{path}?mode=ro", uri=True)) as copy:
        return list(copy.iterdump())


def test_snapshot_opens_as_a_ledger(connection: sqlite3.Connection, tmp_path: Path) -> None:
    save_snapshot(connection, tmp_path)

    with closing(open_ledger(tmp_path / SNAPSHOT_DIRECTORY / SNAPSHOT_FILE, NOW)) as copy:
        assert list(copy.iterdump()) == list(connection.iterdump())


def test_snapshot_does_not_know_a_recent_listing(
    connection: sqlite3.Connection, tmp_path: Path
) -> None:
    connection.execute("UPDATE ledger_meta SET listed_at = 7")

    save_snapshot(connection, tmp_path)

    with closing(open_ledger(tmp_path / SNAPSHOT_DIRECTORY / SNAPSHOT_FILE, NOW)) as copy:
        assert copy.execute("SELECT listed_at FROM ledger_meta").fetchone() == (None,)
    assert connection.execute("SELECT listed_at FROM ledger_meta").fetchone() == (7,)


def test_snapshot_is_a_single_file(connection: sqlite3.Connection, tmp_path: Path) -> None:
    save_snapshot(connection, tmp_path)

    backup_directory = tmp_path / SNAPSHOT_DIRECTORY
    assert sorted(path.name for path in backup_directory.iterdir()) == [SNAPSHOT_FILE]
    with closing(
        sqlite3.connect(f"file:{backup_directory / SNAPSHOT_FILE}?mode=ro", uri=True)
    ) as copy:
        (journal_mode,) = copy.execute("PRAGMA journal_mode").fetchone()
    assert journal_mode == "delete"


def test_interrupted_snapshot_keeps_the_previous_one(
    connection: sqlite3.Connection, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    save_snapshot(connection, tmp_path)
    previous_bytes = (tmp_path / SNAPSHOT_DIRECTORY / SNAPSHOT_FILE).read_bytes()
    add_account(connection, "did:web:account-2.example")

    def fail_to_replace(*_: object) -> None:
        raise OSError("disk is full")

    with monkeypatch.context() as failing:
        failing.setattr(os, "replace", fail_to_replace)
        with pytest.raises(OSError, match="disk is full"):
            save_snapshot(connection, tmp_path)
    assert (tmp_path / SNAPSHOT_DIRECTORY / SNAPSHOT_FILE).read_bytes() == previous_bytes

    # The copy itself fails when the ledger is already closed.
    closed = sqlite3.connect(":memory:")
    closed.close()
    with pytest.raises(sqlite3.ProgrammingError):
        save_snapshot(closed, tmp_path)
    assert (tmp_path / SNAPSHOT_DIRECTORY / SNAPSHOT_FILE).read_bytes() == previous_bytes

    save_snapshot(connection, tmp_path)
    assert read_snapshot(tmp_path) == list(connection.iterdump())


def test_leftover_of_an_interrupted_snapshot_is_replaced(
    connection: sqlite3.Connection, tmp_path: Path
) -> None:
    backup_directory = tmp_path / SNAPSHOT_DIRECTORY
    backup_directory.mkdir()
    for name in (TEMPORARY_FILE, f"{TEMPORARY_FILE}-journal", f"{TEMPORARY_FILE}-wal"):
        (backup_directory / name).write_bytes(b"not a database")

    save_snapshot(connection, tmp_path)

    assert sorted(path.name for path in backup_directory.iterdir()) == [SNAPSHOT_FILE]
    assert read_snapshot(tmp_path) == list(connection.iterdump())
