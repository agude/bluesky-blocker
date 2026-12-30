"""Tests for the SQLite ledger."""

import re
import sqlite3
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from threading import Barrier
from typing import Any

import pytest

from bluesky_blocker.clock import to_microseconds
from bluesky_blocker.ledger import (
    LedgerError,
    bind_owner,
    open_ledger,
    transaction,
)

FIXTURES = Path(__file__).parent / "fixtures"
NOW = datetime(2026, 1, 2, 3, 4, 5, 678_901, tzinfo=UTC)
SENT_AT = to_microseconds(NOW)

OWNER = "did:plc:owner"
ALICE = "did:plc:alice"
BOB = "did:plc:bob"

ALICE_KEY = "3aaaaaaaaaaaa"
OTHER_KEY = "3bbbbbbbbbbbb"
RECORD_CREATED_AT = "2026-01-02T03:04:05.678Z"

# Rows that the `filled_ledger` fixture adds.
BLOCK_JOB = 1
REVERT_JOB = 2
LATER_BLOCK_JOB = 3
POST = 1
BATCH = 1
ALICE_ITEM = 1

# A valid row for each table. Each test case below changes only what its name says.
BLOCK_JOB_ROW = {
    "action": "block",
    "status": "queued",
    "created_at": SENT_AT,
    "started_at": SENT_AT,
}
REVERT_JOB_ROW = BLOCK_JOB_ROW | {"action": "revert", "reverts_job_id": BLOCK_JOB}
POST_ROW = {
    "job_id": BLOCK_JOB,
    "url": "https://bsky.app/profile/did:plc:alice/post/3alicereply",
    "reason": "A synthetic reply.",
    # The post is the account's own, so it is not shown.
    "content": "null",
}
BATCH_ROW = {"job_id": BLOCK_JOB, "sent_at": SENT_AT, "points": 3}
CREATE_ROW = {"job_id": BLOCK_JOB, "operation": "create", "subject_did": BOB, "status": "pending"}
DELETE_ROW = {
    "job_id": REVERT_JOB,
    "operation": "delete",
    "source_item_id": ALICE_ITEM,
    "subject_did": ALICE,
    "rkey": OTHER_KEY,
    "status": "pending",
}
SOURCE_ROW = {"item_id": ALICE_ITEM, "post_id": POST, "kind": "reply"}
TASK_ROW = {"operation": "preview", "arguments": "{}", "status": "pending", "created_at": 1}
UNRESOLVED_ROW = CREATE_ROW | {
    "subject_did": None,
    "handle": "gone.example",
    "status": "skipped",
    "exclusion": "not_found",
}


def add_row(connection: sqlite3.Connection, table: str, row: dict[str, Any]) -> None:
    columns = ", ".join(row)
    values = ", ".join(f":{column}" for column in row)
    connection.execute(f"INSERT INTO {table} ({columns}) VALUES ({values})", row)


def count_rows(connection: sqlite3.Connection, table: str) -> int:
    (count,) = connection.execute(f"SELECT count(*) FROM {table}").fetchone()
    assert isinstance(count, int)
    return count


@pytest.fixture
def path(tmp_path: Path) -> Path:
    return tmp_path / "state.db"


@pytest.fixture
def ledger(path: Path) -> Iterator[sqlite3.Connection]:
    with closing(open_ledger(path, NOW)) as connection:
        yield connection


@pytest.fixture
def filled_ledger(ledger: sqlite3.Connection) -> sqlite3.Connection:
    """Return a ledger with a job that blocked Alice, its revert, and a later block job."""
    add_row(ledger, "jobs", BLOCK_JOB_ROW | {"record_created_at": RECORD_CREATED_AT})
    add_row(ledger, "jobs", REVERT_JOB_ROW)
    add_row(ledger, "jobs", BLOCK_JOB_ROW)
    add_row(ledger, "posts", POST_ROW)
    add_row(ledger, "batches", BATCH_ROW)
    add_row(
        ledger, "items", CREATE_ROW | {"subject_did": ALICE, "rkey": ALICE_KEY, "status": "applied"}
    )
    add_row(ledger, "items", DELETE_ROW | {"rkey": ALICE_KEY})
    add_row(ledger, "item_sources", SOURCE_ROW)
    return ledger


def test_ledger_refuses_different_account_did(path: Path) -> None:
    with closing(open_ledger(path, NOW)) as connection:
        bind_owner(connection, OWNER)

    with closing(open_ledger(path, NOW)) as connection:
        bind_owner(connection, OWNER)
        with pytest.raises(LedgerError, match=OWNER):
            bind_owner(connection, ALICE)
        assert connection.execute("SELECT owner_did FROM ledger_meta").fetchall() == [(OWNER,)]


@pytest.mark.parametrize(
    ("statement", "version"),
    [
        pytest.param("PRAGMA user_version = 5", 5, id="newer-ledger"),
        pytest.param("CREATE TABLE notes (text)", 0, id="another-program's-database"),
    ],
)
def test_unknown_schema_version_is_refused(path: Path, statement: str, version: int) -> None:
    with closing(sqlite3.connect(path)) as connection:
        connection.execute(statement)
    contents = path.read_bytes()

    with pytest.raises(LedgerError, match=f"version {version}"):
        open_ledger(path, NOW)

    assert path.read_bytes() == contents


def read_schema(connection: sqlite3.Connection) -> list[tuple[str, str]]:
    """Return the statement of each table and index, without the space that means nothing."""
    rows = connection.execute(
        "SELECT name, sql FROM sqlite_master WHERE sql IS NOT NULL ORDER BY name"
    )
    return [(name, re.sub(r"\s*([(),])\s*", r"\1", " ".join(sql.split()))) for name, sql in rows]


@pytest.mark.parametrize("version", [1, 2, 3])
def test_older_ledger_is_upgraded_and_keeps_its_rows(
    path: Path, filled_ledger: sqlite3.Connection, tmp_path: Path, version: int
) -> None:
    tables = ["ledger_meta", "jobs", "posts", "batches", "items", "item_sources"]
    if version >= 2:
        add_row(filled_ledger, "tasks", TASK_ROW)
        tables.append("tasks")
    old_path = tmp_path / "old.db"
    with closing(sqlite3.connect(old_path)) as connection:
        connection.executescript((FIXTURES / f"ledger-v{version}.sql").read_text(encoding="utf-8"))
        connection.execute("ATTACH ? AS filled", (str(path),))
        for table in tables:
            old_table = connection.execute(f"SELECT * FROM {table}")
            columns = ", ".join(column for column, *_ in old_table.description)
            connection.execute(
                f"INSERT INTO {table} ({columns}) SELECT {columns} FROM filled.{table}"
            )
        connection.commit()

    with closing(open_ledger(old_path, NOW)) as upgraded:
        assert read_schema(upgraded) == read_schema(filled_ledger)
        for table in tables:
            rows = upgraded.execute(f"SELECT * FROM {table}").fetchall()
            assert rows
            assert rows == filled_ledger.execute(f"SELECT * FROM {table}").fetchall()
        assert upgraded.execute("PRAGMA foreign_key_check").fetchall() == []

    with closing(open_ledger(old_path, NOW)) as reopened:
        assert read_schema(reopened) == read_schema(filled_ledger)


def test_upgrade_leaves_only_the_posts_that_matter_to_the_worker(tmp_path: Path) -> None:
    old_path = tmp_path / "old.db"
    post_rows = {"liked": "like", "reposted": "repost", "written": "reply", "followed": "follower"}
    with closing(sqlite3.connect(old_path)) as connection:
        connection.executescript((FIXTURES / "ledger-v3.sql").read_text(encoding="utf-8"))
        add_row(connection, "jobs", BLOCK_JOB_ROW)
        add_row(connection, "items", CREATE_ROW)
        for post_id, (url, kind) in enumerate(post_rows.items(), start=1):
            add_row(connection, "posts", {"job_id": BLOCK_JOB, "url": url, "reason": "synthetic"})
            add_row(connection, "item_sources", {"item_id": 1, "post_id": post_id, "kind": kind})
        connection.commit()

    with closing(open_ledger(old_path, NOW)) as upgraded:
        contents = dict(upgraded.execute("SELECT url, content FROM posts"))

    assert contents == {"liked": None, "reposted": None, "written": "null", "followed": "null"}


def test_upgraded_preview_knows_why_it_left_accounts_out(tmp_path: Path) -> None:
    """A choice that is taken back after the upgrade must not block a followed account."""
    old_path = tmp_path / "old.db"
    preview_row = BLOCK_JOB_ROW | {"status": "preview", "started_at": None}
    with closing(sqlite3.connect(old_path)) as connection:
        connection.executescript((FIXTURES / "ledger-v2.sql").read_text(encoding="utf-8"))
        add_row(connection, "jobs", preview_row)
        for did, reason in ((ALICE, "following"), (BOB, "already_blocked"), (OWNER, "self")):
            row = {"subject_did": did, "status": "skipped", "exclusion": reason}
            add_row(connection, "items", CREATE_ROW | row)
        connection.commit()

    with closing(open_ledger(old_path, NOW)) as upgraded:
        rows = upgraded.execute("SELECT is_followed, is_blocked FROM items ORDER BY id").fetchall()

    assert rows == [(1, 0), (0, 1), (0, 0)]


@pytest.mark.parametrize("outer_fails", [False, True])
def test_failed_inner_transaction_undoes_only_its_own_changes(
    ledger: sqlite3.Connection, outer_fails: bool
) -> None:
    def change() -> None:
        with transaction(ledger):
            add_row(ledger, "jobs", BLOCK_JOB_ROW)
            with transaction(ledger):
                add_row(ledger, "jobs", BLOCK_JOB_ROW)
            with pytest.raises(LookupError), transaction(ledger):
                add_row(ledger, "jobs", BLOCK_JOB_ROW)
                raise LookupError
            assert count_rows(ledger, "jobs") == 2
            if outer_fails:
                raise KeyError

    if outer_fails:
        with pytest.raises(KeyError):
            change()
    else:
        change()

    assert not ledger.in_transaction
    assert count_rows(ledger, "jobs") == (0 if outer_fails else 2)


def test_failed_transaction_changes_nothing(ledger: sqlite3.Connection) -> None:
    add_row(ledger, "jobs", BLOCK_JOB_ROW | {"note": "before"})

    with pytest.raises(sqlite3.IntegrityError), transaction(ledger):
        ledger.execute("UPDATE jobs SET note = 'changed'")
        add_row(ledger, "jobs", BLOCK_JOB_ROW)
        add_row(ledger, "jobs", BLOCK_JOB_ROW | {"status": "unknown"})

    assert ledger.execute("SELECT note FROM jobs").fetchall() == [("before",)]
    with transaction(ledger):
        add_row(ledger, "jobs", BLOCK_JOB_ROW)
    assert count_rows(ledger, "jobs") == 2


def test_transaction_reports_the_error_that_ended_it(ledger: sqlite3.Connection) -> None:
    # SQLite ends the transaction itself after some errors, such as a full disk.
    with pytest.raises(sqlite3.IntegrityError), transaction(ledger):
        ledger.execute("INSERT OR ROLLBACK INTO jobs DEFAULT VALUES")


def test_transaction_keeps_other_writers_out_from_its_start(
    ledger: sqlite3.Connection, path: Path
) -> None:
    with closing(open_ledger(path, NOW)) as other:
        other.execute("PRAGMA busy_timeout = 0")

        with (
            transaction(ledger),
            pytest.raises(sqlite3.OperationalError, match="locked"),
            transaction(other),
        ):
            pass


def test_reopened_ledger_keeps_its_contents(path: Path) -> None:
    with closing(open_ledger(path, NOW)) as connection:
        add_row(connection, "jobs", BLOCK_JOB_ROW)

    with closing(open_ledger(path, NOW + timedelta(days=1))) as connection:
        assert count_rows(connection, "jobs") == 1
        assert connection.execute("SELECT created_at FROM ledger_meta").fetchall() == [(SENT_AT,)]


def test_ledger_opened_at_the_same_time_is_created_once(tmp_path: Path) -> None:
    opener_count = 4
    barrier = Barrier(opener_count)

    def open_together(path: Path) -> int:
        barrier.wait()
        with closing(open_ledger(path, NOW)) as connection:
            return count_rows(connection, "ledger_meta")

    with ThreadPoolExecutor(opener_count) as executor:
        for attempt in range(20):
            paths = [tmp_path / f"{attempt}.db"] * opener_count
            assert list(executor.map(open_together, paths)) == [1] * opener_count


def test_ledger_opens_while_another_process_writes(
    path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    class InterruptedConnection(sqlite3.Connection):
        """A connection that meets another writer when it first sets the journal mode."""

        is_interrupted = False

        def execute(self, sql: str, parameters: Any = (), /) -> sqlite3.Cursor:
            if "journal_mode" not in sql or self.is_interrupted:
                return super().execute(sql, parameters)
            self.is_interrupted = True
            with closing(connect(path, isolation_level=None)) as writer, transaction(writer):
                return super().execute(sql, parameters)

    connect = sqlite3.connect
    monkeypatch.setattr(sqlite3, "connect", partial(connect, factory=InterruptedConnection))

    with closing(open_ledger(path, NOW)) as connection:
        assert isinstance(connection, InterruptedConnection)
        assert connection.is_interrupted
        assert connection.execute("PRAGMA journal_mode").fetchone() == ("wal",)


@pytest.mark.parametrize(
    ("setting", "expected"),
    [
        pytest.param("journal_mode", "wal", id="readers-do-not-block-the-writer"),
        pytest.param("synchronous", 2, id="commits-survive-a-power-loss"),
        pytest.param("busy_timeout", 30_000, id="writers-wait-for-each-other"),
    ],
)
def test_connection_is_durable_and_shared(
    ledger: sqlite3.Connection, setting: str, expected: object
) -> None:
    assert ledger.execute(f"PRAGMA {setting}").fetchone() == (expected,)


@pytest.mark.parametrize(
    ("table", "row"),
    [
        pytest.param("ledger_meta", {"created_at": SENT_AT}, id="second-owner"),
        pytest.param("jobs", BLOCK_JOB_ROW | {"action": "mute"}, id="unknown-action"),
        pytest.param("jobs", BLOCK_JOB_ROW | {"status": "waiting"}, id="unknown-job-status"),
        pytest.param("jobs", BLOCK_JOB_ROW | {"include_overlapping": 2}, id="unclear-flag"),
        pytest.param("jobs", BLOCK_JOB_ROW | {"started_at": None}, id="queued-but-not-started"),
        pytest.param("jobs", BLOCK_JOB_ROW | {"status": "preview"}, id="started-preview"),
        pytest.param("jobs", REVERT_JOB_ROW | {"reverts_job_id": None}, id="revert-of-nothing"),
        pytest.param(
            "jobs", BLOCK_JOB_ROW | {"reverts_job_id": BLOCK_JOB}, id="block-job-with-a-target"
        ),
        pytest.param(
            "jobs",
            BLOCK_JOB_ROW | {"record_created_at": RECORD_CREATED_AT},
            id="shared-record-time",
        ),
        pytest.param("jobs", BLOCK_JOB_ROW | {"created_at": str(NOW)}, id="time-as-text"),
        pytest.param("posts", POST_ROW, id="repeated-post"),
        pytest.param("items", CREATE_ROW | {"job_id": 99}, id="item-of-an-unknown-job"),
        pytest.param(
            "items", CREATE_ROW | {"operation": "update", "rkey": OTHER_KEY}, id="unknown-operation"
        ),
        pytest.param("items", CREATE_ROW | {"status": "sent"}, id="unknown-item-status"),
        pytest.param("items", CREATE_ROW | {"is_target_author": 2}, id="unclear-target-author"),
        pytest.param("items", CREATE_ROW | {"is_target_author": None}, id="unknown-target-author"),
        pytest.param("items", DELETE_ROW | {"is_target_author": 1}, id="delete-of-a-target-author"),
        pytest.param("items", CREATE_ROW | {"choice": "maybe"}, id="unknown-choice"),
        pytest.param("items", UNRESOLVED_ROW | {"exclusion": "muted"}, id="unknown-exclusion"),
        pytest.param("items", CREATE_ROW | {"subject_did": ALICE}, id="repeated-account"),
        pytest.param(
            "items", CREATE_ROW | {"source_item_id": ALICE_ITEM}, id="create-with-a-source-item"
        ),
        pytest.param(
            "items", CREATE_ROW | {"exclusion": "following"}, id="excluded-but-not-skipped"
        ),
        pytest.param("items", CREATE_ROW | {"status": "skipped"}, id="skipped-without-a-reason"),
        pytest.param("items", CREATE_ROW | {"status": "applied"}, id="applied-without-a-key"),
        pytest.param(
            "items",
            CREATE_ROW | {"status": "in_flight", "batch_id": BATCH},
            id="in-flight-without-a-key",
        ),
        pytest.param(
            "items",
            CREATE_ROW | {"status": "in_flight", "rkey": OTHER_KEY},
            id="in-flight-without-a-batch",
        ),
        pytest.param(
            "items",
            CREATE_ROW | {"subject_did": None, "handle": "gone.example"},
            id="pending-without-a-did",
        ),
        pytest.param("items", UNRESOLVED_ROW | {"handle": None}, id="account-without-a-name"),
        pytest.param("items", DELETE_ROW | {"rkey": ALICE_KEY}, id="record-deleted-twice"),
        pytest.param("items", DELETE_ROW | {"rkey": None}, id="delete-without-a-key"),
        pytest.param("items", DELETE_ROW | {"source_item_id": None}, id="delete-without-a-source"),
        pytest.param("items", DELETE_ROW | {"status": "reverted"}, id="reverted-delete"),
        pytest.param(
            "items", DELETE_ROW | {"status": "skipped", "exclusion": "self"}, id="excluded-delete"
        ),
        pytest.param("item_sources", SOURCE_ROW, id="repeated-source"),
        pytest.param("item_sources", SOURCE_ROW | {"kind": "mention"}, id="unknown-source-kind"),
        pytest.param("batches", BATCH_ROW | {"points": 0}, id="free-batch"),
        pytest.param("batches", BATCH_ROW | {"outcome": "lost"}, id="unknown-outcome"),
        pytest.param(
            "batches", BATCH_ROW | {"outcome": "rejected"}, id="rejection-without-an-error"
        ),
        pytest.param("batches", BATCH_ROW | {"error": "Invalid"}, id="error-without-a-rejection"),
        pytest.param("batches", BATCH_ROW | {"limit_remaining": 0}, id="limit-without-a-reset"),
    ],
)
def test_impossible_row_is_refused(
    filled_ledger: sqlite3.Connection, table: str, row: dict[str, Any]
) -> None:
    with pytest.raises(sqlite3.IntegrityError):
        add_row(filled_ledger, table, row)


@pytest.mark.parametrize(
    ("table", "row"),
    [
        pytest.param("jobs", BLOCK_JOB_ROW, id="started-job"),
        pytest.param("jobs", REVERT_JOB_ROW, id="revert"),
        pytest.param(
            "jobs",
            BLOCK_JOB_ROW | {"status": "cancelled", "started_at": None},
            id="preview-cancelled-before-it-started",
        ),
        pytest.param("jobs", BLOCK_JOB_ROW | {"status": "cancelled"}, id="cancelled-after-start"),
        pytest.param("posts", POST_ROW | {"job_id": LATER_BLOCK_JOB}, id="post-in-another-job"),
        pytest.param("items", CREATE_ROW, id="account-to-block"),
        pytest.param(
            "items",
            CREATE_ROW | {"job_id": LATER_BLOCK_JOB, "subject_did": ALICE},
            id="account-in-another-job",
        ),
        pytest.param(
            "items",
            CREATE_ROW | {"is_target_author": 1, "status": "skipped", "exclusion": "following"},
            id="followed-target-author",
        ),
        pytest.param("items", UNRESOLVED_ROW, id="unresolved-handle"),
        pytest.param(
            "items",
            UNRESOLVED_ROW | {"choice": "deselected", "exclusion": "deselected"},
            id="deselected-unresolved-handle",
        ),
        pytest.param(
            "items",
            CREATE_ROW | {"status": "applied", "rkey": OTHER_KEY},
            id="record-received-from-another-job",
        ),
        pytest.param(
            "items", CREATE_ROW | {"status": "reverted"}, id="record-given-to-another-job"
        ),
        pytest.param(
            "items",
            CREATE_ROW | {"status": "reverted", "rkey": OTHER_KEY},
            id="account-unblocked-by-hand",
        ),
        pytest.param("items", CREATE_ROW | {"status": "failed"}, id="failed-create"),
        pytest.param("items", DELETE_ROW, id="second-record-of-one-account"),
        pytest.param("items", DELETE_ROW | {"status": "applied"}, id="record-already-absent"),
        pytest.param("items", DELETE_ROW | {"status": "skipped"}, id="delete-no-longer-needed"),
        pytest.param("item_sources", SOURCE_ROW | {"kind": "quote"}, id="second-kind-of-source"),
        pytest.param("item_sources", SOURCE_ROW | {"kind": "author"}, id="author"),
        pytest.param("item_sources", SOURCE_ROW | {"kind": "follower"}, id="follower"),
        pytest.param("item_sources", SOURCE_ROW | {"kind": "member"}, id="member"),
        pytest.param("batches", BATCH_ROW | {"resend_of": BATCH}, id="resend-of-an-unknown-result"),
        pytest.param(
            "batches", BATCH_ROW | {"outcome": "rejected", "error": "Invalid"}, id="rejected-batch"
        ),
        pytest.param(
            "batches",
            BATCH_ROW
            | {"outcome": "rate_limited", "limit_remaining": 0, "limit_reset_at": SENT_AT},
            id="rate-limited-batch",
        ),
    ],
)
def test_row_that_a_job_needs_is_accepted(
    filled_ledger: sqlite3.Connection, table: str, row: dict[str, Any]
) -> None:
    row_count = count_rows(filled_ledger, table)

    add_row(filled_ledger, table, row)

    assert count_rows(filled_ledger, table) == row_count + 1
