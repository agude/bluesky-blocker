"""The SQLite ledger of one Bluesky account: its jobs, their items, and every write request.

The worker and the commands use the ledger at the same time, so any committed row can change
between two transactions. If a write depends on a read, do both in one `transaction()`.

Times are stored as whole microseconds since 1970 in UTC. Convert them with
`to_microseconds` and `from_microseconds`. The exception is `jobs.record_created_at`, which
is the exact text of `createdAt` in the job's records on Bluesky.
"""

import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from enum import StrEnum
from pathlib import Path

from bluesky_blocker.candidates import SourceKind
from bluesky_blocker.clock import to_microseconds
from bluesky_blocker.exclusions import Choice, Exclusion

_SCHEMA_VERSION = 4
_BUSY_TIMEOUT_SECONDS = 30


class LedgerError(Exception):
    """The ledger has an unknown schema version or belongs to another account."""


class UnknownTaskError(Exception):
    """The ledger has no task with this ID."""


class JobAction(StrEnum):
    """What a job does. The values are stored in the ledger."""

    BLOCK = "block"
    REVERT = "revert"


class JobStatus(StrEnum):
    """How far a job has progressed. The values are stored in the ledger.

    A cancelling job waits for the result of its last batch.
    """

    PREVIEW = "preview"
    QUEUED = "queued"
    RUNNING = "running"
    CANCELLING = "cancelling"
    CANCELLED = "cancelled"
    COMPLETED = "completed"
    FAILED = "failed"


class Operation(StrEnum):
    """What an item does to a block record. The values are stored in the ledger."""

    CREATE = "create"
    DELETE = "delete"


class ItemStatus(StrEnum):
    """What happened to an item. The values are stored in the ledger.

    An applied create owns a live record, and a reverted create no longer does. An applied
    delete means that the record is gone. Items are in flight while the result of their
    batch is unknown.
    """

    PENDING = "pending"
    IN_FLIGHT = "in_flight"
    APPLIED = "applied"
    SKIPPED = "skipped"
    FAILED = "failed"
    REVERTED = "reverted"


class BatchOutcome(StrEnum):
    """What the result of one request proved. The values are stored in the ledger.

    An applied request wrote the whole batch. A request that was rate limited, refused with
    its token, or rejected wrote nothing, although an earlier request for the same batch may
    have. An uncertain request may have written the batch, or may still do so.
    """

    APPLIED = "applied"
    RATE_LIMITED = "rate_limited"
    TOKEN_REFUSED = "token_refused"
    REJECTED = "rejected"
    UNCERTAIN = "uncertain"


class TieSource(StrEnum):
    """What the worker reads to find out whom the user may know. The ledger has the values.

    The circle is the accounts that several of the user's follows follow.
    """

    LIKES = "likes"
    REPOSTS = "reposts"
    POSTS = "posts"
    FOLLOWERS = "followers"
    CIRCLE = "circle"


class TaskStatus(StrEnum):
    """How far a task has progressed. The values are stored in the ledger."""

    PENDING = "pending"
    DONE = "done"
    FAILED = "failed"


def _list_values(values: type[StrEnum]) -> str:
    """Write the values of an enum as a list for the SQL operator IN."""
    return ", ".join(f"'{value}'" for value in values)


# An operation that the worker carries out, because it needs the account's follows and blocks.
# The arguments, the result, and the error are JSON objects. The arguments of a preview hold its
# whole list, so they are removed at the end.
_TASKS_TABLE = f"""
    CREATE TABLE tasks (
        id INTEGER PRIMARY KEY,
        operation TEXT NOT NULL,
        arguments TEXT,
        status TEXT NOT NULL CHECK (status IN ({_list_values(TaskStatus)})),
        result TEXT,
        error TEXT,
        created_at INTEGER NOT NULL,
        finished_at INTEGER{{more_columns}},
        CHECK ((status = 'pending') = (arguments IS NOT NULL)),
        CHECK ((status = 'pending') = (finished_at IS NULL)),
        CHECK ((status = 'done') = (result IS NOT NULL)),
        CHECK ((status = 'failed') = (error IS NOT NULL))
    ) STRICT
"""

# What each item did to qualify, and where.
_ITEM_SOURCES_TABLE = f"""
    CREATE TABLE item_sources (
        item_id INTEGER NOT NULL REFERENCES items (id),
        post_id INTEGER NOT NULL REFERENCES posts (id),
        kind TEXT NOT NULL CHECK (kind IN ({_list_values(SourceKind)})),
        PRIMARY KEY (item_id, post_id, kind)
    ) STRICT, WITHOUT ROWID
"""

# What a post said, in the form of `saved_posts.py`. NULL stands for a post that the worker has yet
# to read. The JSON null stands for one that Bluesky does not show, and for one that does not matter:
# only the posts whose likers or reposters a job has are shown with it.
_CONTENT_COLUMN = "content TEXT"

# What the last listing showed, also if an earlier reason hides it. Only a preview needs them, so
# that a changed choice has its effect at once.
_IS_FOLLOWED_COLUMN = "is_followed INTEGER NOT NULL DEFAULT 0 CHECK (is_followed IN (0, 1))"
_IS_BLOCKED_COLUMN = "is_blocked INTEGER NOT NULL DEFAULT 0 CHECK (is_blocked IN (0, 1))"

# How many blocks the preview of a revert would delete. It has no items to count before it starts.
_BLOCKS_TO_DELETE_COLUMN = "blocks_to_delete INTEGER"

# Whether the user let the job block more accounts than the settings allow for one job.
_ALLOWS_LARGE_COLUMN = "allows_large INTEGER NOT NULL DEFAULT 0 CHECK (allows_large IN (0, 1))"

# The last sign-in, without its tokens, for the website. It cannot read the file that has them.
_SIGN_IN_HANDLE_COLUMN = "sign_in_handle TEXT"
_SIGN_IN_ENDS_AT_COLUMN = "sign_in_ends_at INTEGER"

# What a task asks for, without the list of a preview. Unlike the arguments, it stays.
_REQUEST_COLUMN = "request TEXT"
# How far the worker is with a pending task, as a JSON object. It is only for people to read.
_PROGRESS_COLUMN = "progress TEXT"

# The programs that can use the HTTP API. A token cannot be found from its hash.
_API_TOKENS_TABLE = """
    CREATE TABLE api_tokens (
        name TEXT PRIMARY KEY,
        token_hash TEXT NOT NULL UNIQUE,
        created_at INTEGER NOT NULL
    ) STRICT
"""

# The browsers that are signed in to the website. A secret cannot be found from its hash.
_BROWSER_SESSIONS_TABLE = """
    CREATE TABLE browser_sessions (
        secret_hash TEXT PRIMARY KEY,
        ends_at INTEGER NOT NULL
    ) STRICT
"""

# The sign-ins that a browser has started, to give the worker the right to block. `answer` is the
# end of the address with which the browser came back. At the end, only the result stays.
_CONNECTIONS_TABLE = """
    CREATE TABLE connections (
        id INTEGER PRIMARY KEY,
        status TEXT NOT NULL
            CHECK (status IN ('requested', 'ready', 'answered', 'done', 'failed')),
        link TEXT,
        state TEXT UNIQUE,
        answer TEXT,
        error TEXT,
        created_at INTEGER NOT NULL,
        CHECK ((status = 'ready') = (link IS NOT NULL)),
        CHECK ((status = 'answered') = (answer IS NOT NULL)),
        CHECK ((status = 'failed') = (error IS NOT NULL))
    ) STRICT
"""

# The accounts that the user may know, and why. The numbers count the user's own likes, reposts,
# replies, and quotes, and the user's follows who also follow the account.
_TIES_TABLE = """
    CREATE TABLE ties (
        did TEXT PRIMARY KEY,
        follows_user INTEGER NOT NULL DEFAULT 0 CHECK (follows_user IN (0, 1)),
        likes INTEGER NOT NULL DEFAULT 0,
        reposts INTEGER NOT NULL DEFAULT 0,
        replies INTEGER NOT NULL DEFAULT 0,
        quotes INTEGER NOT NULL DEFAULT 0,
        shared_follows INTEGER NOT NULL DEFAULT 0
    ) STRICT, WITHOUT ROWID
"""

# When each source of the ties was last read, and the key of the newest record that was there.
_TIE_SOURCES_TABLE = f"""
    CREATE TABLE tie_sources (
        name TEXT PRIMARY KEY CHECK (name IN ({_list_values(TieSource)})),
        newest_key TEXT,
        read_at INTEGER NOT NULL
    ) STRICT, WITHOUT ROWID
"""

_SCHEMA = (
    f"""
    CREATE TABLE ledger_meta (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        owner_did TEXT,
        created_at INTEGER NOT NULL,
        listed_at INTEGER,
        worker_error TEXT,
        worker_error_at INTEGER,
        {_SIGN_IN_HANDLE_COLUMN},
        {_SIGN_IN_ENDS_AT_COLUMN}
    ) STRICT
    """,
    f"""
    CREATE TABLE jobs (
        id INTEGER PRIMARY KEY,
        action TEXT NOT NULL CHECK (action IN ({_list_values(JobAction)})),
        note TEXT,
        rule TEXT,
        record_created_at TEXT UNIQUE,
        reverts_job_id INTEGER REFERENCES jobs (id),
        reverts_post_id INTEGER REFERENCES posts (id),
        include_overlapping INTEGER NOT NULL DEFAULT 0 CHECK (include_overlapping IN (0, 1)),
        status TEXT NOT NULL CHECK (status IN ({_list_values(JobStatus)})),
        error TEXT,
        created_at INTEGER NOT NULL,
        started_at INTEGER,
        finished_at INTEGER,
        {_BLOCKS_TO_DELETE_COLUMN},
        {_ALLOWS_LARGE_COLUMN},
        CHECK ((action = 'revert') = (reverts_job_id IS NOT NULL)),
        -- A job can be cancelled before or after it starts.
        CHECK (status = 'cancelled' OR (status = 'preview') = (started_at IS NULL))
    ) STRICT
    """,
    # The URL can also be that of a profile or a list, whose followers or members were collected.
    f"""
    CREATE TABLE posts (
        id INTEGER PRIMARY KEY,
        job_id INTEGER NOT NULL REFERENCES jobs (id),
        url TEXT NOT NULL,
        reason TEXT NOT NULL,
        {_CONTENT_COLUMN},
        UNIQUE (job_id, url)
    ) STRICT
    """,
    f"""
    CREATE TABLE items (
        id INTEGER PRIMARY KEY,
        job_id INTEGER NOT NULL REFERENCES jobs (id),
        operation TEXT NOT NULL CHECK (operation IN ({_list_values(Operation)})),
        source_item_id INTEGER REFERENCES items (id),
        subject_did TEXT,
        handle TEXT,
        -- Set once, when a candidates file is saved. The exclusion cannot replace it, because
        -- it holds only the first reason that applies.
        is_target_author INTEGER NOT NULL DEFAULT 0 CHECK (is_target_author IN (0, 1)),
        choice TEXT CHECK (choice IN ({_list_values(Choice)})),
        exclusion TEXT CHECK (exclusion IN ({_list_values(Exclusion)})),
        rkey TEXT,
        batch_id INTEGER REFERENCES batches (id),
        status TEXT NOT NULL CHECK (status IN ({_list_values(ItemStatus)})),
        note TEXT,
        error TEXT,
        {_IS_FOLLOWED_COLUMN},
        {_IS_BLOCKED_COLUMN},
        -- A delete names the record to remove and the create item that owned it.
        CHECK ((operation = 'delete') = (source_item_id IS NOT NULL)),
        CHECK (operation = 'create' OR rkey IS NOT NULL),
        CHECK (operation = 'create' OR status <> 'reverted'),
        CHECK (operation = 'create' OR is_target_author = 0),
        -- Only a handle that did not resolve has no DID.
        CHECK (subject_did IS NOT NULL OR (status = 'skipped' AND handle IS NOT NULL)),
        CHECK ((operation = 'create' AND status = 'skipped') = (exclusion IS NOT NULL)),
        CHECK (status NOT IN ('in_flight', 'applied') OR rkey IS NOT NULL),
        CHECK (status <> 'in_flight' OR batch_id IS NOT NULL)
    ) STRICT
    """,
    _ITEM_SOURCES_TABLE,
    # Each row is one request. A resend has its own row, which names the request before it.
    # A row without an outcome was sent, or was about to be, and its result is unknown.
    # Resends can leave several of these, so only items in flight show an unsettled batch.
    # The error is the XRPC error name of a rejection.
    f"""
    CREATE TABLE batches (
        id INTEGER PRIMARY KEY,
        job_id INTEGER NOT NULL REFERENCES jobs (id),
        resend_of INTEGER REFERENCES batches (id),
        sent_at INTEGER NOT NULL,
        points INTEGER NOT NULL CHECK (points > 0),
        outcome TEXT CHECK (outcome IN ({_list_values(BatchOutcome)})),
        error TEXT,
        limit_remaining INTEGER,
        limit_reset_at INTEGER,
        CHECK ((outcome IS 'rejected') = (error IS NOT NULL)),
        CHECK ((limit_remaining IS NULL) = (limit_reset_at IS NULL))
    ) STRICT
    """,
    # The DID comes first so that this index also finds every create item for an account.
    # SQLite uses it only for a query that has the condition operation = 'create'.
    """
    CREATE UNIQUE INDEX creates_by_account ON items (subject_did, job_id)
    WHERE operation = 'create'
    """,
    """
    CREATE UNIQUE INDEX deletes_by_job_and_record ON items (job_id, rkey)
    WHERE operation = 'delete'
    """,
    # The job comes first. If the status did, SQLite would use this index instead of
    # creates_by_account to find the applied item of one account, and read all applied items.
    "CREATE INDEX items_by_job_and_status ON items (job_id, status)",
    "CREATE INDEX items_by_record_key ON items (rkey)",
    "CREATE INDEX batches_by_time ON batches (sent_at)",
    _TASKS_TABLE.format(more_columns=f", {_REQUEST_COLUMN}, {_PROGRESS_COLUMN}"),
    _API_TOKENS_TABLE,
    _BROWSER_SESSIONS_TABLE,
    _CONNECTIONS_TABLE,
    _TIES_TABLE,
    _TIE_SOURCES_TABLE,
)

# SQLite cannot change the list of allowed kinds in a table.
_REPLACE_ITEM_SOURCES = (
    "ALTER TABLE item_sources RENAME TO old_item_sources",
    _ITEM_SOURCES_TABLE,
    "INSERT INTO item_sources SELECT * FROM old_item_sources",
    "DROP TABLE old_item_sources",
)

# The statements that bring a ledger from each older version to the next one.
_UPGRADES = {
    1: (_TASKS_TABLE.format(more_columns=""),),
    2: (
        *_REPLACE_ITEM_SOURCES,
        f"ALTER TABLE items ADD COLUMN {_IS_FOLLOWED_COLUMN}",
        f"ALTER TABLE items ADD COLUMN {_IS_BLOCKED_COLUMN}",
        "UPDATE items SET is_followed = 1 WHERE exclusion = 'following'",
        "UPDATE items SET is_blocked = 1 WHERE exclusion = 'already_blocked'",
        f"ALTER TABLE jobs ADD COLUMN {_BLOCKS_TO_DELETE_COLUMN}",
        f"ALTER TABLE jobs ADD COLUMN {_ALLOWS_LARGE_COLUMN}",
        f"ALTER TABLE ledger_meta ADD COLUMN {_SIGN_IN_HANDLE_COLUMN}",
        f"ALTER TABLE ledger_meta ADD COLUMN {_SIGN_IN_ENDS_AT_COLUMN}",
        f"ALTER TABLE tasks ADD COLUMN {_REQUEST_COLUMN}",
        f"ALTER TABLE tasks ADD COLUMN {_PROGRESS_COLUMN}",
        _API_TOKENS_TABLE,
        _BROWSER_SESSIONS_TABLE,
        _CONNECTIONS_TABLE,
    ),
    3: (
        *_REPLACE_ITEM_SOURCES,
        f"ALTER TABLE posts ADD COLUMN {_CONTENT_COLUMN}",
        """
        UPDATE posts SET content = 'null'
        WHERE id NOT IN (SELECT post_id FROM item_sources WHERE kind IN ('like', 'repost'))
        """,
        _TIES_TABLE,
        _TIE_SOURCES_TABLE,
    ),
}


def open_ledger(path: Path, now: datetime) -> sqlite3.Connection:
    """Open the ledger. Create it if the file is missing or empty, and upgrade an older version.

    The connection commits each statement by itself. Use `transaction()` to group them.

    Raises LedgerError, and leaves the file unchanged, if it has an unknown schema version.
    """
    connection = sqlite3.connect(path, timeout=_BUSY_TIMEOUT_SECONDS, isolation_level=None)
    try:
        connection.execute("PRAGMA foreign_keys = ON")
        connection.execute("PRAGMA synchronous = FULL")
        _create_or_check_schema(connection, now)
        _enable_wal(connection)
    except BaseException:
        connection.close()
        raise
    return connection


@contextmanager
def transaction(connection: sqlite3.Connection) -> Iterator[None]:
    """Commit every change made in the block, or none of them if it raises.

    The block has the ledger's only write lock from its start, so what it reads stays
    current until it ends. Do not wait or send requests in the block.

    A transaction in another one is a part of it. If the inner one raises, only its own changes
    are undone. If it ends well, the outer one decides whether its changes are committed.
    """
    if connection.in_transaction:
        with _savepoint(connection):
            yield
        return
    connection.execute("BEGIN IMMEDIATE")
    try:
        yield
        connection.execute("COMMIT")
    except BaseException:
        # SQLite has already rolled back after some errors, such as a full disk.
        if connection.in_transaction:
            connection.execute("ROLLBACK")
        raise


@contextmanager
def read_snapshot(connection: sqlite3.Connection) -> Iterator[None]:
    """Let every read in the block see the ledger at one moment, without the write lock."""
    connection.execute("BEGIN DEFERRED")
    try:
        yield
    finally:
        # As in `transaction`, SQLite may have ended it already.
        if connection.in_transaction:
            connection.execute("ROLLBACK")


@contextmanager
def _savepoint(connection: sqlite3.Connection) -> Iterator[None]:
    connection.execute("SAVEPOINT inner_transaction")
    try:
        yield
    except BaseException:
        # As in `transaction`, SQLite may have rolled back everything.
        if connection.in_transaction:
            connection.execute("ROLLBACK TO inner_transaction")
            connection.execute("RELEASE inner_transaction")
        raise
    connection.execute("RELEASE inner_transaction")


def bind_owner(connection: sqlite3.Connection, owner_did: str) -> None:
    """Record the ledger's account on first use, and check it on every later use.

    Raises LedgerError if the ledger belongs to another account.
    """
    with transaction(connection):
        connection.execute(
            "UPDATE ledger_meta SET owner_did = ? WHERE owner_did IS NULL", (owner_did,)
        )
        check_owner(connection, owner_did)


def check_owner(connection: sqlite3.Connection, did: str) -> None:
    """Raise LedgerError if the ledger belongs to another account. It can belong to nobody."""
    owner_did = read_owner(connection)
    if owner_did not in (None, did):
        raise LedgerError(f"the ledger belongs to {owner_did}, not to {did}")


def read_owner(connection: sqlite3.Connection) -> str | None:
    """Return the DID of the ledger's account, or None before its first use."""
    (owner_did,) = connection.execute("SELECT owner_did FROM ledger_meta").fetchone()
    assert owner_did is None or isinstance(owner_did, str)
    return owner_did


def _create_or_check_schema(connection: sqlite3.Connection, now: datetime) -> None:
    # The website opens the ledger for every request, and must not wait for the write lock.
    if connection.execute("PRAGMA user_version").fetchone() == (_SCHEMA_VERSION,):
        return
    # One transaction, so that only one of two processes creates the tables.
    with transaction(connection):
        (version,) = connection.execute("PRAGMA user_version").fetchone()
        (table_count,) = connection.execute("SELECT count(*) FROM sqlite_master").fetchone()
        if version == 0 and table_count == 0:
            _create_schema(connection, now)
            return
        while version in _UPGRADES:
            for statement in _UPGRADES[version]:
                connection.execute(statement)
            version += 1
            connection.execute(f"PRAGMA user_version = {version}")
        if version != _SCHEMA_VERSION:
            raise LedgerError(
                f"schema version {version} is not supported, only up to {_SCHEMA_VERSION}"
            )


def _create_schema(connection: sqlite3.Connection, now: datetime) -> None:
    # Not executescript(), which commits the open transaction first.
    for statement in _SCHEMA:
        connection.execute(statement)
    connection.execute("INSERT INTO ledger_meta (created_at) VALUES (?)", (to_microseconds(now),))
    connection.execute(f"PRAGMA user_version = {_SCHEMA_VERSION}")


def _enable_wal(connection: sqlite3.Connection) -> None:
    """Switch the file to WAL mode, which it then keeps."""
    while True:
        try:
            connection.execute("PRAGMA journal_mode = WAL")
            return
        except sqlite3.OperationalError as error:
            if error.sqlite_errorcode != sqlite3.SQLITE_BUSY:
                raise
        # The switch can fail at once, without the busy timeout, if another process is
        # writing. An exclusive lock does wait, and raises when the timeout ends.
        connection.execute("BEGIN EXCLUSIVE")
        connection.execute("COMMIT")
