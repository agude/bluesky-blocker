"""Block jobs: save a preview, classify its accounts, and record the user's choices.

This module makes no requests. Its callers pass in the account's follows and blocks.
"""

import sqlite3
from collections import Counter
from collections.abc import Iterable, Mapping
from collections.abc import Set as AbstractSet
from dataclasses import dataclass
from datetime import datetime

from bluesky_blocker.candidates import Account, Candidates
from bluesky_blocker.clock import to_microseconds
from bluesky_blocker.exclusions import Choice, Exclusion, KnownAccounts, find_exclusion
from bluesky_blocker.ledger import ItemStatus, JobAction, JobStatus, Operation, transaction

_NOBODY: frozenset[str] = frozenset()


class JobError(Exception):
    """A request does not fit the jobs in the ledger."""


class UnknownJobError(JobError):
    """The ledger has no job with this ID."""


class UnknownAccountError(JobError):
    """The job has no account with this DID."""


class NotAPreviewError(JobError):
    """The job has started or was cancelled, so its accounts can no longer be chosen."""


@dataclass(frozen=True, kw_only=True)
class AccountLists:
    """What one complete listing of the ledger's account returned.

    `block_records` maps the key of each block record to the DID that it blocks. Pass every
    record of the listing. `classify_items` decides which of them still count.
    """

    followed_dids: AbstractSet[str]
    block_records: Mapping[str, str]


@dataclass(frozen=True, kw_only=True)
class NamedAccount:
    """An account from a plain list, which has a DID, a handle, or both.

    The DID is None if the handle did not resolve.
    """

    did: str | None = None
    handle: str | None = None


@dataclass(frozen=True, kw_only=True)
class JobItem:
    """One account in a job, and what the job did or will do with it."""

    did: str | None
    handle: str | None
    status: ItemStatus
    exclusion: Exclusion | None
    choice: Choice | None


@dataclass(frozen=True, kw_only=True)
class JobSummary:
    """The numbers to check before a job starts.

    `excluded` has a count for every reason. `followed` has every followed account in the
    job, including those that the user selected anyway.
    """

    job_id: int
    accounts_to_block: int
    excluded: Mapping[Exclusion, int]
    followed: tuple[JobItem, ...]


def preview_candidates(
    connection: sqlite3.Connection, candidates: Candidates, lists: AccountLists, now: datetime
) -> JobSummary:
    """Save a candidates file as a preview job, with the reasons for each account."""
    with transaction(connection):
        job_id = _add_job(connection, candidates.rule, now)
        _add_items(connection, job_id, candidates.accounts, candidates.target_author_dids)
        _add_sources(connection, job_id, candidates)
        classify_items(connection, job_id, lists)
        return summarize_job(connection, job_id, lists.followed_dids)


def preview_accounts(
    connection: sqlite3.Connection,
    accounts: Iterable[NamedAccount],
    lists: AccountLists,
    now: datetime,
) -> JobSummary:
    """Save a plain list as a preview job. No two accounts may have the same DID."""
    with transaction(connection):
        job_id = _add_job(connection, None, now)
        _add_items(connection, job_id, accounts, target_author_dids=_NOBODY)
        classify_items(connection, job_id, lists)
        return summarize_job(connection, job_id, lists.followed_dids)


def classify_items(connection: sqlite3.Connection, job_id: int, lists: AccountLists) -> None:
    """Decide again which accounts of a block job to leave out, and why.

    Call this in a transaction. It moves items between pending and skipped in both
    directions, and changes no other items. Choices stay as they are.
    """
    items = connection.execute(
        """
        SELECT id, subject_did, is_target_author, choice, exclusion FROM items
        WHERE job_id = ? AND operation = 'create' AND status IN ('pending', 'skipped')
        """,
        (job_id,),
    ).fetchall()
    known = KnownAccounts(
        owner_did=_read_owner(connection),
        followed_dids=lists.followed_dids,
        target_author_dids={did for _, did, is_target_author, _, _ in items if is_target_author},
        blocked_dids=_find_blocked_dids(connection, lists.block_records),
    )

    changes = []
    for item_id, did, _, choice, old_exclusion in items:
        exclusion = find_exclusion(did, choice, known)
        if exclusion != old_exclusion:
            changes.append((_choose_status(exclusion), exclusion, item_id))
    connection.executemany("UPDATE items SET status = ?, exclusion = ? WHERE id = ?", changes)


def summarize_job(
    connection: sqlite3.Connection, job_id: int, followed_dids: AbstractSet[str]
) -> JobSummary:
    """Count a job's accounts by outcome, and find those that the user follows.

    Raises UnknownJobError if there is no such job.
    """
    items = list_items(connection, job_id)
    exclusion_counts = Counter(item.exclusion for item in items)
    return JobSummary(
        job_id=job_id,
        accounts_to_block=sum(item.status == ItemStatus.PENDING for item in items),
        excluded={reason: exclusion_counts[reason] for reason in Exclusion},
        followed=tuple(item for item in items if item.did in followed_dids),
    )


def list_items(
    connection: sqlite3.Connection, job_id: int, exclusion: Exclusion | None = None
) -> list[JobItem]:
    """Return a job's items in the order saved, or only those excluded for one reason.

    Raises UnknownJobError if there is no such job.
    """
    _read_job_status(connection, job_id)
    rows = connection.execute(
        """
        SELECT subject_did, handle, status, exclusion, choice FROM items
        WHERE job_id = :job_id AND (:exclusion IS NULL OR exclusion = :exclusion)
        ORDER BY id
        """,
        {"job_id": job_id, "exclusion": exclusion},
    )
    return [
        JobItem(
            did=did,
            handle=handle,
            status=ItemStatus(status),
            exclusion=None if reason is None else Exclusion(reason),
            choice=None if choice is None else Choice(choice),
        )
        for did, handle, status, reason, choice in rows
    ]


def set_choice(connection: sqlite3.Connection, job_id: int, did: str, choice: Choice) -> None:
    """Select or deselect one account of a preview.

    An item stores only the first reason to leave it out. If the choice removes that reason,
    an existing block that it hid is not found until `classify_items` runs again.

    Raises UnknownJobError, NotAPreviewError, or UnknownAccountError.
    """
    with transaction(connection):
        status = _read_job_status(connection, job_id)
        if status != JobStatus.PREVIEW:
            raise NotAPreviewError(f"job {job_id} is {status}, not a preview")
        item = connection.execute(
            """
            SELECT id, exclusion FROM items
            WHERE job_id = ? AND operation = 'create' AND subject_did = ?
            """,
            (job_id, did),
        ).fetchone()
        if item is None:
            raise UnknownAccountError(f"job {job_id} has no account {did}")

        item_id, old_exclusion = item
        # Either choice comes before follows and target authors, so they do not matter here.
        known = KnownAccounts(
            owner_did=_read_owner(connection),
            followed_dids=_NOBODY,
            target_author_dids=_NOBODY,
            blocked_dids={did} if old_exclusion == Exclusion.ALREADY_BLOCKED else _NOBODY,
        )
        exclusion = find_exclusion(did, choice, known)
        connection.execute(
            "UPDATE items SET choice = ?, status = ?, exclusion = ? WHERE id = ?",
            (choice, _choose_status(exclusion), exclusion, item_id),
        )


def _add_job(connection: sqlite3.Connection, rule: str | None, now: datetime) -> int:
    cursor = connection.execute(
        "INSERT INTO jobs (action, rule, status, created_at) VALUES (?, ?, ?, ?)",
        (JobAction.BLOCK, rule, JobStatus.PREVIEW, to_microseconds(now)),
    )
    assert cursor.lastrowid is not None
    return cursor.lastrowid


def _add_items(
    connection: sqlite3.Connection,
    job_id: int,
    accounts: Iterable[Account | NamedAccount],
    target_author_dids: AbstractSet[str],
) -> None:
    """Add an unclassified item for each account."""
    rows = []
    for account in accounts:
        # The ledger does not accept a pending item without a DID.
        exclusion = Exclusion.NOT_FOUND if account.did is None else None
        rows.append(
            (
                job_id,
                Operation.CREATE,
                account.did,
                account.handle,
                account.did in target_author_dids,
                _choose_status(exclusion),
                exclusion,
            )
        )
    connection.executemany(
        """
        INSERT INTO items
            (job_id, operation, subject_did, handle, is_target_author, status, exclusion)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        rows,
    )


def _add_sources(connection: sqlite3.Connection, job_id: int, candidates: Candidates) -> None:
    connection.executemany(
        "INSERT INTO posts (job_id, url, reason) VALUES (?, ?, ?)",
        ((job_id, post.url, post.reason) for post in candidates.posts),
    )
    post_ids = dict(connection.execute("SELECT url, id FROM posts WHERE job_id = ?", (job_id,)))
    item_ids = dict(
        connection.execute("SELECT subject_did, id FROM items WHERE job_id = ?", (job_id,))
    )
    connection.executemany(
        "INSERT INTO item_sources (item_id, post_id, kind) VALUES (?, ?, ?)",
        (
            (item_ids[account.did], post_ids[source.post_url], source.kind)
            for account in candidates.accounts
            for source in account.sources
        ),
    )


def _choose_status(exclusion: Exclusion | None) -> ItemStatus:
    return ItemStatus.PENDING if exclusion is None else ItemStatus.SKIPPED


def _find_blocked_dids(
    connection: sqlite3.Connection, block_records: Mapping[str, str]
) -> AbstractSet[str]:
    """Combine a listing with the ledger, because the listing can be out of date.

    It can still have a record that a job has deleted since, and it lacks the records that
    jobs have written since.
    """
    reverted_keys = {
        key for (key,) in connection.execute("SELECT rkey FROM items WHERE status = 'reverted'")
    }
    listed_dids = {did for key, did in block_records.items() if key not in reverted_keys}
    applied_dids = {
        did
        for (did,) in connection.execute(
            "SELECT subject_did FROM items WHERE operation = 'create' AND status = 'applied'"
        )
    }
    return listed_dids | applied_dids


def _read_owner(connection: sqlite3.Connection) -> str:
    owner_did: str | None = connection.execute("SELECT owner_did FROM ledger_meta").fetchone()[0]
    if owner_did is None:
        raise RuntimeError("the ledger has no owner yet, so call bind_owner first")
    return owner_did


def _read_job_status(connection: sqlite3.Connection, job_id: int) -> JobStatus:
    """Return a job's status, or raise UnknownJobError."""
    row = connection.execute("SELECT status FROM jobs WHERE id = ?", (job_id,)).fetchone()
    if row is None:
        raise UnknownJobError(f"there is no job {job_id}")
    return JobStatus(row[0])
