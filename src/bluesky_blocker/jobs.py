"""Block jobs: preview them, choose their accounts, and start, cancel, or resume them.

This module makes no requests. Its callers pass in the account's follows and blocks.

A job has a finish time only while it is cancelled, completed, or failed.
"""

import json
import sqlite3
from collections.abc import Iterable, Mapping
from collections.abc import Set as AbstractSet
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum

from bluesky_blocker.candidates import Account, Candidates, SourceKind
from bluesky_blocker.clock import to_microseconds
from bluesky_blocker.collection import Page, parse_description
from bluesky_blocker.exclusions import Choice, Exclusion, KnownAccounts, find_exclusion
from bluesky_blocker.ledger import ItemStatus, JobAction, JobStatus, Operation, transaction
from bluesky_blocker.saved_posts import dump_post

# The TieKind of an account, for a query that joins `items` with `ties`. The user's follows follow
# the user, and an account that the user follows has a stronger protection than a tie.
TIE_KIND = """
    CASE
        WHEN ties.did IS NULL OR items.operation <> 'create' OR items.is_followed OR items.exclusion IS 'self' THEN 'none'
        WHEN follows_user + likes + reposts + replies + quotes > 0 THEN 'direct'
        WHEN shared_follows > 0 THEN 'circle'
        ELSE 'none'
    END
"""

_NOBODY: frozenset[str] = frozenset()
_MILLISECOND = timedelta(milliseconds=1)


class JobError(Exception):
    """A request does not fit the jobs in the ledger."""


class UnknownJobError(JobError):
    """The ledger has no job with this ID."""


class UnknownAccountError(JobError):
    """The job has no account with this DID."""


class JobStateError(JobError):
    """The job's state does not allow the request. The message names the state."""


class UnexpectedCountError(JobError):
    """A job would write or delete a different number of blocks than the user confirmed."""

    def __init__(self, problem: str, *, expected_count: int, actual_count: int) -> None:
        super().__init__(problem)
        self.expected_count = expected_count
        self.actual_count = actual_count


class JobTooLargeError(JobError):
    """A job would block more accounts than the settings allow for one job."""

    def __init__(self, problem: str, *, actual_count: int, maximum_count: int) -> None:
        super().__init__(problem)
        self.actual_count = actual_count
        self.maximum_count = maximum_count


@dataclass(frozen=True, kw_only=True)
class AccountLists:
    """Whom the ledger's account follows and blocks.

    `block_records` maps the key of each block record to the DID that it blocks. Pass every
    record that was read. `classify_items` decides which of them still count.

    The follows are always complete. If only some accounts were checked for a block,
    `checked_dids` has them. Otherwise it is None, and the blocks are complete too.
    """

    followed_dids: AbstractSet[str]
    block_records: Mapping[str, str]
    checked_dids: AbstractSet[str] | None = None

    def covers(self, did: str) -> bool:
        """Say whether the lists show if this account is blocked."""
        return self.checked_dids is None or did in self.checked_dids


@dataclass(frozen=True, kw_only=True)
class NamedAccount:
    """An account from a plain list, which has a DID, a handle, or both.

    The DID is None if the handle did not resolve.
    """

    did: str | None = None
    handle: str | None = None


class TieKind(StrEnum):
    """How close an account is to the user, as `ties.py` explains, or which of these to list."""

    DIRECT = "direct"
    CIRCLE = "circle"
    NONE = "none"
    # Direct or circle.
    ANY = "any"


@dataclass(frozen=True, kw_only=True)
class Tie:
    """Why the user may know an account. The numbers count what the user did with its posts."""

    follows_user: bool
    likes: int
    reposts: int
    replies: int
    quotes: int
    # How many of the user's follows follow the account, or 0 if there are only a few.
    shared_follows: int


@dataclass(frozen=True, kw_only=True)
class JobItem:
    """One account in a job, and what the job did or will do with it."""

    did: str | None
    handle: str | None
    status: ItemStatus
    exclusion: Exclusion | None
    choice: Choice | None
    # At the last listing before the job started.
    is_followed: bool = False
    # As it is known now. None for an account that the user follows, because that says more.
    tie: Tie | None = None


@dataclass(frozen=True, kw_only=True)
class ItemFilter:
    """The accounts of a job to list. None stands for any value."""

    status: ItemStatus | None = None
    exclusion: Exclusion | None = None
    is_followed: bool | None = None
    tie: TieKind | None = None
    dids: AbstractSet[str] | None = None


@dataclass(frozen=True, kw_only=True)
class ItemPage:
    """Some accounts of a job. Without `next_cursor`, there are no more."""

    items: tuple[JobItem, ...]
    next_cursor: int | None


@dataclass(frozen=True, kw_only=True)
class JobSummary:
    """The numbers to check before a job starts.

    `excluded` has a count for every reason. `followed` has every followed account in the
    job, including those that the user selected anyway. `tie_count` is the number of accounts to
    block that the user may know.
    """

    job_id: int
    accounts_to_block: int
    excluded: Mapping[Exclusion, int]
    followed: tuple[JobItem, ...]
    tie_count: int


@dataclass(frozen=True, kw_only=True)
class RerunSource:
    """The bsky.app page and kinds of account to collect again when rerunning a job."""

    page: Page
    kinds: frozenset[SourceKind]


def preview_candidates(
    connection: sqlite3.Connection,
    candidates: Candidates,
    lists: AccountLists,
    now: datetime,
    *,
    include_followed: bool = False,
    deselected_dids: AbstractSet[str] = _NOBODY,
) -> JobSummary:
    """Save a candidates file as a preview job, with the reasons for each account.

    `include_followed` selects the accounts that the user follows now, except the authors of
    the target posts. `deselected_dids` leaves those accounts out with `choice = 'deselected'`.
    """
    with transaction(connection):
        job_id = _add_job(connection, candidates.rule, now)
        _add_items(connection, job_id, candidates.accounts, candidates.target_author_dids)
        _add_sources(connection, job_id, candidates)
        if include_followed:
            _select_followed(connection, job_id, lists.followed_dids)
        if deselected_dids:
            _deselect_accounts(connection, job_id, deselected_dids)
        classify_items(connection, job_id, lists)
        return summarize_job(connection, job_id)


def preview_accounts(
    connection: sqlite3.Connection,
    accounts: Iterable[NamedAccount],
    lists: AccountLists,
    now: datetime,
    *,
    include_followed: bool = False,
) -> JobSummary:
    """Save a plain list as a preview job. No two accounts may have the same DID.

    `include_followed` selects the accounts that the user follows now.
    """
    with transaction(connection):
        job_id = _add_job(connection, None, now)
        _add_items(connection, job_id, accounts, target_author_dids=_NOBODY)
        if include_followed:
            _select_followed(connection, job_id, lists.followed_dids)
        classify_items(connection, job_id, lists)
        return summarize_job(connection, job_id)


def classify_items(connection: sqlite3.Connection, job_id: int, lists: AccountLists) -> None:
    """Decide again which accounts of a block job to leave out, and why.

    Call this in a transaction. It moves items between pending and skipped in both
    directions, and changes no other items. Choices stay as they are.
    """
    _classify(connection, job_id, lists, can_return_to_pending=True)


def apply_new_exclusions(
    connection: sqlite3.Connection, lists: AccountLists, listing_began_at: datetime
) -> None:
    """Leave out the accounts of started block jobs that now have a reason to be left out.

    Call this in a transaction. It never returns an item to pending, so a job does not grow
    after the user confirmed its size. It covers jobs in every state, but it leaves failed
    items as they are.

    It does not cover a job that started after the listing began. The user confirmed that job
    with a listing of its own, and this one can still have a follow or a block that is gone.

    It also replaces already_blocked, in finished jobs too. A revert hands a shared block to
    an item with that reason, so an account that the user follows now must not keep it.
    """
    jobs = connection.execute(
        """
        SELECT id FROM jobs
        WHERE action = 'block' AND started_at <= ? AND EXISTS (
            SELECT 1 FROM items WHERE job_id = jobs.id
                AND (status = 'pending' OR exclusion = 'already_blocked')
        )
        """,
        (to_microseconds(listing_began_at),),
    ).fetchall()
    for (job_id,) in jobs:
        _classify(connection, job_id, lists, can_return_to_pending=False)


def summarize_job(connection: sqlite3.Connection, job_id: int) -> JobSummary:
    """Count a job's accounts by outcome, and find those that the user followed at the last listing.

    Raises UnknownJobError if there is no such job.
    """
    _read_job_status(connection, job_id)
    # The website shows this after each choice, and a job can have 100,000 accounts.
    counts = connection.execute(
        "SELECT status, exclusion, count(*) FROM items WHERE job_id = ? GROUP BY status, exclusion",
        (job_id,),
    ).fetchall()
    return JobSummary(
        job_id=job_id,
        accounts_to_block=sum(count for status, _, count in counts if status == ItemStatus.PENDING),
        excluded={
            reason: sum(count for _, exclusion, count in counts if exclusion == reason)
            for reason in Exclusion
        },
        followed=read_item_page(connection, job_id, ItemFilter(is_followed=True)).items,
        tie_count=count_ties(connection, job_id)[ItemStatus.PENDING],
    )


def count_ties(connection: sqlite3.Connection, job_id: int) -> dict[ItemStatus, int]:
    """Count the accounts of a job that the user may know, by their status."""
    rows = connection.execute(
        f"""
        SELECT status, count(*) FROM items JOIN ties ON ties.did = items.subject_did
        WHERE job_id = ? AND {TIE_KIND} <> 'none' GROUP BY status
        """,
        (job_id,),
    )
    return dict.fromkeys(ItemStatus, 0) | {ItemStatus(status): count for status, count in rows}


def read_action(connection: sqlite3.Connection, job_id: int) -> JobAction:
    """Return whether a job blocks or reverts.

    Raises UnknownJobError if there is no such job.
    """
    row = connection.execute("SELECT action FROM jobs WHERE id = ?", (job_id,)).fetchone()
    if row is None:
        raise UnknownJobError(f"there is no job {job_id}")
    return JobAction(row[0])


def read_dids_to_check(
    connection: sqlite3.Connection, job_id: int, *, only_blocked: bool = False
) -> AbstractSet[str]:
    """Return the accounts of a job whose blocks decide what its start or its revert does.

    For a revert, or with `only_blocked`, these are the accounts of its target, or of the job
    itself, that the ledger has blocked in any job.
    """
    rows = connection.execute(
        """
        SELECT DISTINCT items.subject_did
        FROM jobs JOIN items ON items.job_id = coalesce(jobs.reverts_job_id, jobs.id)
        WHERE jobs.id = :job_id AND items.subject_did IS NOT NULL AND (
            (jobs.action = 'block' AND NOT :only_blocked) OR items.subject_did IN (
                SELECT subject_did FROM items WHERE operation = 'create' AND status = 'applied'
            )
        )
        """,
        {"job_id": job_id, "only_blocked": only_blocked},
    )
    return {did for (did,) in rows}


def list_items(
    connection: sqlite3.Connection, job_id: int, exclusion: Exclusion | None = None
) -> list[JobItem]:
    """Return a job's items in the order saved, or only those excluded for one reason.

    Raises UnknownJobError if there is no such job.
    """
    return list(read_item_page(connection, job_id, ItemFilter(exclusion=exclusion)).items)


def read_item_page(
    connection: sqlite3.Connection,
    job_id: int,
    item_filter: ItemFilter,
    *,
    cursor: int = 0,
    limit: int | None = None,
) -> ItemPage:
    """Return the next items after a cursor, in the order saved. Without a limit, return all.

    A choice that changes between two pages can change which items the filter lets through, but no
    other item is missed or repeated.

    Raises UnknownJobError if there is no such job, and ValueError if the limit is less than 1.
    """
    if limit is not None and limit < 1:
        raise ValueError(f"the limit is {limit}, but must be at least 1")
    _read_job_status(connection, job_id)
    rows = connection.execute(
        f"""
        SELECT id, subject_did, handle, status, exclusion, choice, is_followed, {TIE_KIND},
            follows_user, likes, reposts, replies, quotes, shared_follows
        FROM items LEFT JOIN ties ON ties.did = items.subject_did
        WHERE job_id = :job_id AND id > :cursor
            AND (:status IS NULL OR status = :status)
            AND (:exclusion IS NULL OR exclusion = :exclusion)
            AND (:is_followed IS NULL OR is_followed = :is_followed)
            AND (:dids IS NULL OR subject_did IN (SELECT value FROM json_each(:dids)))
            AND (:tie IS NULL OR {TIE_KIND} = :tie OR (:tie = 'any' AND {TIE_KIND} <> 'none'))
        ORDER BY id LIMIT :row_limit
        """,
        {
            "job_id": job_id,
            "cursor": cursor,
            "status": item_filter.status,
            "exclusion": item_filter.exclusion,
            "is_followed": item_filter.is_followed,
            "tie": item_filter.tie,
            "dids": None if item_filter.dids is None else json.dumps(sorted(item_filter.dids)),
            # One more than asked for shows whether another page follows. SQLite reads -1 as all.
            "row_limit": -1 if limit is None else limit + 1,
        },
    ).fetchall()
    has_more = limit is not None and len(rows) > limit
    if has_more:
        rows = rows[:limit]
    return ItemPage(
        items=tuple(
            JobItem(
                did=did,
                handle=handle,
                status=ItemStatus(status),
                exclusion=None if reason is None else Exclusion(reason),
                choice=None if choice is None else Choice(choice),
                is_followed=bool(is_followed),
                tie=None if tie_kind == TieKind.NONE else _make_tie(*tie_values),
            )
            for _, did, handle, status, reason, choice, is_followed, tie_kind, *tie_values in rows
        ),
        next_cursor=rows[-1][0] if has_more else None,
    )


def _make_tie(follows_user: int, *counts: int) -> Tie:
    names = ("likes", "reposts", "replies", "quotes", "shared_follows")
    return Tie(follows_user=bool(follows_user), **dict(zip(names, counts, strict=True)))


def find_items(
    connection: sqlite3.Connection, job_id: int, dids: AbstractSet[str]
) -> list[JobItem]:
    """Return the items of these accounts, in the order saved, without those not in the job."""
    return list(read_item_page(connection, job_id, ItemFilter(dids=dids)).items)


def find_did(connection: sqlite3.Connection, job_id: int, handle: str) -> str:
    """Return the DID of the job's account with this saved handle, ignoring case.

    Raises UnknownJobError if there is no such job, UnknownAccountError if the job has no
    account with this handle or its handle did not resolve, and JobError if two accounts of
    the job have this handle.
    """
    matches = [
        item
        for item in list_items(connection, job_id)
        if item.handle is not None and item.handle.lower() == handle.lower()
    ]
    if not matches:
        raise UnknownAccountError(f"job {job_id} has no account with the handle {handle}")
    if len(matches) > 1:
        raise JobError(
            f"job {job_id} has two accounts with the handle {handle}. Use the DID instead"
        )
    (match,) = matches
    if match.did is None:
        raise UnknownAccountError(f"{handle} did not resolve to an account")
    return match.did


def set_choices(
    connection: sqlite3.Connection, job_id: int, dids: AbstractSet[str], choice: Choice | None
) -> JobSummary:
    """Select or deselect accounts of a preview, or take back their choices with None.

    Return the new numbers of the job. The follows and blocks are those of its last listing.

    Raises UnknownJobError, JobStateError, UnknownAccountError if the job does not have one of the
    accounts, or JobError for a revert. It then changes nothing.
    """
    with transaction(connection):
        require_status(connection, job_id, JobStatus.PREVIEW)
        require_action(connection, job_id, JobAction.BLOCK)
        rows = connection.execute(
            """
            SELECT id, subject_did, is_target_author, is_followed, is_blocked FROM items
            WHERE job_id = ? AND subject_did IS NOT NULL
            """,
            (job_id,),
        ).fetchall()
        chosen_rows = [row for row in rows if row[1] in dids]
        missing_dids = dids - {did for _, did, *_ in chosen_rows}
        if missing_dids:
            raise UnknownAccountError(f"job {job_id} has no account {min(missing_dids)}")

        known = KnownAccounts(
            owner_did=_read_owner(connection),
            target_author_dids={did for _, did, is_author, _, _ in chosen_rows if is_author},
            followed_dids={did for _, did, _, is_followed, _ in chosen_rows if is_followed},
            blocked_dids={did for _, did, _, _, is_blocked in chosen_rows if is_blocked},
        )
        changes = []
        for item_id, did, *_ in chosen_rows:
            exclusion = find_exclusion(did, choice, known)
            changes.append((choice, _choose_status(exclusion), exclusion, item_id))
        connection.executemany(
            "UPDATE items SET choice = ?, status = ?, exclusion = ? WHERE id = ?", changes
        )
        return summarize_job(connection, job_id)


def start_job(
    connection: sqlite3.Connection,
    job_id: int,
    lists: AccountLists,
    now: datetime,
    *,
    expected_count: int,
    maximum_count: int | None = None,
    allow_large: bool = False,
) -> None:
    """Classify a preview again and queue it, if it would block exactly the expected number.

    Raises UnexpectedCountError if the number differs, or JobTooLargeError if it is above the
    maximum and `allow_large` is not set. The job is then still a preview, but keeps its new classification. Raises
    UnknownJobError or JobStateError.
    """
    with transaction(connection):
        require_status(connection, job_id, JobStatus.PREVIEW)
        require_action(connection, job_id, JobAction.BLOCK)
        classify_items(connection, job_id, lists)
        count = summarize_job(connection, job_id).accounts_to_block
        is_large = maximum_count is not None and count > maximum_count
        is_too_large = is_large and not allow_large
        if count == expected_count and not is_too_large:
            connection.execute(
                """
                UPDATE jobs SET status = ?, record_created_at = ?, started_at = ?, allows_large = ?
                WHERE id = ?
                """,
                (
                    JobStatus.QUEUED,
                    _choose_record_created_at(connection, now),
                    to_microseconds(now),
                    allow_large,
                    job_id,
                ),
            )
    # After the transaction, because an error inside it would discard the classification.
    if count != expected_count:
        raise UnexpectedCountError(
            f"job {job_id} would block {count} accounts, not the expected {expected_count}",
            expected_count=expected_count,
            actual_count=count,
        )
    if maximum_count is not None and is_too_large:
        raise JobTooLargeError(
            f"job {job_id} would block {count} accounts, but one job may block at most "
            f"{maximum_count}",
            actual_count=count,
            maximum_count=maximum_count,
        )


def cancel_job(
    connection: sqlite3.Connection, job_id: int, now: datetime, *, only_preview: bool = False
) -> JobStatus:
    """Cancel a job, and return its new status.

    A job with items in flight is only cancelling until `finish_cancellation` runs.

    Raises UnknownJobError, or JobStateError if the job is already cancelled or finished. With
    `only_preview`, that also happens if it has started, for a caller that did not know of it.
    """
    with transaction(connection):
        started = () if only_preview else (JobStatus.QUEUED, JobStatus.RUNNING)
        require_status(connection, job_id, JobStatus.PREVIEW, *started)
        has_items_in_flight = connection.execute(
            "SELECT 1 FROM items WHERE job_id = ? AND status = 'in_flight' LIMIT 1", (job_id,)
        ).fetchone()
        if has_items_in_flight:
            status, finished_at = JobStatus.CANCELLING, None
        else:
            status, finished_at = JobStatus.CANCELLED, to_microseconds(now)
        connection.execute(
            "UPDATE jobs SET status = ?, finished_at = ? WHERE id = ?",
            (status, finished_at, job_id),
        )
    return status


def finish_cancellation(connection: sqlite3.Connection, job_id: int, now: datetime) -> None:
    """Mark a cancelling job cancelled if none of its items are still in flight.

    Call this in every transaction that settles a batch, after the items change. It does
    nothing if the job is not cancelling.
    """
    connection.execute(
        """
        UPDATE jobs SET status = 'cancelled', finished_at = ?
        WHERE id = ? AND status = 'cancelling' AND NOT EXISTS (
            SELECT 1 FROM items WHERE job_id = jobs.id AND status = 'in_flight'
        )
        """,
        (to_microseconds(now), job_id),
    )


def resume_job(connection: sqlite3.Connection, job_id: int, lists: AccountLists) -> None:
    """Queue a cancelled or failed job again, to continue with its pending and failed items.

    It leaves out the accounts that the user has followed or blocked since the job stopped, but
    adds none that were left out before. The job keeps its start time and the `createdAt` of
    its records.

    Raises UnknownJobError, or JobStateError if the job is in another state, never started, or
    is the target of an active revert.
    """
    with transaction(connection):
        require_started(connection, job_id, JobStatus.CANCELLED, JobStatus.FAILED)
        require_action(connection, job_id, JobAction.BLOCK)
        refuse_active_revert(connection, job_id)
        requeue_job(connection, job_id)
        _classify(connection, job_id, lists, can_return_to_pending=False)


def requeue_job(connection: sqlite3.Connection, job_id: int) -> None:
    """Queue a cancelled or failed job again, and return its failed items to pending.

    Call this in a transaction, after the checks. A block gets a new record key, but a delete
    keeps the key of the record that it removes.
    """
    connection.execute(
        "UPDATE jobs SET status = ?, finished_at = NULL, error = NULL WHERE id = ?",
        (JobStatus.QUEUED, job_id),
    )
    connection.execute(
        """
        UPDATE items SET status = 'pending', error = NULL, batch_id = NULL,
            rkey = CASE operation WHEN 'delete' THEN rkey END
        WHERE job_id = ? AND status = 'failed'
        """,
        (job_id,),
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


def _select_followed(
    connection: sqlite3.Connection, job_id: int, followed_dids: AbstractSet[str]
) -> None:
    """Select the followed accounts of a new job, so that every later listing keeps them.

    An account that the user follows after this has no choice, so it is still left out. A
    choice would also include a target author, whom the user did not ask for.
    """
    connection.executemany(
        """
        UPDATE items SET choice = 'selected'
        WHERE job_id = ? AND subject_did = ? AND operation = 'create' AND is_target_author = 0
        """,
        ((job_id, did) for did in followed_dids),
    )


def _deselect_accounts(
    connection: sqlite3.Connection, job_id: int, deselected_dids: AbstractSet[str]
) -> None:
    """Carry manual exclusions from a rerun's source job into the new preview."""
    connection.executemany(
        """
        UPDATE items SET choice = 'deselected'
        WHERE job_id = ? AND subject_did = ? AND operation = 'create'
        """,
        ((job_id, did) for did in deselected_dids),
    )


def _add_sources(connection: sqlite3.Connection, job_id: int, candidates: Candidates) -> None:
    # Only these are shown with the job, so the worker has to read those that nobody has read.
    shown_urls = {
        source.post_url
        for account in candidates.accounts
        for source in account.sources
        if source.kind in (SourceKind.LIKE, SourceKind.REPOST)
    }
    connection.executemany(
        "INSERT INTO posts (job_id, url, reason, content) VALUES (?, ?, ?, ?)",
        (
            (
                job_id,
                post.url,
                post.reason,
                None
                if post.content is None and post.url in shown_urls
                else dump_post(post.content),
            )
            for post in candidates.posts
        ),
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


def _classify(
    connection: sqlite3.Connection,
    job_id: int,
    lists: AccountLists,
    *,
    can_return_to_pending: bool,
) -> None:
    """Decide again about the items of a block job that are pending or skipped.

    If items cannot return to pending, only pending and already_blocked items can change.
    """
    items = connection.execute(
        """
        SELECT id, subject_did, is_target_author, choice, exclusion, is_followed, is_blocked
        FROM items
        WHERE job_id = :job_id AND operation = 'create'
            AND (
                status = 'pending' OR exclusion = 'already_blocked'
                OR (status = 'skipped' AND :can_return_to_pending)
            )
        """,
        {"job_id": job_id, "can_return_to_pending": can_return_to_pending},
    ).fetchall()
    known = KnownAccounts(
        owner_did=_read_owner(connection),
        followed_dids=lists.followed_dids,
        target_author_dids={did for _, did, is_target_author, *_ in items if is_target_author},
        blocked_dids=_find_blocked_dids(connection, lists.block_records)
        # What an earlier check found still counts for an account that this one left out.
        | {did for _, did, *_, is_blocked in items if is_blocked and not lists.covers(did)},
    )

    changes = []
    for item_id, did, _, choice, *old_values in items:
        exclusion = find_exclusion(did, choice, known)
        if exclusion is None and not can_return_to_pending:
            continue
        values = [exclusion, did in known.followed_dids, did in known.blocked_dids]
        if values != old_values:
            changes.append((_choose_status(exclusion), *values, item_id))
    connection.executemany(
        "UPDATE items SET status = ?, exclusion = ?, is_followed = ?, is_blocked = ? WHERE id = ?",
        changes,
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


def require_status(connection: sqlite3.Connection, job_id: int, *allowed: JobStatus) -> JobStatus:
    """Return a job's status, or raise JobStateError if it is not one of those allowed."""
    status = _read_job_status(connection, job_id)
    if status not in allowed:
        raise JobStateError(f"job {job_id} is {status}, but must be {' or '.join(allowed)}")
    return status


def require_started(connection: sqlite3.Connection, job_id: int, *allowed: JobStatus) -> None:
    """Raise JobStateError if a job is not in one of the allowed states, or never started."""
    status = require_status(connection, job_id, *allowed)
    (started_at,) = connection.execute(
        "SELECT started_at FROM jobs WHERE id = ?", (job_id,)
    ).fetchone()
    if started_at is None:
        raise JobStateError(f"job {job_id} was {status} before it started")


def require_action(connection: sqlite3.Connection, job_id: int, required: JobAction) -> None:
    """Raise JobError if a job has another action, or UnknownJobError if there is no such job."""
    action = read_action(connection, job_id)
    if action != required:
        raise JobError(f"job {job_id} is a {action} job, not a {required} job")


def refuse_active_revert(connection: sqlite3.Connection, job_id: int) -> None:
    """Raise JobStateError if an active revert targets this job."""
    active_revert = connection.execute(
        """
        SELECT id, status FROM jobs
        WHERE reverts_job_id = ? AND status IN ('queued', 'running', 'cancelling')
        """,
        (job_id,),
    ).fetchone()
    if active_revert is not None:
        revert_job_id, status = active_revert
        raise JobStateError(
            f"job {job_id} is being reverted by job {revert_job_id}, which is {status}"
        )


def _choose_record_created_at(connection: sqlite3.Connection, now: datetime) -> str:
    """Return the first millisecond, from the current one on, that no other job uses.

    A lost job can be found again by this time, because all of its records share it.
    """
    moment = now.astimezone(UTC).replace(tzinfo=None)
    while True:
        text = f"{moment.isoformat(timespec='milliseconds')}Z"
        is_used = connection.execute(
            "SELECT 1 FROM jobs WHERE record_created_at = ?", (text,)
        ).fetchone()
        if not is_used:
            return text
        moment += _MILLISECOND


def find_rerunnable_job_ids(connection: sqlite3.Connection) -> set[int]:
    """Return the IDs of single-page collect jobs that can be collected again."""
    sources_by_job = _read_rerun_sources(connection, job_id=None)
    return set(sources_by_job)


def read_rerun_source(connection: sqlite3.Connection, job_id: int) -> RerunSource:
    """Return the page and kinds needed to rerun a single-page collect job as a new preview.

    Candidates-file jobs are refused because the ledger does not store target authors that were
    not among the original accounts, and reply/quote URLs cannot be re-collected.

    Raises UnknownJobError if there is no such job, or JobError if it is a revert or cannot be
    rerun.
    """
    require_action(connection, job_id, JobAction.BLOCK)
    source = _read_rerun_sources(connection, job_id=job_id).get(job_id)
    if source is None:
        raise JobError(f"job {job_id} is not a single-page collection that can be rerun")
    return source


def read_deselected_dids(connection: sqlite3.Connection, job_id: int) -> frozenset[str]:
    """Return the DIDs that the user explicitly left out of a block job."""
    return frozenset(
        did
        for (did,) in connection.execute(
            """
            SELECT subject_did FROM items
            WHERE job_id = ? AND operation = 'create' AND choice = 'deselected'
                AND subject_did IS NOT NULL
            """,
            (job_id,),
        )
    )


def _read_rerun_sources(
    connection: sqlite3.Connection, *, job_id: int | None
) -> dict[int, RerunSource]:
    """Read the rerun source for each single-page collect job (or for one job)."""
    # Only jobs with a single post, no target authors, and a `collect` rule qualify.
    posts_by_job: dict[int, list[str]] = {}
    rule_by_job: dict[int, str | None] = {}
    for row_job_id, rule, url in connection.execute(
        """
        SELECT jobs.id, jobs.rule, posts.url
        FROM jobs JOIN posts ON posts.job_id = jobs.id
        WHERE jobs.action = 'block' AND (:job_id IS NULL OR jobs.id = :job_id)
            AND NOT EXISTS (
                SELECT 1 FROM items
                WHERE items.job_id = jobs.id AND items.is_target_author = 1
            )
        ORDER BY jobs.id, posts.id
        """,
        {"job_id": job_id},
    ):
        rule_by_job[row_job_id] = rule
        posts_by_job.setdefault(row_job_id, []).append(url)

    kinds_by_job: dict[int, set[SourceKind]] = {}
    for row_job_id, kind in connection.execute(
        """
        SELECT DISTINCT posts.job_id, item_sources.kind
        FROM posts JOIN item_sources ON item_sources.post_id = posts.id
        JOIN jobs ON jobs.id = posts.job_id
        WHERE jobs.action = 'block' AND (:job_id IS NULL OR jobs.id = :job_id)
        """,
        {"job_id": job_id},
    ):
        kinds_by_job.setdefault(row_job_id, set()).add(SourceKind(kind))

    result: dict[int, RerunSource] = {}
    for row_job_id, urls in posts_by_job.items():
        rule = rule_by_job[row_job_id]
        if rule is None or len(urls) != 1:
            continue
        parsed = parse_description(rule)
        if parsed is None:
            continue
        page, kinds = parsed
        if page.url == urls[0] and kinds_by_job.get(row_job_id, set()) <= kinds:
            result[row_job_id] = RerunSource(page=page, kinds=kinds)
    return result
