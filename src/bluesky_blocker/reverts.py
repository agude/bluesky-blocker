"""Reverts: preview, start, and resume a job that undoes one block job.

A revert deletes the block records that its target job owns. If another block job was left
without a record because the target already had one, it receives that record instead. Such a job
can also start later, so the worker calls `drop_unneeded_deletes` before each batch and
`give_up_deleted_records` after it.

A revert can cover only the accounts that one post brought in. It can also undo the blocks of
these accounts in all other jobs that have started. The options are saved with the revert.

This module makes no requests. Its callers pass in the account's follows and blocks, and the
time when they began to list them. See `apply_new_exclusions` for why that time matters.

The SQL is in triple quotes, even when it is short, because `just mutate` does not change such
strings. SQL ignores case, so a mutant with other case would survive every test.
"""

import sqlite3
from collections import defaultdict, deque
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime

from bluesky_blocker.clock import to_microseconds
from bluesky_blocker.jobs import (
    AccountLists,
    JobError,
    JobStateError,
    UnexpectedCountError,
    apply_new_exclusions,
    refuse_active_revert,
    requeue_job,
    require_action,
    require_started,
    require_status,
)
from bluesky_blocker.ledger import ItemStatus, JobAction, JobStatus, Operation, transaction

# The items that can receive a record for their account. Only an item that is already_blocked
# can, because nothing else keeps its account out. Its job must have started, because the user
# never confirmed any other.
_RECEIVERS = """
    SELECT items.id, items.job_id, items.subject_did
    FROM items JOIN jobs ON jobs.id = items.job_id
    WHERE items.operation = 'create' AND items.exclusion = 'already_blocked'
        AND jobs.started_at IS NOT NULL
"""

# The items that a revert undoes. A target item that was skipped does not count, unless it is
# already_blocked, because the target never wanted to block that account. An item that is already
# reverted does count, because another job can own a block of its account now.
_COVERED_ITEMS = """
    SELECT covered.id
    FROM jobs AS revert
        JOIN items AS target ON target.job_id = revert.reverts_job_id
        JOIN items AS covered ON covered.subject_did = target.subject_did
        JOIN jobs AS owner ON owner.id = covered.job_id
    WHERE revert.id = :revert_job_id
        AND target.operation = 'create' AND covered.operation = 'create'
        AND (target.status <> 'skipped' OR target.exclusion = 'already_blocked')
        AND (
            revert.reverts_post_id IS NULL
            OR (
                EXISTS (SELECT 1 FROM item_sources WHERE item_id = target.id)
                AND NOT EXISTS (
                    SELECT 1 FROM item_sources
                    WHERE item_id = target.id AND post_id <> revert.reverts_post_id
                )
            )
        )
        AND (
            covered.id = target.id
            OR (revert.include_overlapping AND owner.started_at IS NOT NULL)
        )
"""


class UnknownPostError(JobError):
    """The job has no post with this URL."""


@dataclass(frozen=True, kw_only=True)
class RevertSummary:
    """The numbers to check before a revert starts.

    `records_of_other_jobs` counts those of the records to delete that the target does not own.
    """

    job_id: int
    records_to_delete: int
    records_of_other_jobs: int
    records_to_hand_over: int


@dataclass(frozen=True, kw_only=True)
class _Receiver:
    """An item of another job that wants the block of the same account."""

    item_id: int
    job_id: int


@dataclass(frozen=True, kw_only=True)
class _OwnedRecord:
    """A block record, the item that owns it, and the item to hand it to, if there is one."""

    key: str
    subject_did: str
    owner_item_id: int
    owner_job_id: int
    receiver: _Receiver | None


def preview_revert(
    connection: sqlite3.Connection,
    target_job_id: int,
    lists: AccountLists,
    now: datetime,
    *,
    listing_began_at: datetime,
    post_url: str | None = None,
    include_overlapping: bool = False,
) -> RevertSummary:
    """Save a revert of a block job as a preview, and count what it would do.

    With a post, the revert covers only the accounts whose sources in the target are all that
    post. With `include_overlapping`, it also deletes the blocks of the covered accounts that
    other started jobs own, and those jobs give the accounts up.

    The preview has no items, and it changes no other job.

    Raises UnknownJobError, JobStateError if the target is active, never started, or has an
    active revert, JobError if the target is itself a revert, or UnknownPostError. Also raises
    JobStateError if a job is blocking a covered account now, which can only happen with
    `include_overlapping`.
    """
    with transaction(connection):
        _require_revertible(connection, target_job_id)
        post_id = None if post_url is None else _find_post(connection, target_job_id, post_url)
        job_id = _add_job(
            connection, target_job_id, now, post_id=post_id, include_overlapping=include_overlapping
        )
        # Make the changes of `start_revert` that decide the count, and then undo them.
        connection.execute("""SAVEPOINT before_changes""")
        apply_new_exclusions(connection, lists, listing_began_at)
        records = _give_up_accounts(connection, job_id)
        connection.execute("""ROLLBACK TO before_changes""")
        records_to_delete = [record for record in records if record.receiver is None]
        _save_count(connection, job_id, len(records_to_delete))
    return RevertSummary(
        job_id=job_id,
        records_to_delete=len(records_to_delete),
        records_of_other_jobs=sum(
            record.owner_job_id != target_job_id for record in records_to_delete
        ),
        records_to_hand_over=len(records) - len(records_to_delete),
    )


def start_revert(
    connection: sqlite3.Connection,
    job_id: int,
    lists: AccountLists,
    now: datetime,
    *,
    listing_began_at: datetime,
    expected_count: int,
) -> None:
    """Hand over the shared records, and queue the revert to delete exactly the expected number.

    The number includes the records of other jobs. The options are those of the preview.

    It applies new exclusions to the other jobs first. Otherwise an account that the user has
    followed since could receive a record.

    Raises UnexpectedCountError if the number differs. The revert is then still a preview, and
    only the new exclusions stay. Raises the errors of `preview_revert` too, and JobStateError
    or JobError if the job is not the preview of a revert.
    """
    with transaction(connection):
        require_status(connection, job_id, JobStatus.PREVIEW)
        require_action(connection, job_id, JobAction.REVERT)
        _require_revertible(connection, _read_target(connection, job_id))
        apply_new_exclusions(connection, lists, listing_began_at)
        connection.execute("""SAVEPOINT after_exclusions""")
        records = _give_up_accounts(connection, job_id)
        records_to_delete = [record for record in records if record.receiver is None]
        count = len(records_to_delete)
        if count != expected_count:
            connection.execute("""ROLLBACK TO after_exclusions""")
            _save_count(connection, job_id, count)
        else:
            _hand_over(connection, records)
            _add_deletes(connection, job_id, records_to_delete)
            connection.execute(
                """UPDATE jobs SET status = ?, started_at = ? WHERE id = ?""",
                (JobStatus.QUEUED, to_microseconds(now), job_id),
            )
    # After the transaction, because an error inside it would discard the exclusions.
    if count != expected_count:
        raise UnexpectedCountError(
            f"job {job_id} would delete {count} blocks, not the expected {expected_count}",
            expected_count=expected_count,
            actual_count=count,
        )


def _save_count(connection: sqlite3.Connection, job_id: int, count: int) -> None:
    connection.execute("""UPDATE jobs SET blocks_to_delete = ? WHERE id = ?""", (count, job_id))


def resume_revert(
    connection: sqlite3.Connection,
    job_id: int,
    lists: AccountLists,
    *,
    listing_began_at: datetime,
) -> None:
    """Queue a cancelled or failed revert again, to continue with its pending and failed deletes.

    It applies new exclusions like `start_revert`, because records can still be handed over
    until they are deleted.

    Raises UnknownJobError, JobStateError if the revert is in another state or never started,
    or if its target can no longer be reverted, or JobError if the job is not a revert.
    """
    with transaction(connection):
        require_started(connection, job_id, JobStatus.CANCELLED, JobStatus.FAILED)
        require_action(connection, job_id, JobAction.REVERT)
        _require_revertible(connection, _read_target(connection, job_id))
        requeue_job(connection, job_id)
        apply_new_exclusions(connection, lists, listing_began_at)


def drop_unneeded_deletes(connection: sqlite3.Connection, job_id: int) -> None:
    """Settle the pending deletes of a revert whose record is gone or has a new owner.

    Call this in the transaction that builds a batch. The record can be gone because the user
    removed it, or because another revert did. It gets a new owner if another job can receive it
    now, which was not so when the revert started.
    """
    connection.execute(
        """
        UPDATE items SET status = 'applied', note = 'already absent'
        WHERE job_id = ? AND status = 'pending' AND (
            SELECT status FROM items AS source WHERE source.id = items.source_item_id
        ) <> 'applied'
        """,
        (job_id,),
    )
    pending_sources = """
        SELECT source_item_id FROM items WHERE job_id = :revert_job_id AND status = 'pending'
    """
    _hand_over(connection, _find_records(connection, pending_sources, job_id))


def give_up_deleted_records(connection: sqlite3.Connection, revert_job_id: int) -> None:
    """Take the records of the deletes in flight away from their owners, because they are gone.

    Call this in the transaction that marks these deletes applied, before it does so.

    The owner keeps the key, which shows that an old listing with the record is out of date. A
    listing that missed the record before now can have noted that the user removed it.

    Another job can have left the account out since the batch was built, because the record still
    existed. Its item returns to pending. That job is never completed. It started or resumed, or
    was already cancelled or failed, while the batch was in flight, and the worker completes no
    job then. An item that a completed job has left out received the record before the batch.

    Accepted: if the user has also blocked such an account by hand, that job blocks it a second
    time, unless a new listing comes first. The ledger does not say whose block it left out.
    """
    connection.execute(
        """
        UPDATE items SET status = 'reverted', note = NULL WHERE id IN (
            SELECT source_item_id FROM items WHERE job_id = ? AND status = 'in_flight'
        )
        """,
        (revert_job_id,),
    )
    connection.execute(
        f"""
        UPDATE items SET status = 'pending', exclusion = NULL
        WHERE id IN (
            SELECT receiver.id
            FROM items AS deletes JOIN ({_RECEIVERS}) AS receiver
                ON receiver.subject_did = deletes.subject_did
            WHERE deletes.job_id = ? AND deletes.status = 'in_flight'
        )
        """,
        (revert_job_id,),
    )


def _require_revertible(connection: sqlite3.Connection, target_job_id: int) -> None:
    """Raise a JobError if this job cannot be reverted now."""
    require_started(
        connection, target_job_id, JobStatus.COMPLETED, JobStatus.CANCELLED, JobStatus.FAILED
    )
    require_action(connection, target_job_id, JobAction.BLOCK)
    refuse_active_revert(connection, target_job_id)


def _find_post(connection: sqlite3.Connection, job_id: int, url: str) -> int:
    """Return the ID of a post of a block job, or raise UnknownPostError."""
    row = connection.execute(
        """SELECT id FROM posts WHERE job_id = ? AND url = ?""", (job_id, url)
    ).fetchone()
    if row is None:
        raise UnknownPostError(f"job {job_id} has no post {url}")
    post_id: int = row[0]
    return post_id


def _add_job(
    connection: sqlite3.Connection,
    target_job_id: int,
    now: datetime,
    *,
    post_id: int | None,
    include_overlapping: bool,
) -> int:
    cursor = connection.execute(
        """
        INSERT INTO jobs
            (action, reverts_job_id, reverts_post_id, include_overlapping, status, created_at)
        VALUES (?, ?, ?, ?, ?, ?)
        """,
        (
            JobAction.REVERT,
            target_job_id,
            post_id,
            include_overlapping,
            JobStatus.PREVIEW,
            to_microseconds(now),
        ),
    )
    assert cursor.lastrowid is not None
    return cursor.lastrowid


def _read_target(connection: sqlite3.Connection, job_id: int) -> int:
    target_job_id: int
    (target_job_id,) = connection.execute(
        """SELECT reverts_job_id FROM jobs WHERE id = ?""", (job_id,)
    ).fetchone()
    return target_job_id


def _give_up_accounts(connection: sqlite3.Connection, revert_job_id: int) -> list[_OwnedRecord]:
    """Stop the covered items that own no record, and return the records of the others.

    The first group is marked reverted. Otherwise such an item could receive a record later, or
    block its account after a resume, although the user has undone the job.

    Raises JobStateError if a covered item is in flight, because its record could still appear.
    """
    parameters = {"revert_job_id": revert_job_id}
    blocking_job = connection.execute(
        f"""SELECT job_id FROM items WHERE status = 'in_flight' AND id IN ({_COVERED_ITEMS})""",
        parameters,
    ).fetchone()
    if blocking_job is not None:
        raise JobStateError(
            f"job {blocking_job[0]} is blocking accounts that this revert covers, so wait until "
            "the result of its batch is known"
        )
    # Without a batch, the item does not look like one of a batch that was written.
    connection.execute(
        f"""
        UPDATE items SET status = 'reverted', exclusion = NULL, error = NULL, batch_id = NULL
        WHERE id IN ({_COVERED_ITEMS})
            AND (status IN ('pending', 'failed') OR exclusion = 'already_blocked')
        """,
        parameters,
    )
    return _find_records(connection, _COVERED_ITEMS, revert_job_id)


def _find_records(
    connection: sqlite3.Connection, owner_query: str, revert_job_id: int
) -> list[_OwnedRecord]:
    """Return the records of the items that a query about one revert finds, if they own any.

    Each has the item in the oldest job that can receive it. An item can receive only one record,
    so a second record of the same account goes to the next job.

    Nobody can receive a record that another revert is deleting, because it may be gone already.
    """
    parameters = {"revert_job_id": revert_job_id}
    receivers: defaultdict[str, deque[_Receiver]] = defaultdict(deque)
    for did, item_id, job_id in connection.execute(
        f"""
        SELECT subject_did, id, job_id FROM ({_RECEIVERS})
        WHERE subject_did IN (SELECT subject_did FROM items WHERE id IN ({owner_query}))
        ORDER BY job_id
        """,
        parameters,
    ):
        receivers[did].append(_Receiver(item_id=item_id, job_id=job_id))

    owners = connection.execute(
        f"""
        SELECT rkey, subject_did, id, job_id, EXISTS (
            SELECT 1 FROM items AS deletes
            WHERE deletes.rkey = owner.rkey AND deletes.operation = 'delete'
                AND deletes.status = 'in_flight'
        )
        FROM items AS owner WHERE id IN ({owner_query}) AND status = 'applied' ORDER BY id
        """,
        parameters,
    )
    records = []
    for key, did, owner_item_id, owner_job_id, is_being_deleted in owners:
        can_be_received = receivers[did] and not is_being_deleted
        records.append(
            _OwnedRecord(
                key=key,
                subject_did=did,
                owner_item_id=owner_item_id,
                owner_job_id=owner_job_id,
                receiver=receivers[did].popleft() if can_be_received else None,
            )
        )
    return records


def _hand_over(connection: sqlite3.Connection, records: Iterable[_OwnedRecord]) -> None:
    """Give each record that has a receiver to it, and skip the deletes of that record.

    Call this in a transaction. A revert that was cancelled or failed can have such a delete.
    """
    handovers = [(record, record.receiver) for record in records if record.receiver is not None]
    connection.executemany(
        """UPDATE items SET status = 'reverted', rkey = NULL WHERE id = ?""",
        ((record.owner_item_id,) for record, _ in handovers),
    )
    connection.executemany(
        """UPDATE items SET status = 'applied', exclusion = NULL, rkey = ? WHERE id = ?""",
        ((record.key, receiver.item_id) for record, receiver in handovers),
    )
    # The key finds the deletes through an index. The source tells them from the deletes of an
    # earlier owner, because a record can be handed over more than once.
    connection.executemany(
        """
        UPDATE items SET status = 'skipped', error = NULL, note = ?
        WHERE rkey = ? AND operation = 'delete' AND source_item_id = ?
        """,
        (
            (f"handed over to job {receiver.job_id}", record.key, record.owner_item_id)
            for record, receiver in handovers
        ),
    )


def _add_deletes(
    connection: sqlite3.Connection, job_id: int, records: Iterable[_OwnedRecord]
) -> None:
    connection.executemany(
        """
        INSERT INTO items (job_id, operation, source_item_id, subject_did, rkey, status)
        VALUES (?, ?, ?, ?, ?, ?)
        """,
        (
            (
                job_id,
                Operation.DELETE,
                record.owner_item_id,
                record.subject_did,
                record.key,
                ItemStatus.PENDING,
            )
            for record in records
        ),
    )
