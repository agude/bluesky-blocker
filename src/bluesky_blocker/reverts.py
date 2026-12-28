"""Reverts: preview, start, and resume a job that undoes one block job.

A revert deletes the block records that its target job owns. If another block job was left
without a record because the target already had one, it receives that record instead. Such a job
can also start later, so the worker calls `drop_unneeded_deletes` before each batch and
`give_up_deleted_records` after it.

This module makes no requests. Its callers pass in the account's follows and blocks, and the
time when they began to list them. See `apply_new_exclusions` for why that time matters.
"""

import sqlite3
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime

from bluesky_blocker.clock import to_microseconds
from bluesky_blocker.jobs import (
    AccountLists,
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


@dataclass(frozen=True, kw_only=True)
class RevertSummary:
    """The numbers to check before a revert starts."""

    job_id: int
    records_to_delete: int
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
    receiver: _Receiver | None


def preview_revert(
    connection: sqlite3.Connection,
    target_job_id: int,
    lists: AccountLists,
    now: datetime,
    *,
    listing_began_at: datetime,
) -> RevertSummary:
    """Save a revert of a block job as a preview, and count what it would do.

    The preview has no items, and it changes no other job.

    Raises UnknownJobError, JobStateError if the target is active, never started, or has an
    active revert, or JobError if the target is itself a revert.
    """
    with transaction(connection):
        _require_revertible(connection, target_job_id)
        job_id = _add_job(connection, target_job_id, now)
        # Count what `start_revert` would find after it excludes accounts, but exclude none yet.
        connection.execute("SAVEPOINT before_exclusions")
        apply_new_exclusions(connection, lists, listing_began_at)
        records = _find_owned_records(connection, target_job_id)
        connection.execute("ROLLBACK TO before_exclusions")
    records_to_delete = sum(record.receiver is None for record in records)
    return RevertSummary(
        job_id=job_id,
        records_to_delete=records_to_delete,
        records_to_hand_over=len(records) - records_to_delete,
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

    It applies new exclusions to the other jobs first. Otherwise an account that the user has
    followed since could receive a record.

    Raises UnexpectedCountError if the number differs. The revert is then still a preview, and
    only the new exclusions stay. Raises the errors of `preview_revert` too, and JobStateError
    or JobError if the job is not the preview of a revert.
    """
    with transaction(connection):
        require_status(connection, job_id, JobStatus.PREVIEW)
        require_action(connection, job_id, JobAction.REVERT)
        target_job_id = _read_target(connection, job_id)
        _require_revertible(connection, target_job_id)
        apply_new_exclusions(connection, lists, listing_began_at)
        records = _find_owned_records(connection, target_job_id)
        records_to_delete = [record for record in records if record.receiver is None]
        count = len(records_to_delete)
        if count == expected_count:
            _give_up_other_accounts(connection, target_job_id)
            _hand_over(connection, records)
            _add_deletes(connection, job_id, records_to_delete)
            connection.execute(
                "UPDATE jobs SET status = ?, started_at = ? WHERE id = ?",
                (JobStatus.QUEUED, to_microseconds(now), job_id),
            )
    # After the transaction, because an error inside it would discard the exclusions.
    if count != expected_count:
        raise UnexpectedCountError(
            f"job {job_id} would delete {count} blocks, not the expected {expected_count}"
        )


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
    pending_sources = "SELECT source_item_id FROM items WHERE job_id = ? AND status = 'pending'"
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


def _add_job(connection: sqlite3.Connection, target_job_id: int, now: datetime) -> int:
    cursor = connection.execute(
        "INSERT INTO jobs (action, reverts_job_id, status, created_at) VALUES (?, ?, ?, ?)",
        (JobAction.REVERT, target_job_id, JobStatus.PREVIEW, to_microseconds(now)),
    )
    assert cursor.lastrowid is not None
    return cursor.lastrowid


def _read_target(connection: sqlite3.Connection, job_id: int) -> int:
    target_job_id: int
    (target_job_id,) = connection.execute(
        "SELECT reverts_job_id FROM jobs WHERE id = ?", (job_id,)
    ).fetchone()
    return target_job_id


def _find_owned_records(connection: sqlite3.Connection, job_id: int) -> list[_OwnedRecord]:
    """Return the records that a block job owns, each with the oldest job that can receive it."""
    return _find_records(connection, "SELECT id FROM items WHERE job_id = ?", job_id)


def _find_records(
    connection: sqlite3.Connection, owner_query: str, job_id: int
) -> list[_OwnedRecord]:
    """Return the records of the items that a query about one job finds, if they own any.

    Each has the oldest job that can receive it.
    """
    rows = connection.execute(
        f"""
        SELECT owner.rkey, owner.subject_did, owner.id, receiver.id, receiver.job_id
        FROM items AS owner LEFT JOIN items AS receiver ON receiver.id = (
            SELECT candidate.id FROM ({_RECEIVERS}) AS candidate
            WHERE candidate.subject_did = owner.subject_did
            ORDER BY candidate.job_id LIMIT 1
        )
        WHERE owner.id IN ({owner_query}) AND owner.status = 'applied'
        ORDER BY owner.id
        """,
        (job_id,),
    )
    return [
        _OwnedRecord(
            key=key,
            subject_did=did,
            owner_item_id=owner_item_id,
            receiver=None
            if receiver_item_id is None
            else _Receiver(item_id=receiver_item_id, job_id=receiver_job_id),
        )
        for key, did, owner_item_id, receiver_item_id, receiver_job_id in rows
    ]


def _give_up_other_accounts(connection: sqlite3.Connection, job_id: int) -> None:
    """Mark the items of a job reverted if it still wants their accounts but owns no record.

    Otherwise such an item could receive a record later, or block its account after a resume,
    although the user has undone the job.
    """
    connection.execute(
        """
        UPDATE items SET status = 'reverted', exclusion = NULL, error = NULL
        WHERE job_id = ? AND (status IN ('pending', 'failed') OR exclusion = 'already_blocked')
        """,
        (job_id,),
    )


def _hand_over(connection: sqlite3.Connection, records: Iterable[_OwnedRecord]) -> None:
    """Give each record that has a receiver to it, and skip the deletes of that record.

    Call this in a transaction. A revert that was cancelled or failed can have such a delete.
    """
    handovers = [(record, record.receiver) for record in records if record.receiver is not None]
    connection.executemany(
        "UPDATE items SET status = 'reverted', rkey = NULL WHERE id = ?",
        ((record.owner_item_id,) for record, _ in handovers),
    )
    connection.executemany(
        "UPDATE items SET status = 'applied', exclusion = NULL, rkey = ? WHERE id = ?",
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
