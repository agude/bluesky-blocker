"""Give lost blocks back to their job, so that `revert` can delete them.

All blocks of one job share one `createdAt`, and no other job uses it. If the ledger is lost,
that text finds the blocks again, and they become a new, completed job. It has no posts or
reasons, because the blocks do not record them.

If the ledger was restored from a copy, it can know the job, but not the blocks made after the
copy. These go back to the items of that job.
"""

import sqlite3
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime

from bluesky_blocker.clock import to_microseconds
from bluesky_blocker.did import DID_PATTERN
from bluesky_blocker.jobs import JobError
from bluesky_blocker.ledger import ItemStatus, JobAction, JobStatus, Operation, transaction
from bluesky_blocker.repository import Record
from bluesky_blocker.tid import read_key_time


class RebuildError(JobError):
    """The blocks cannot be saved as a job. Nothing was changed."""


@dataclass(frozen=True, kw_only=True)
class SharedTime:
    """A `createdAt` that several blocks share, and the job that has it, if the ledger knows one.

    `lost_count` is the number of these blocks that are not in the ledger.
    """

    created_at: str
    block_count: int
    lost_count: int
    job_id: int | None


@dataclass(frozen=True, kw_only=True)
class RebuiltJob:
    """The job that received the lost blocks of one time."""

    job_id: int
    block_count: int
    is_new: bool


@dataclass(frozen=True, kw_only=True)
class _Block:
    key: str
    subject_did: str
    created_at: str


def find_shared_times(connection: sqlite3.Connection, blocks: Iterable[Record]) -> list[SharedTime]:
    """Return each creation time that at least 2 blocks have, the latest first."""
    service_blocks = _service_blocks(blocks)
    known_keys = _read_known_keys(connection)
    counts = Counter(block.created_at for block in service_blocks)
    lost_counts = Counter(
        block.created_at for block in service_blocks if block.key not in known_keys
    )
    shared_times = sorted((text for text, count in counts.items() if count >= 2), reverse=True)
    return [
        SharedTime(
            created_at=text,
            block_count=counts[text],
            lost_count=lost_counts[text],
            job_id=_find_job_id(connection, text),
        )
        for text in shared_times
    ]


def rebuild_job(
    connection: sqlite3.Connection, blocks: Iterable[Record], created_at: str, now: datetime
) -> RebuiltJob:
    """Save the lost blocks created at this time, in the job that has it or in a new one.

    Raises RebuildError, and changes nothing, if no block with this time is lost, or if the
    blocks cannot all have come from this program.
    """
    matching = sorted(
        (block for block in _service_blocks(blocks) if block.created_at == created_at),
        key=lambda block: block.key,
    )
    if not matching:
        raise RebuildError(f"no block was created at {created_at}")
    for block in matching:
        _check_key_time(block.key, now)

    with transaction(connection):
        job_id = _find_job_id(connection, created_at)
        known_keys = _read_known_keys(connection)
        lost_blocks = [block for block in matching if block.key not in known_keys]
        if not lost_blocks:
            owner = "the ledger" if job_id is None else f"job {job_id}"
            raise RebuildError(f"{owner} already has the blocks created at {created_at}")
        _check_one_block_per_account(lost_blocks, created_at)
        is_new = job_id is None
        if job_id is None:
            job_id = _insert_job(connection, created_at, now)
            _insert_items(connection, job_id, lost_blocks)
        else:
            _return_blocks(connection, job_id, lost_blocks)
    return RebuiltJob(job_id=job_id, block_count=len(lost_blocks), is_new=is_new)


def _service_blocks(records: Iterable[Record]) -> list[_Block]:
    """Return the records that the service could have written.

    The service writes a string `createdAt` and a DID as `subject`. Other records are ignored.
    """
    blocks = []
    for record in records:
        created_at = record.value.get("createdAt")
        subject = record.value.get("subject")
        if not isinstance(created_at, str) or not isinstance(subject, str):
            continue
        if DID_PATTERN.fullmatch(subject) is None:
            continue
        blocks.append(_Block(key=record.key, subject_did=subject, created_at=created_at))
    return blocks


def _find_job_id(connection: sqlite3.Connection, created_at: str) -> int | None:
    row = connection.execute(
        "SELECT id FROM jobs WHERE record_created_at = ?", (created_at,)
    ).fetchone()
    if row is None:
        return None
    (job_id,) = row
    return int(job_id)


def _read_known_keys(connection: sqlite3.Connection) -> set[str]:
    """Return the key of every block that the ledger has, or had before a revert deleted it."""
    return {
        key
        for (key,) in connection.execute(
            "SELECT rkey FROM items WHERE operation = 'create' AND rkey IS NOT NULL"
        )
    }


def _check_key_time(key: str, now: datetime) -> None:
    # A key later than now would make the worker's later keys later too, and so end all later jobs.
    if not _is_key_in_the_past(key, now):
        raise RebuildError(
            f"the block {key} was not created by this program, "
            "because its key is not a valid record key"
        )


def _is_key_in_the_past(key: str, now: datetime) -> bool:
    try:
        return read_key_time(key) <= now
    except ValueError:
        return False


def _check_one_block_per_account(blocks: list[_Block], created_at: str) -> None:
    dids: set[str] = set()
    for block in blocks:
        if block.subject_did in dids:
            raise RebuildError(f"two blocks created at {created_at} are for {block.subject_did}")
        dids.add(block.subject_did)


def _insert_job(connection: sqlite3.Connection, created_at: str, now: datetime) -> int:
    # The job's times are now, not the time of its blocks. The worker waits while the clock is
    # behind the newest time in the ledger, so a block time in the future would stop it.
    moment = to_microseconds(now)
    cursor = connection.execute(
        """
        INSERT INTO jobs
            (action, note, record_created_at, status, created_at, started_at, finished_at)
        VALUES (?, 'rebuilt', ?, ?, ?, ?, ?)
        """,
        (JobAction.BLOCK, created_at, JobStatus.COMPLETED, moment, moment, moment),
    )
    assert cursor.lastrowid is not None
    return cursor.lastrowid


def _insert_items(connection: sqlite3.Connection, job_id: int, blocks: list[_Block]) -> None:
    connection.executemany(
        "INSERT INTO items (job_id, operation, subject_did, rkey, status) VALUES (?, ?, ?, ?, ?)",
        [
            (job_id, Operation.CREATE, block.subject_did, block.key, ItemStatus.APPLIED)
            for block in blocks
        ],
    )


def _return_blocks(connection: sqlite3.Connection, job_id: int, blocks: list[_Block]) -> None:
    """Make the items of a known job own these blocks, whatever the job has done with them since.

    After a restore, the worker leaves these accounts out as already blocked. A revert can have
    given them up too, and another revert then deletes the blocks.
    """
    for block in blocks:
        item = connection.execute(
            """
            SELECT id, status FROM items
            WHERE job_id = ? AND subject_did = ? AND operation = 'create'
            """,
            (job_id, block.subject_did),
        ).fetchone()
        if item is None:
            raise RebuildError(f"job {job_id} has no account {block.subject_did}")
        item_id, status = item
        if status in (ItemStatus.APPLIED, ItemStatus.IN_FLIGHT):
            raise RebuildError(f"job {job_id} has another block for {block.subject_did}")
        connection.execute(
            """
            UPDATE items
            SET status = 'applied', rkey = ?, exclusion = NULL, batch_id = NULL, note = NULL,
                error = NULL
            WHERE id = ?
            """,
            (block.key, item_id),
        )
