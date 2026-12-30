"""Compare the ledger with the blocks and follows that the account has now.

There are two ways to do so. `check_accounts` asks only about the accounts that a request needs,
which takes seconds. `reconcile_ledger` lists every block, which takes minutes for tens of
thousands of them. The worker still does that now and then during a long job, because only a
complete listing shows every block that the user has removed.

The worker, the commands, and the user can all change blocks during either. Nothing in the ledger
changes until everything has been read.
"""

import sqlite3
from collections.abc import Callable, Iterable
from collections.abc import Set as AbstractSet
from datetime import datetime
from functools import partial

from bluesky_blocker.clock import to_microseconds
from bluesky_blocker.jobs import AccountLists, apply_new_exclusions
from bluesky_blocker.ledger import transaction
from bluesky_blocker.relationships import read_relationships
from bluesky_blocker.repository import BLOCK_COLLECTION, Record, Repository, retry_read
from bluesky_blocker.ties import save_followers
from bluesky_blocker.xrpc import RejectedError, XrpcClient, XrpcError

_FOLLOW_COLLECTION = "app.bsky.graph.follow"

# Above these numbers, a complete listing is about as fast, even with 80,000 blocks. The second is
# for blocks of the ledger that the lookup did not show, which take a request each.
MAXIMUM_LOOKUP_SIZE = 25_000
MAXIMUM_UNCONFIRMED_BLOCKS = 300


def check_accounts(
    connection: sqlite3.Connection,
    client: XrpcClient,
    repository: Repository,
    dids: AbstractSet[str],
    wait_to_retry: Callable[[XrpcError, int], None],
    on_read: Callable[[int], None] | None = None,
) -> AccountLists:
    """List the follows, find out which of these accounts are blocked, and mark blocks that are gone.

    The follows come from the PDS, because nobody may be blocked whom the user has just followed.
    The blocks come from Bluesky's index. If it does not show a block that the ledger made, the
    PDS decides whether that block is gone.

    `wait_to_retry` and `on_read` work as in `Repository.list_records`. The numbers start again
    for the blocks.

    Raises XrpcError, and changes nothing, if a request keeps failing.
    """
    list_everything = partial(reconcile_ledger, connection, repository, wait_to_retry, on_read)
    if len(dids) > MAXIMUM_LOOKUP_SIZE:
        return list_everything()
    followed_dids = list_followed_dids(repository, wait_to_retry, on_read)
    # Before the lookup, because it misses a block that is written later.
    applied_blocks = {key: did for key, did in _read_applied_blocks(connection) if did in dids}
    try:
        found = read_relationships(client, repository.did, dids, wait_to_retry, on_read)
    except RejectedError:
        # Bluesky's index can refuse a DID that the PDS takes.
        return list_everything()
    found_blocks = found.block_keys
    unconfirmed_blocks = applied_blocks.items() - {(key, did) for did, key in found_blocks.items()}
    if len(unconfirmed_blocks) > MAXIMUM_UNCONFIRMED_BLOCKS:
        return list_everything()
    removed_keys = {
        key
        for key, _ in sorted(unconfirmed_blocks)
        if retry_read(partial(repository.get_record, BLOCK_COLLECTION, key), wait_to_retry) is None
    }
    with transaction(connection):
        _mark_reverted(connection, removed_keys)
        save_followers(connection, dids, found.follower_dids)
    return AccountLists(
        followed_dids=followed_dids,
        block_records={key: did for did, key in found_blocks.items()},
        checked_dids=dids,
    )


def reconcile_ledger(
    connection: sqlite3.Connection,
    repository: Repository,
    wait_to_retry: Callable[[XrpcError, int], None],
    on_page: Callable[[int], None] | None = None,
) -> AccountLists:
    """List all of the account's follows and blocks, and mark the blocks that are gone.

    An item whose block was removed outside the ledger becomes reverted. Pass the result to a
    function that classifies a job. `wait_to_retry` and `on_page` work as in
    `Repository.list_records`, first for the follows and then for the blocks.

    Raises XrpcError, and changes nothing, if a listing fails.
    """
    followed_dids = list_followed_dids(repository, wait_to_retry, on_page)
    # Before the blocks are listed, because the listing misses a block that is written later.
    applied_keys = {key for key, _ in _read_applied_blocks(connection)}
    blocks = repository.list_records(BLOCK_COLLECTION, wait_to_retry, on_page)
    with transaction(connection):
        _mark_reverted(connection, applied_keys - {block.key for block in blocks})
    return AccountLists(
        followed_dids=followed_dids,
        block_records=_map_subjects(blocks),
    )


def list_followed_dids(
    repository: Repository,
    wait_to_retry: Callable[[XrpcError, int], None],
    on_page: Callable[[int], None] | None = None,
) -> frozenset[str]:
    """List the accounts that the user follows. This is much faster than listing the blocks.

    Raises XrpcError if the listing fails.
    """
    follows = repository.list_records(_FOLLOW_COLLECTION, wait_to_retry, on_page)
    return frozenset(_map_subjects(follows).values())


def reconcile_started_jobs(
    connection: sqlite3.Connection,
    repository: Repository,
    now: datetime,
    wait_to_retry: Callable[[XrpcError, int], None],
    on_page: Callable[[int], None] | None = None,
) -> AccountLists:
    """Reconcile the ledger, and leave out more accounts of every block job started before.

    Only the worker calls this. It records the current time as the start of the listing, to
    show when the next one is due. A command must not do so, because it classifies only one
    job. While a batch is in flight, the time stays as it was, because the listing leaves out
    none of its accounts, and the batch must not be sent again as if it did.

    Return the lists, for the tasks that wait.

    Raises XrpcError, and changes nothing, if a listing fails.
    """
    lists = reconcile_ledger(connection, repository, wait_to_retry, on_page)
    _apply_to_started_jobs(connection, lists, now)
    return lists


def check_started_jobs(
    connection: sqlite3.Connection,
    client: XrpcClient,
    repository: Repository,
    dids: AbstractSet[str],
    now: datetime,
    wait_to_retry: Callable[[XrpcError, int], None],
    on_read: Callable[[int], None] | None = None,
) -> AccountLists:
    """Do the same as `reconcile_started_jobs`, but with `check_accounts`.

    This checks the given accounts, and those that an active job has yet to block. So no active job
    needs a listing soon, unless a command has started one in the meantime.

    Raises XrpcError, and changes nothing, if a request keeps failing.
    """
    lists = check_accounts(
        connection,
        client,
        repository,
        dids | _read_waiting_dids(connection),
        wait_to_retry,
        on_read,
    )
    _apply_to_started_jobs(connection, lists, now)
    return lists


def _apply_to_started_jobs(
    connection: sqlite3.Connection, lists: AccountLists, now: datetime
) -> None:
    with transaction(connection):
        apply_new_exclusions(connection, lists, listing_began_at=now)
        if not (lists.checked_dids is None or _read_waiting_dids(connection) <= lists.checked_dids):
            return
        connection.execute(
            """
            UPDATE ledger_meta SET listed_at = ? WHERE NOT EXISTS (
                SELECT 1 FROM jobs JOIN items ON items.job_id = jobs.id
                WHERE items.status = 'in_flight'
            )
            """,
            (to_microseconds(now),),
        )


def _read_waiting_dids(connection: sqlite3.Connection) -> AbstractSet[str]:
    """Return the accounts that the active jobs have yet to block."""
    rows = connection.execute(
        """
        SELECT items.subject_did FROM items JOIN jobs ON jobs.id = items.job_id
        WHERE items.status = 'pending' AND items.operation = 'create'
            AND jobs.status IN ('queued', 'running')
        """
    )
    return {did for (did,) in rows}


def _read_applied_blocks(connection: sqlite3.Connection) -> list[tuple[str, str]]:
    """Return the key and the account of every block that the ledger has made."""
    return connection.execute(
        "SELECT rkey, subject_did FROM items WHERE operation = 'create' AND status = 'applied'"
    ).fetchall()


def _mark_reverted(connection: sqlite3.Connection, removed_keys: Iterable[str]) -> None:
    """Mark the items that own these records, unless they have changed since."""
    connection.executemany(
        """
        UPDATE items SET status = 'reverted', note = 'unblocked externally'
        WHERE rkey = ? AND operation = 'create' AND status = 'applied'
        """,
        ((key,) for key in removed_keys),
    )


def _map_subjects(records: Iterable[Record]) -> dict[str, str]:
    """Map the key of each record to the account it names, without records that name none."""
    subjects = {record.key: record.value.get("subject") for record in records}
    return {key: did for key, did in subjects.items() if isinstance(did, str)}
