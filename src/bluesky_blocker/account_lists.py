"""Compare the ledger with the blocks and follows that the account has now.

A listing takes minutes, and the worker, the commands, and the user can all change blocks
while it runs. Nothing in the ledger changes until every page has been read.
"""

import sqlite3
from collections.abc import Callable, Iterable
from collections.abc import Set as AbstractSet
from datetime import datetime

from bluesky_blocker.clock import to_microseconds
from bluesky_blocker.jobs import AccountLists, apply_new_exclusions
from bluesky_blocker.ledger import transaction
from bluesky_blocker.repository import BLOCK_COLLECTION, Record, Repository
from bluesky_blocker.xrpc import XrpcError

_FOLLOW_COLLECTION = "app.bsky.graph.follow"


def reconcile_ledger(
    connection: sqlite3.Connection,
    repository: Repository,
    wait_to_retry: Callable[[XrpcError, int], None],
    on_page: Callable[[int], None] | None = None,
) -> AccountLists:
    """List the account's follows and blocks, and mark the blocks that are gone.

    An item whose block was removed outside the ledger becomes reverted. Pass the result to a
    function that classifies a job. `wait_to_retry` and `on_page` work as in
    `Repository.list_records`, first for the follows and then for the blocks.

    Raises XrpcError, and changes nothing, if a listing fails.
    """
    followed_dids = list_followed_dids(repository, wait_to_retry, on_page)
    # Before the blocks are listed, because the listing misses a block that is written later.
    applied_keys = _read_applied_keys(connection)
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
    with transaction(connection):
        apply_new_exclusions(connection, lists, listing_began_at=now)
        connection.execute(
            """
            UPDATE ledger_meta SET listed_at = ? WHERE NOT EXISTS (
                SELECT 1 FROM jobs JOIN items ON items.job_id = jobs.id
                WHERE items.status = 'in_flight'
            )
            """,
            (to_microseconds(now),),
        )
    return lists


def _read_applied_keys(connection: sqlite3.Connection) -> AbstractSet[str]:
    rows = connection.execute(
        "SELECT rkey FROM items WHERE operation = 'create' AND status = 'applied'"
    )
    return {key for (key,) in rows}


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
