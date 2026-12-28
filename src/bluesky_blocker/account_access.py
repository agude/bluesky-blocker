"""Read the ledger's account, for the commands that preview or report on it.

This module makes no writes to Bluesky. The worker has its own sign-in and its own listing.
"""

import sqlite3
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import TypeVar

from bluesky_blocker.account_lists import reconcile_ledger
from bluesky_blocker.candidates import CandidatesError
from bluesky_blocker.clock import Clock
from bluesky_blocker.config import Settings
from bluesky_blocker.identity import IdentityError, find_pds, resolve_handle
from bluesky_blocker.jobs import AccountLists, NamedAccount
from bluesky_blocker.ledger import bind_owner
from bluesky_blocker.repository import (
    BLOCK_COLLECTION,
    MAXIMUM_PAGE_FAILURES,
    Record,
    Repository,
)
from bluesky_blocker.retry import choose_retry_delay
from bluesky_blocker.xrpc import RateLimitedError, XrpcClient, XrpcError

# Progress is shown each time the count passes another multiple of this many records.
_PROGRESS_INTERVAL = 1_000

_T = TypeVar("_T")


@dataclass(frozen=True, kw_only=True)
class CurrentLists:
    """The follows and blocks of the account, and the time when the listing began."""

    lists: AccountLists
    began_at: datetime


class AccountAccess:
    """Read the account of the ledger. Failed lookups and pages are tried again."""

    def __init__(
        self,
        connection: sqlite3.Connection,
        settings: Settings,
        client: XrpcClient,
        clock: Clock,
        show: Callable[[str], None],
    ) -> None:
        self._connection = connection
        self._settings = settings
        self._client = client
        self._clock = clock
        self._show = show
        self._listed_count = 0

    def resolve_accounts(self, entries: Sequence[str]) -> list[NamedAccount]:
        """Resolve each entry to a DID, and keep the order of the entries.

        An entry with a colon is a DID. Any other entry is a handle, and its DID is None if
        nobody has the handle. Raises CandidatesError if two entries are the same account.
        """
        accounts: list[NamedAccount] = []
        entry_by_did: dict[str, str] = {}
        for entry in entries:
            account = self._resolve_entry(entry)
            did = account.did
            if did is not None:
                if did in entry_by_did:
                    raise CandidatesError(f"{entry} is the same account as {entry_by_did[did]}")
                entry_by_did[did] = entry
            accounts.append(account)
        return accounts

    def list_current(self) -> CurrentLists:
        """List the follows and blocks of the ledger's account, and mark the blocks that are gone.

        Raises IdentityError if the handle has no account, LedgerError if the ledger belongs to
        another account, RateLimitedError at once, and XrpcError if a listing keeps failing.
        """
        repository, began_at = self._find_repository()
        lists = reconcile_ledger(
            self._connection, repository, self._wait_to_retry, self._show_progress
        )
        return CurrentLists(lists=lists, began_at=began_at)

    def list_blocks(self) -> list[Record]:
        """List every block record of the ledger's account, with the same errors as `list_current`.

        Unlike `list_current`, this changes no job, so it works when the ledger has lost its jobs.
        """
        repository, _began_at = self._find_repository()
        return repository.list_records(BLOCK_COLLECTION, self._wait_to_retry, self._show_progress)

    def _find_repository(self) -> tuple[Repository, datetime]:
        """Return the repository of the ledger's account, and the time before its first request."""
        handle = self._settings.handle
        did = self._retry_lookup(lambda: resolve_handle(self._client, handle))
        if did is None:
            raise IdentityError(f"no account has the handle {handle}")
        bind_owner(self._connection, did)

        pds = self._retry_lookup(lambda: find_pds(self._client, did))
        # Read the time before the first request. A record written during the listing may be
        # missed, so the time must not be later than the listing.
        began_at = self._clock.now()
        return Repository(self._client, pds, did), began_at

    def _resolve_entry(self, entry: str) -> NamedAccount:
        if ":" in entry:
            return NamedAccount(did=entry)
        did = self._retry_lookup(lambda: resolve_handle(self._client, entry))
        return NamedAccount(did=did, handle=entry)

    def _retry_lookup(self, lookup: Callable[[], _T]) -> _T:
        """Call a lookup again after each XrpcError, and raise the error at the listing's limit."""
        failure_count = 0
        while True:
            try:
                return lookup()
            except XrpcError as error:
                failure_count += 1
                if failure_count == MAXIMUM_PAGE_FAILURES:
                    raise
                self._wait_to_retry(error, failure_count)

    def _wait_to_retry(self, error: XrpcError, failure_count: int) -> None:
        # A rate limit can last an hour, so it ends the command rather than a wait.
        if isinstance(error, RateLimitedError):
            raise error
        delay = choose_retry_delay(failure_count)
        self._show(f"{error}. Trying again in {delay.total_seconds():.0f} seconds")
        self._clock.sleep(delay.total_seconds())

    def _show_progress(self, count: int) -> None:
        # The count starts again for the blocks. A page can be short, so a count can skip the
        # multiple itself.
        if count // _PROGRESS_INTERVAL > self._listed_count // _PROGRESS_INTERVAL:
            self._show(f"Listed {count:,} records")
        self._listed_count = count
