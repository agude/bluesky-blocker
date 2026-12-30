"""Read the ledger's account, for the commands that preview or report on it.

This module makes no writes to Bluesky. The worker has its own sign-in and its own listing.
"""

import sqlite3
from collections.abc import Callable, Sequence
from collections.abc import Set as AbstractSet
from datetime import datetime

from bluesky_blocker.account_lists import check_accounts
from bluesky_blocker.candidates import SourceKind
from bluesky_blocker.clock import Clock
from bluesky_blocker.collection import CollectedPage, Page, collect_accounts
from bluesky_blocker.identity import find_pds, resolve_handles
from bluesky_blocker.ledger import read_owner
from bluesky_blocker.oauth import NotSignedInError
from bluesky_blocker.operations import CurrentLists
from bluesky_blocker.repository import (
    BLOCK_COLLECTION,
    Record,
    Repository,
    retry_read,
)
from bluesky_blocker.retry import choose_retry_delay
from bluesky_blocker.xrpc import RateLimitedError, XrpcClient, XrpcError

# Progress is shown each time the count passes another multiple of this number.
_PROGRESS_INTERVAL = 1_000


class AccountAccess:
    """Read the account of the ledger. Failed lookups and pages are tried again."""

    def __init__(
        self,
        connection: sqlite3.Connection,
        client: XrpcClient,
        clock: Clock,
        show: Callable[[str], None],
    ) -> None:
        self._connection = connection
        self._client = client
        self._clock = clock
        self._show = show
        self._last_count = 0

    def find_dids(self, handles: Sequence[str]) -> dict[str, str | None]:
        """Return the DID of each handle, or None if nobody has the handle."""
        return resolve_handles(self._client, handles, self._wait_to_retry)

    def collect(
        self, page: Page, kinds: AbstractSet[SourceKind], maximum_count: int
    ) -> CollectedPage:
        """Read the accounts that a page leads to, with the errors of `collect_accounts`."""
        return collect_accounts(
            self._client,
            page,
            kinds,
            maximum_count=maximum_count,
            wait_to_retry=self._wait_to_retry,
            on_read=self._show_accounts,
        )

    def read_current(self, dids: AbstractSet[str]) -> CurrentLists:
        """Read whom the ledger's account follows, and which of these accounts it blocks.

        This marks those of the ledger's blocks of these accounts that are gone.

        Raises NotSignedInError before the first sign-in, IdentityError if the account has no
        PDS, RateLimitedError at once, and XrpcError if a request keeps failing.
        """
        repository, began_at = self._find_repository()
        lists = check_accounts(
            self._connection,
            self._client,
            repository,
            dids,
            self._wait_to_retry,
            self._show_records,
        )
        return CurrentLists(lists=lists, began_at=began_at)

    def list_blocks(self) -> list[Record]:
        """List every block record of the ledger's account, with the same errors as `read_current`.

        Unlike `read_current`, this changes no job, so it works when the ledger has lost its jobs.
        """
        repository, _began_at = self._find_repository()
        return repository.list_records(BLOCK_COLLECTION, self._wait_to_retry, self._show_records)

    def _find_repository(self) -> tuple[Repository, datetime]:
        """Return the repository of the ledger's account, and the time before its first request."""
        did = read_owner(self._connection)
        if did is None:
            raise NotSignedInError(
                "the ledger has no account yet. Run `bluesky-blocker sign-in HANDLE` first"
            )
        pds = retry_read(lambda: find_pds(self._client, did), self._wait_to_retry)
        # Read the time before the first request. A record written during the listing may be
        # missed, so the time must not be later than the listing.
        began_at = self._clock.now()
        return Repository(self._client, pds, did), began_at

    def _wait_to_retry(self, error: XrpcError, failure_count: int) -> None:
        # A rate limit can last an hour, so it ends the command rather than a wait.
        if isinstance(error, RateLimitedError):
            raise error
        delay = choose_retry_delay(failure_count)
        self._show(f"{error}. Trying again in {delay.total_seconds():.0f} seconds")
        self._clock.sleep(delay.total_seconds())

    def _show_records(self, count: int) -> None:
        self._show_progress(f"Read {count:,} records", count)

    def _show_accounts(self, count: int) -> None:
        self._show_progress(f"Collected {count:,} accounts", count)

    def _show_progress(self, message: str, count: int) -> None:
        # The count starts again for each list. A page can be short, so a count can skip the
        # multiple itself.
        if count // _PROGRESS_INTERVAL > self._last_count // _PROGRESS_INTERVAL:
            self._show(message)
        self._last_count = count
