"""Read and write the records in one account's repository.

Reads need no sign-in, but writes need an access token. Each request sees the records that
exist at that moment. A listing takes many requests, so it can miss a record written after it
began, and it can include one that has been deleted since.
"""

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from functools import partial
from itertools import pairwise
from typing import Any, TypeVar

from bluesky_blocker.limits import LimitHeaders
from bluesky_blocker.xrpc import (
    AccessToken,
    RejectedError,
    UncertainError,
    XrpcClient,
    XrpcError,
)

BLOCK_COLLECTION = "app.bsky.graph.block"

# This many failures in a row on the same page end a listing.
MAXIMUM_PAGE_FAILURES = 5

# The most that the PDS allows.
_PAGE_SIZE = 100

_T = TypeVar("_T")


@dataclass(frozen=True, kw_only=True)
class Record:
    """A record, and its key within its collection."""

    key: str
    value: dict[str, Any]


@dataclass(frozen=True, kw_only=True)
class BlockCreate:
    """A block record to add. `created_at` is the exact text of its `createdAt`."""

    key: str
    subject_did: str
    created_at: str


@dataclass(frozen=True, kw_only=True)
class BlockDelete:
    """The key of a block record to remove."""

    key: str


class Repository:
    """The records of one account, on the PDS with this https origin.

    Every failure raises a subclass of XrpcError. A response that is not in the expected form
    raises UncertainError, because it proves nothing about the records.
    """

    def __init__(self, client: XrpcClient, pds: str, did: str) -> None:
        self._client = client
        self._pds = pds
        self._did = did

    @property
    def did(self) -> str:
        """The account that the repository belongs to."""
        return self._did

    def get_record(self, collection: str, key: str) -> Record | None:
        """Return a record, or None if the PDS reports that it does not exist."""
        method = "com.atproto.repo.getRecord"
        try:
            result = self._client.query(
                self._pds, method, {"repo": self._did, "collection": collection, "rkey": key}
            )
        except RejectedError as error:
            if error.name == "RecordNotFound":
                return None
            raise
        try:
            record = self._parse_record(result.body, collection)
            if record.key != key:
                raise ValueError("the record has another key")
        except ValueError as error:
            raise UncertainError(f"{method}: {error}", result.limit) from error
        return record

    def list_records(
        self,
        collection: str,
        wait_to_retry: Callable[[XrpcError, int], None],
        on_page: Callable[[int], None] | None = None,
    ) -> list[Record]:
        """Return every record in a collection, newest first.

        After a failed page, `wait_to_retry` receives the error and the number of failures in a
        row. It waits, and then the same page is read again. The listing ends and returns
        nothing if a page fails `MAXIMUM_PAGE_FAILURES` times in a row, or if `wait_to_retry`
        raises the error to give up earlier.

        After each page that has records, `on_page` receives the number of records so far. It
        can raise to end the listing.
        """
        records: list[Record] = []
        cursor: str | None = None
        while True:
            page, cursor = retry_read(
                partial(self.read_page, collection, cursor, records[-1:]), wait_to_retry
            )
            # Neither a short page nor a cursor shows whether more records follow.
            if not page:
                return records
            records += page
            if on_page is not None:
                on_page(len(records))

    def apply_writes(
        self, writes: Sequence[BlockCreate | BlockDelete], token: AccessToken
    ) -> LimitHeaders | None:
        """Carry out a whole batch of at most 200 writes, or none of it.

        Return the rate limit that came with the response. Raises UncertainError if a
        successful response does not have the result of each write, in the order sent.
        """
        method = "com.atproto.repo.applyWrites"
        body = {"repo": self._did, "writes": [_describe_write(write) for write in writes]}
        result = self._client.call_procedure(self._pds, method, body=body, token=token)
        results = result.body.get("results")
        if (
            not isinstance(results, list)
            or len(results) != len(writes)
            or not all(map(self._is_result_of, results, writes))
        ):
            raise UncertainError(
                f"{method}: the response does not match the writes sent", result.limit
            )
        return result.limit

    def _is_result_of(self, result: object, write: BlockCreate | BlockDelete) -> bool:
        """Check for the URI of a created record. The result of a delete has none."""
        if not isinstance(result, dict):
            return False
        is_create = isinstance(write, BlockCreate)
        uri = f"at://{self._did}/{BLOCK_COLLECTION}/{write.key}" if is_create else None
        return bool(result.get("uri") == uri)

    def read_page(
        self, collection: str, cursor: str | None, last_records: list[Record]
    ) -> tuple[list[Record], str | None]:
        """Return the page that begins after a cursor, and the cursor for the next one.

        `last_records` has the last record before the page, or none for the first page. An empty
        page is the end.
        """
        method = "com.atproto.repo.listRecords"
        parameters: dict[str, str | int] = {
            "repo": self._did,
            "collection": collection,
            "limit": _PAGE_SIZE,
        }
        if cursor is not None:
            parameters["cursor"] = cursor
        result = self._client.query(self._pds, method, parameters)
        try:
            page = self._parse_page(result.body, collection)
            # Keys that only ever decrease also prove that the listing ends.
            if any(newer.key <= older.key for newer, older in pairwise(last_records + page)):
                raise ValueError("the page repeats records or has them out of order")
        except ValueError as error:
            raise UncertainError(f"{method}: {error}", result.limit) from error
        return page, result.body.get("cursor")

    def _parse_page(self, body: dict[str, Any], collection: str) -> list[Record]:
        """Read the records of a page, and check that only an empty page has no cursor."""
        items = body.get("records")
        if not isinstance(items, list):
            raise ValueError("the page has no list of records")
        cursor = body.get("cursor")
        if items and not isinstance(cursor, str):
            raise ValueError("the page has records but no cursor")
        if not items and cursor is not None:
            raise ValueError("the page is empty but has a cursor")
        return [self._parse_record(item, collection) for item in items]

    def _parse_record(self, item: object, collection: str) -> Record:
        if not isinstance(item, dict) or not isinstance(item.get("value"), dict):
            raise ValueError("a record has no value")
        parent, _, key = str(item.get("uri")).rpartition("/")
        if parent != f"at://{self._did}/{collection}" or not key:
            raise ValueError("a record is not in the requested collection")
        return Record(key=key, value=item["value"])


def retry_read(read: Callable[[], _T], wait_to_retry: Callable[[XrpcError, int], None]) -> _T:
    """Read again after each failure, up to `MAXIMUM_PAGE_FAILURES` times in all.

    `wait_to_retry` receives the error and the number of failures so far. It waits, or raises
    the error to give up earlier.
    """
    failure_count = 0
    while True:
        try:
            return read()
        except XrpcError as error:
            failure_count += 1
            if failure_count == MAXIMUM_PAGE_FAILURES:
                raise
            wait_to_retry(error, failure_count)


def _describe_write(write: BlockCreate | BlockDelete) -> dict[str, object]:
    """Return one write in the form that applyWrites takes."""
    if isinstance(write, BlockDelete):
        return {
            "$type": "com.atproto.repo.applyWrites#delete",
            "collection": BLOCK_COLLECTION,
            "rkey": write.key,
        }
    return {
        "$type": "com.atproto.repo.applyWrites#create",
        "collection": BLOCK_COLLECTION,
        "rkey": write.key,
        "value": {
            "$type": BLOCK_COLLECTION,
            "subject": write.subject_did,
            "createdAt": write.created_at,
        },
    }
