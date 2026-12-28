"""Read the records in one account's repository.

Reads need no sign-in. Each request sees the records that exist at that moment. A listing
takes many requests, so it can miss a record written after it began, and it can include one
that has been deleted since.
"""

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from bluesky_blocker.xrpc import RejectedError, UncertainError, XrpcClient

# The most that the PDS allows.
_PAGE_SIZE = 100


@dataclass(frozen=True, kw_only=True)
class Record:
    """A record, and its key within its collection."""

    key: str
    value: dict[str, Any]


class Repository:
    """The records of one account, on the PDS with this https origin.

    Every failure raises a subclass of XrpcError. A response that is not in the expected form
    raises UncertainError, because it proves nothing about the records.
    """

    def __init__(self, client: XrpcClient, pds: str, did: str) -> None:
        self._client = client
        self._pds = pds
        self._did = did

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
        self, collection: str, on_page: Callable[[int], None] | None = None
    ) -> list[Record]:
        """Return every record in a collection, newest first.

        After each page that has records, `on_page` receives the number of records so far. If
        a request fails or `on_page` raises, the listing stops and returns nothing.
        """
        method = "com.atproto.repo.listRecords"
        parameters: dict[str, str | int] = {
            "repo": self._did,
            "collection": collection,
            "limit": _PAGE_SIZE,
        }
        records: list[Record] = []
        while True:
            result = self._client.query(self._pds, method, parameters)
            try:
                page = self._parse_page(result.body, collection)
                if records and page and page[0].key >= records[-1].key:
                    raise ValueError("the page repeats earlier records")
            except ValueError as error:
                raise UncertainError(f"{method}: {error}", result.limit) from error
            # Neither a short page nor a cursor shows whether more records follow.
            if not page:
                return records
            records += page
            parameters["cursor"] = result.body["cursor"]
            if on_page is not None:
                on_page(len(records))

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
