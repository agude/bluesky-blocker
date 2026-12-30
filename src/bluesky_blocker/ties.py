"""Find out whom the user may know, to point them out before they are blocked.

An account has a direct tie if it follows the user, or if the user has liked, reposted, quoted, or
answered its posts. It is in the user's circle if several of the accounts that the user follows also
follow it. A tie never decides whether an account is blocked.

All of it is public. The worker reads it in single requests while it has nothing else to do, and
the first reading takes thousands of them.
"""

import sqlite3
from collections import Counter
from collections.abc import Callable, Collection, Generator, Iterable, Mapping
from collections.abc import Set as AbstractSet
from datetime import datetime, timedelta
from functools import partial
from typing import Any

from bluesky_blocker.clock import Clock, from_microseconds, to_microseconds
from bluesky_blocker.did import DID_PATTERN
from bluesky_blocker.ledger import TieSource, transaction
from bluesky_blocker.repository import Record, Repository
from bluesky_blocker.xrpc import RejectedError, UncertainError, XrpcClient

# With fewer, popular accounts and mere coincidences would hide the people that matter.
MINIMUM_SHARED_FOLLOWS = 5

_APP_VIEW = "https://public.api.bsky.app"
_FOLLOW_COLLECTION = "app.bsky.graph.follow"
_POST_COLLECTION = "app.bsky.feed.post"
# The most that the API allows.
_PAGE_SIZE = 100
# An account that follows more than this many pages of others says little about any of them.
_MAXIMUM_PAGES = 50
_MAXIMUM_FOLLOWER_PAGES = 1_000

_COLLECTIONS = {
    TieSource.LIKES: "app.bsky.feed.like",
    TieSource.REPOSTS: "app.bsky.feed.repost",
    TieSource.POSTS: _POST_COLLECTION,
}
# How long each reading is good for. After the first one, only new likes, reposts, and posts are
# read, which takes one request for each kind.
_LIFETIMES = {
    TieSource.LIKES: timedelta(minutes=15),
    TieSource.REPOSTS: timedelta(minutes=15),
    TieSource.POSTS: timedelta(minutes=15),
    TieSource.FOLLOWERS: timedelta(days=1),
    TieSource.CIRCLE: timedelta(days=7),
}
_COUNT_COLUMNS = ("likes", "reposts", "replies", "quotes")

# A reading yields each request, and gets its result back.
_Reading = Generator[Callable[[], Any], Any, None]


class TieReader:
    """Reads the ties of the ledger's account, one request at a time.

    A reading that a restart interrupts begins again.
    """

    def __init__(
        self,
        connection: sqlite3.Connection,
        client: XrpcClient,
        repository: Repository,
        clock: Clock,
    ) -> None:
        self._connection = connection
        self._client = client
        self._repository = repository
        self._clock = clock
        self._reading: _Reading | None = None
        self._request: Callable[[], Any] | None = None
        # The source to read next, and when.
        self._next: tuple[TieSource, datetime] | None = None

    def find_next_time(self) -> datetime:
        """Return when `step` has something to do. That can be in the past."""
        if self._next is None:
            self._next = self._find_next_source()
        return self._next[1]

    def step(self) -> None:
        """Send one request, and save what was read after the last one of a reading.

        Raises XrpcError if the request failed. The next step then sends it again. Raises
        sqlite3.OperationalError if the ledger could not be changed. The reading then begins again.
        """
        if self._reading is None or self._request is None:
            source, _ = self._next or self._find_next_source()
            self._reading = self._read(source)
            self._request = next(self._reading)
        result = self._request()
        request = None
        try:
            request = self._reading.send(result)
        except StopIteration:
            pass
        finally:
            # After any end, the next step chooses again what to read.
            self._request = request
            if request is None:
                self._reading = self._next = None

    def _find_next_source(self) -> tuple[TieSource, datetime]:
        read_times = dict(self._connection.execute("SELECT name, read_at FROM tie_sources"))
        due_times = {
            source: (
                datetime.min.replace(tzinfo=self._clock.now().tzinfo)
                if source not in read_times
                else from_microseconds(read_times[source]) + lifetime
            )
            for source, lifetime in _LIFETIMES.items()
        }
        source = min(due_times, key=lambda name: due_times[name])
        return source, due_times[source]

    def _read(self, source: TieSource) -> _Reading:
        match source:
            case TieSource.FOLLOWERS:
                yield from self._read_followers()
            case TieSource.CIRCLE:
                yield from self._read_circle()
            case _:
                yield from self._read_activity(source)

    def _read_activity(self, source: TieSource) -> _Reading:
        """Count the likes, reposts, or posts that are newer than the last reading.

        One that the user has taken back since still counts.
        """
        row = self._connection.execute(
            "SELECT newest_key FROM tie_sources WHERE name = ?", (source,)
        ).fetchone()
        last_key = "" if row is None or row[0] is None else row[0]
        newest_key: str | None = last_key or None
        counts: dict[str, Counter[str]] = {column: Counter() for column in _COUNT_COLUMNS}
        cursor: str | None = None
        last_records: list[Record] = []
        while True:
            page, cursor = yield partial(
                self._repository.read_page, _COLLECTIONS[source], cursor, last_records
            )
            new_records = [record for record in page if record.key > last_key]
            if new_records and not last_records:
                newest_key = new_records[0].key
            for record in new_records:
                for column, did in _find_people(source, record.value):
                    counts[column][did] += 1
            if len(new_records) < len(page) or not page:
                break
            last_records = page[-1:]
        with transaction(self._connection):
            for column, count_by_did in counts.items():
                self._add(column, count_by_did)
            self._finish(source, newest_key)

    def _read_followers(self) -> _Reading:
        followers: set[str] = set()
        cursor: str | None = None
        for _ in range(_MAXIMUM_FOLLOWER_PAGES):
            dids, cursor = yield partial(
                self._read_people, "getFollowers", "followers", self._repository.did, cursor
            )
            followers |= dids
            if cursor is None:
                break
        with transaction(self._connection):
            # This list lacks accounts that Bluesky hides, so it cannot show who has left. The check
            # of a search does that.
            self._connection.executemany(
                """
                INSERT INTO ties (did, follows_user) VALUES (?, 1)
                ON CONFLICT (did) DO UPDATE SET follows_user = 1
                """,
                ((did,) for did in sorted(followers - {self._repository.did})),
            )
            self._finish(TieSource.FOLLOWERS)

    def _read_circle(self) -> _Reading:
        followed_dids: set[str] = set()
        follow_cursor: str | None = None
        last_records: list[Record] = []
        while True:
            page, follow_cursor = yield partial(
                self._repository.read_page, _FOLLOW_COLLECTION, follow_cursor, last_records
            )
            if not page:
                break
            followed_dids |= {did for it in page if isinstance(did := it.value.get("subject"), str)}
            last_records = page[-1:]

        counts: Counter[str] = Counter()
        for followed_did in sorted(followed_dids):
            circle: set[str] = set()
            cursor: str | None = None
            for _ in range(_MAXIMUM_PAGES):
                dids, cursor = yield partial(
                    self._read_people, "getFollows", "follows", followed_did, cursor
                )
                circle |= dids
                if cursor is None:
                    break
            counts.update(circle)
        shared_follows = {
            it: count for it, count in counts.items() if count >= MINIMUM_SHARED_FOLLOWS
        }
        with transaction(self._connection):
            self._connection.execute("UPDATE ties SET shared_follows = 0 WHERE shared_follows > 0")
            self._add("shared_follows", shared_follows)
            self._connection.execute(
                """
                DELETE FROM ties
                WHERE follows_user + likes + reposts + replies + quotes + shared_follows = 0
                """
            )
            self._finish(TieSource.CIRCLE)

    def _read_people(
        self, method: str, member: str, did: str, cursor: str | None
    ) -> tuple[set[str], str | None]:
        """Return a part of the followers or the follows of an account, and the next cursor."""
        parameters: dict[str, str | int] = {"actor": did, "limit": _PAGE_SIZE}
        if cursor is not None:
            parameters["cursor"] = cursor
        name = f"app.bsky.graph.{method}"
        try:
            result = self._client.query(_APP_VIEW, name, parameters)
        except RejectedError as error:
            if error.name != "InvalidRequest":
                raise
            # The account is suspended or gone.
            return set(), None
        people, next_cursor = result.body.get(member), result.body.get("cursor")
        if not isinstance(people, list) or not all(isinstance(person, dict) for person in people):
            raise UncertainError(f"{name}: the response has no list of {member}", result.limit)
        # Otherwise, the reading would never end.
        if next_cursor == cursor or not isinstance(next_cursor, str):
            next_cursor = None
        dids = {person.get("did") for person in people}
        return {did for did in dids if _is_did(did)}, next_cursor or None

    def _add(self, column: str, count_by_did: Mapping[str, int]) -> None:
        """Add to one of the numbers of these accounts, but never for the user."""
        self._connection.executemany(
            f"""
            INSERT INTO ties (did, {column}) VALUES (?, ?)
            ON CONFLICT (did) DO UPDATE SET {column} = {column} + excluded.{column}
            """,
            (
                (did, count)
                for did, count in sorted(count_by_did.items())
                if did != self._repository.did
            ),
        )

    def _finish(self, source: TieSource, newest_key: str | None = None) -> None:
        """Save when a reading ended. A long one is then not due again at once."""
        self._connection.execute(
            """
            INSERT INTO tie_sources (name, newest_key, read_at) VALUES (?, ?, ?)
            ON CONFLICT (name) DO UPDATE SET
                newest_key = excluded.newest_key, read_at = excluded.read_at
            """,
            (source, newest_key, to_microseconds(self._clock.now())),
        )


def save_followers(
    connection: sqlite3.Connection, checked_dids: Collection[str], follower_dids: AbstractSet[str]
) -> None:
    """Save which of the checked accounts follow the user now. Call this in a transaction."""
    connection.executemany(
        """
        INSERT INTO ties (did, follows_user) VALUES (?, 1)
        ON CONFLICT (did) DO UPDATE SET follows_user = 1 WHERE follows_user = 0
        """,
        ((did,) for did in sorted(follower_dids)),
    )
    connection.executemany(
        "UPDATE ties SET follows_user = 0 WHERE did = ? AND follows_user = 1",
        ((did,) for did in checked_dids if did not in follower_dids),
    )


def are_ties_complete(connection: sqlite3.Connection) -> bool:
    """Say whether every kind of tie has been read at least once."""
    names = {name for (name,) in connection.execute("SELECT name FROM tie_sources")}
    return names >= set(TieSource)


def _find_people(source: TieSource, value: Mapping[str, Any]) -> Iterable[tuple[str, str]]:
    """Return the authors whose posts a record likes, reposts, answers, or quotes.

    Each comes with the column that counts it.
    """
    uris: dict[str, object] = {}
    if source == TieSource.POSTS:
        uris["replies"] = _follow_path(value, "reply", "parent", "uri")
        # The second form is that of a quote with pictures.
        uris["quotes"] = _follow_path(value, "embed", "record", "uri") or _follow_path(
            value, "embed", "record", "record", "uri"
        )
    else:
        uris[source.value] = _follow_path(value, "subject", "uri")
    for column, uri in uris.items():
        # A like can also be for a feed or a labeler, which says nothing about a person.
        did, _, rest = str(uri).removeprefix("at://").partition("/")
        if _is_did(did) and rest.startswith(f"{_POST_COLLECTION}/"):
            yield column, did


def _follow_path(value: object, *names: str) -> object:
    for name in names:
        value = value.get(name) if isinstance(value, dict) else None
    return value


def _is_did(value: object) -> bool:
    return isinstance(value, str) and DID_PATTERN.fullmatch(value) is not None
