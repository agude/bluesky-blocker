"""Ask Bluesky's public API which of some accounts the user blocks, and which follow the user.

This takes one request for 30 accounts, however many blocks the user has. A listing of all blocks
takes one request for 100 of them.

The answer comes from Bluesky's index, which can be seconds behind the account's PDS, and has only
one of several blocks of the same account. So it proves that a block existed a moment ago, but not
that a block is gone.
"""

from collections.abc import Callable, Collection, Mapping, Sequence
from collections.abc import Set as AbstractSet
from dataclasses import dataclass
from functools import partial
from typing import Any

from bluesky_blocker.repository import BLOCK_COLLECTION, retry_read
from bluesky_blocker.xrpc import UncertainError, XrpcClient, XrpcError

_APP_VIEW = "https://public.api.bsky.app"
_METHOD = "app.bsky.graph.getRelationships"
# The most that the API takes.
_MAXIMUM_COUNT = 30


@dataclass(frozen=True, kw_only=True)
class Relationships:
    """The key of the user's block record for each account that has one, and who follows the user."""

    block_keys: Mapping[str, str]
    follower_dids: AbstractSet[str]


def read_relationships(
    client: XrpcClient,
    owner_did: str,
    dids: Collection[str],
    wait_to_retry: Callable[[XrpcError, int], None],
    on_read: Callable[[int], None] | None = None,
) -> Relationships:
    """Return what is between the user and each of these accounts.

    `wait_to_retry` works as in `Repository.list_records`, for each request. After each request,
    `on_read` receives the number of accounts so far. It can raise to end the reading.

    Raises XrpcError if Bluesky keeps failing.
    """
    keys: dict[str, str] = {}
    follower_dids: set[str] = set()
    # In order, so that the same accounts always lead to the same requests.
    ordered_dids = sorted(dids)
    for start in range(0, len(ordered_dids), _MAXIMUM_COUNT):
        part = ordered_dids[start : start + _MAXIMUM_COUNT]
        found = retry_read(partial(_read_part, client, owner_did, part), wait_to_retry)
        keys |= found.block_keys
        follower_dids |= found.follower_dids
        if on_read is not None:
            on_read(start + len(part))
    return Relationships(block_keys=keys, follower_dids=follower_dids)


def _read_part(client: XrpcClient, owner_did: str, dids: Sequence[str]) -> Relationships:
    result = client.query(_APP_VIEW, _METHOD, {"actor": owner_did, "others": dids})
    try:
        return _parse_relationships(result.body, owner_did, dids)
    except ValueError as error:
        raise UncertainError(f"{_METHOD}: {error}", result.limit) from error


def _parse_relationships(
    body: dict[str, Any], owner_did: str, dids: Collection[str]
) -> Relationships:
    """Read the answer, which must have an entry for every account."""
    if body.get("actor", owner_did) != owner_did:
        raise ValueError("the response is about another user")
    entries = body.get("relationships")
    if not isinstance(entries, list) or not all(isinstance(entry, dict) for entry in entries):
        raise ValueError("the response has no list of relationships")
    # An account that Bluesky does not show has another kind of entry, which names it `actor`.
    entry_by_did = {entry.get("did", entry.get("actor")): entry for entry in entries}
    if not entry_by_did.keys() >= set(dids):
        raise ValueError("the response leaves out an account")
    uris = {did: entry_by_did[did].get("blocking") for did in dids}
    return Relationships(
        block_keys={
            did: _parse_key(uri, owner_did) for did, uri in uris.items() if uri is not None
        },
        follower_dids={did for did in dids if entry_by_did[did].get("followedBy") is not None},
    )


def _parse_key(uri: object, owner_did: str) -> str:
    parent, _, key = str(uri).rpartition("/")
    if parent != f"at://{owner_did}/{BLOCK_COLLECTION}" or not key:
        raise ValueError("a block is not a record of the user")
    return key
