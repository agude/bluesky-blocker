"""Collect the accounts that the URL of a bsky.app page leads to.

These are the likers and reposters of a post and its author, the followers of a profile, or the
members of a list. Bluesky's public API gives all of them without a sign-in.

Nothing here reads or changes the ledger.
"""

import re
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from enum import StrEnum
from itertools import combinations
from typing import Any

from bluesky_blocker.candidates import CandidatesError, SourceKind, normalize_account
from bluesky_blocker.did import DID_PATTERN
from bluesky_blocker.identity import resolve_handle
from bluesky_blocker.repository import retry_read
from bluesky_blocker.saved_posts import INVALID_HANDLE, SavedPost, parse_post
from bluesky_blocker.xrpc import RejectedError, UncertainError, XrpcClient, XrpcError

_APP_VIEW = "https://public.api.bsky.app"
# The most that the API allows.
_PAGE_SIZE = 100
MAXIMUM_POSTS = 25

_URL_PATTERN = re.compile(
    r"https://bsky\.app/profile/(?P<account>[^/?#]+)"
    r"(?:/(?P<type>post|lists)/(?P<key>[A-Za-z0-9._:~-]{1,512}))?"
    r"/?(?:[?#].*)?"
)
# Other requests that are not valid have the same error name, so the message must match.
_NOT_FOUND_MESSAGES = ("Actor not found", "List not found")

# The DID of an account, and its handle if it has a valid one.
_Profile = tuple[str, str | None]


class PageType(StrEnum):
    """The pages that lead to accounts."""

    POST = "post"
    PROFILE = "profile"
    LIST = "list"


class CollectionError(Exception):
    """The accounts of a page cannot be used. Another try would end in the same way."""


class PageNotFoundError(CollectionError):
    """The post, profile, or list does not exist, or Bluesky does not show it any more."""


class NoAccountsError(CollectionError):
    """The page leads to nobody."""


class TooManyAccountsError(CollectionError):
    """The page or posts lead to more accounts than allowed."""

    def __init__(self, maximum_count: int, message: str | None = None) -> None:
        super().__init__(message or f"the page leads to more than {maximum_count:,} accounts")
        self.maximum_count = maximum_count


@dataclass(frozen=True, kw_only=True)
class Page:
    """A page of bsky.app. `account` is a DID or a handle, and only a profile has no key."""

    type: PageType
    account: str
    key: str | None = None

    @property
    def url(self) -> str:
        """The address of the page, without anything that a browser or an app added."""
        profile_url = f"https://bsky.app/profile/{self.account}"
        match self.type:
            case PageType.POST:
                return f"{profile_url}/post/{self.key}"
            case PageType.LIST:
                return f"{profile_url}/lists/{self.key}"
            case PageType.PROFILE:
                return profile_url


@dataclass(frozen=True, kw_only=True)
class CollectedAccount:
    """An account, and everything that connects it to the page.

    `handle` is None if the account has no valid one.
    """

    did: str
    handle: str | None
    kinds: frozenset[SourceKind]


@dataclass(frozen=True, kw_only=True)
class CollectedPage:
    """The accounts that a page leads to, each once. There can be none.

    The page names its account by the DID, because a handle can move to another account. `post` is
    what a post said. It is None for another page, and if the post has a form that is unknown here.
    """

    page: Page
    accounts: tuple[CollectedAccount, ...]
    post: SavedPost | None = None


@dataclass(frozen=True, kw_only=True)
class _Reader:
    """How to read the accounts that one kind of source connects to a page."""

    page_type: PageType
    # What people call these accounts.
    name: str
    method: str
    # The parameter that names the page, and the member of the response with the entries.
    parameter: str
    entries: str
    # The member of an entry that describes the account, or None if the entry itself does.
    profile: str | None


_READERS: Mapping[SourceKind, _Reader] = {
    SourceKind.LIKE: _Reader(
        page_type=PageType.POST,
        name="likers",
        method="app.bsky.feed.getLikes",
        parameter="uri",
        entries="likes",
        profile="actor",
    ),
    SourceKind.REPOST: _Reader(
        page_type=PageType.POST,
        name="reposters",
        method="app.bsky.feed.getRepostedBy",
        parameter="uri",
        entries="repostedBy",
        profile=None,
    ),
    SourceKind.FOLLOWER: _Reader(
        page_type=PageType.PROFILE,
        name="followers",
        method="app.bsky.graph.getFollowers",
        parameter="actor",
        entries="followers",
        profile=None,
    ),
    SourceKind.MEMBER: _Reader(
        page_type=PageType.LIST,
        name="members",
        method="app.bsky.graph.getList",
        parameter="list",
        entries="items",
        profile="subject",
    ),
}


# What people call each kind of account, by the type of its page. No list gives the author.
_NAMES: Mapping[PageType, Mapping[SourceKind, str]] = {
    page_type: {
        **({SourceKind.AUTHOR: "author"} if page_type == PageType.POST else {}),
        **{kind: reader.name for kind, reader in _READERS.items() if reader.page_type == page_type},
    }
    for page_type in PageType
}


def parse_page_url(text: str) -> Page:
    """Return the page that a URL leads to, and ignore a query or a fragment.

    Raises CandidatesError if the text is not the URL of a post, a profile, or a list.
    """
    match = _URL_PATTERN.fullmatch(text.strip())
    account = None if match is None else normalize_account(match["account"])
    if match is None or account is None:
        raise CandidatesError(
            f"{text.strip()!r} is not the address of a post, a profile, or a list on bsky.app"
        )
    page_type = {"post": PageType.POST, "lists": PageType.LIST, None: PageType.PROFILE}
    return Page(type=page_type[match["type"]], account=account, key=match["key"])


def check_kinds(page: Page, kinds: Collection[SourceKind]) -> None:
    """Raise CandidatesError if there is no kind, or one that this type of page does not have."""
    names = _NAMES[page.type]
    if not kinds or not set(kinds) <= names.keys():
        raise CandidatesError(
            f"a {page.type} needs a choice of its {_join(names.values(), 'or')}, and of nothing else"
        )


def describe_accounts(page: Page, kinds: Collection[SourceKind]) -> str:
    """Say which accounts a collection has, such as `likers and reposters of` a URL."""
    names = [name for kind, name in _NAMES[page.type].items() if kind in kinds]
    return f"{_join(names, 'and')} of {page.url}"


def describe_post_collection(post_count: int, kinds: Collection[SourceKind]) -> str:
    """Say which accounts a collection of several posts has, such as `likers of 3 posts`."""
    names = [name for kind, name in _NAMES[PageType.POST].items() if kind in kinds]
    return f"{_join(names, 'and')} of {post_count:,} posts"


def _join(names: Iterable[str], word: str) -> str:
    """Write a list, such as `author, likers, and reposters`."""
    *first_names, last_name = names
    if len(first_names) < 2:
        return f" {word} ".join([*first_names, last_name])
    return f"{', '.join(first_names)}, {word} {last_name}"


_KINDS_BY_DESCRIPTION: Mapping[tuple[PageType, str], frozenset[SourceKind]] = {
    (page_type, _join([names[kind] for kind in chosen], "and")): frozenset(chosen)
    for page_type, names in _NAMES.items()
    for size in range(1, len(names) + 1)
    for chosen in combinations(names, size)
}


def parse_description(description: str) -> tuple[Page, frozenset[SourceKind]] | None:
    """Parse a description made by `describe_accounts`, or return None if it has another form."""
    prefix, separator, url = description.partition(" of ")
    if not separator:
        return None
    try:
        page = parse_page_url(url)
    except CandidatesError:
        return None
    kinds = _KINDS_BY_DESCRIPTION.get((page.type, prefix))
    return None if kinds is None else (page, kinds)


def collect_accounts(
    client: XrpcClient,
    page: Page,
    kinds: Collection[SourceKind],
    *,
    maximum_count: int,
    wait_to_retry: Callable[[XrpcError, int], None],
    on_read: Callable[[int], None] | None = None,
) -> CollectedPage:
    """Read every account that one of these kinds of source connects to a page.

    `wait_to_retry` works as in `Repository.list_records`, for each request. After each part of
    a list, `on_read` receives the number of accounts so far. It can raise to end the
    collection.

    Raises CandidatesError if the kinds do not fit the page, PageNotFoundError if there is
    no such page, and TooManyAccountsError as soon as there are more than `maximum_count`
    accounts. Raises XrpcError or IdentityError if Bluesky keeps failing.
    """
    check_kinds(page, kinds)
    page, post = _find_page(client, page, wait_to_retry)
    handles: dict[str, str | None] = {}
    found_kinds: dict[str, set[SourceKind]] = {}
    if SourceKind.AUTHOR in kinds:
        handles[page.account] = None if post is None else _check_handle(post.author_handle)
        found_kinds[page.account] = {SourceKind.AUTHOR}
    # In a fixed order, so that the order of the result does not depend on the caller.
    for kind in (kind for kind in _READERS if kind in kinds):
        for part in _read_parts(client, page, _READERS[kind], wait_to_retry):
            for did, handle in part:
                handles[did] = handle
                found_kinds.setdefault(did, set()).add(kind)
            if len(handles) > maximum_count:
                raise TooManyAccountsError(maximum_count)
            if on_read is not None:
                on_read(len(handles))
    return CollectedPage(
        page=page,
        accounts=tuple(
            CollectedAccount(did=did, handle=handle, kinds=frozenset(found_kinds[did]))
            for did, handle in handles.items()
        ),
        post=post,
    )


def _find_page(
    client: XrpcClient, page: Page, wait_to_retry: Callable[[XrpcError, int], None]
) -> tuple[Page, SavedPost | None]:
    """Return the page with the DID of its account, and what it says if it is a post.

    Raises PageNotFoundError if it is gone.
    """
    did: str | None = page.account
    if not DID_PATTERN.fullmatch(page.account):
        did = retry_read(lambda: resolve_handle(client, page.account), wait_to_retry)
    if did is None:
        raise PageNotFoundError(f"nobody has the handle {page.account}")
    page = replace(page, account=did)
    if page.type != PageType.POST:
        return page, None
    posts = retry_read(lambda: read_posts(client, [page]), wait_to_retry)
    # For a post that is gone, the API returns no likers instead of an error.
    if page not in posts:
        raise _make_not_found_error(page)
    return page, posts[page]


def read_posts(client: XrpcClient, pages: Sequence[Page]) -> dict[Page, SavedPost | None]:
    """Return what these posts say, without those that Bluesky does not show.

    The pages must name their accounts by the DID, and there can be at most `MAXIMUM_POSTS`. A post
    has None if its form is unknown here.

    Raises XrpcError. A RejectedError can come from only one of several addresses.
    """
    method = "app.bsky.feed.getPosts"
    result = client.query(_APP_VIEW, method, {"uris": [_name_page(page) for page in pages]})
    views = result.body.get("posts")
    if not isinstance(views, list) or not all(isinstance(view, dict) for view in views):
        raise UncertainError(f"{method}: the response has no list of posts", result.limit)
    view_by_uri = {str(view.get("uri")): view for view in views}
    found = {page: view_by_uri.get(_name_page(page)) for page in pages}
    return {page: _parse_post(view) for page, view in found.items() if view is not None}


def _parse_post(view: object) -> SavedPost | None:
    # Nobody may miss the likers of a post because of its words.
    try:
        return parse_post(view)
    except ValueError:
        return None


def _read_parts(
    client: XrpcClient,
    page: Page,
    reader: _Reader,
    wait_to_retry: Callable[[XrpcError, int], None],
) -> Iterator[list[_Profile]]:
    """Read one kind of account of a page, in parts of at most 100.

    Bluesky leaves out hidden accounts, so a part that is short or empty is not the last one.
    An account can be in two parts, because the list can change between them.
    """
    cursors: list[str] = []
    while True:
        part, cursor = retry_read(lambda: _read_part(client, page, reader, cursors), wait_to_retry)
        yield part
        if cursor is None:
            return
        cursors.append(cursor)


def _read_part(
    client: XrpcClient, page: Page, reader: _Reader, cursors: Sequence[str]
) -> tuple[list[_Profile], str | None]:
    """Return the part after the last of these cursors, and the next cursor, if any."""
    parameters: dict[str, str | int] = {reader.parameter: _name_page(page), "limit": _PAGE_SIZE}
    if cursors:
        parameters["cursor"] = cursors[-1]
    try:
        result = client.query(_APP_VIEW, reader.method, parameters)
    except RejectedError as error:
        if (error.message or "").startswith(_NOT_FOUND_MESSAGES):
            raise _make_not_found_error(page) from error
        raise
    try:
        profiles = _parse_profiles(result.body, reader)
        cursor = result.body.get("cursor")
        if cursor is not None and not isinstance(cursor, str):
            raise ValueError("the cursor is not text")
        # Otherwise, the reading would never end.
        if cursor in cursors:
            raise ValueError("the cursor leads back to an earlier part")
    except ValueError as error:
        raise UncertainError(f"{reader.method}: {error}", result.limit) from error
    # An empty cursor also means that nothing follows.
    return profiles, cursor or None


def _parse_profiles(body: dict[str, Any], reader: _Reader) -> list[_Profile]:
    entries = body.get(reader.entries)
    if not isinstance(entries, list):
        raise ValueError(f"the response has no list of {reader.entries}")
    return [_parse_profile(entry, reader.profile) for entry in entries]


def _parse_profile(entry: object, member: str | None) -> _Profile:
    if member is not None:
        entry = entry.get(member) if isinstance(entry, dict) else None
    did = entry.get("did") if isinstance(entry, dict) else None
    if not isinstance(entry, dict) or not isinstance(did, str) or not DID_PATTERN.fullmatch(did):
        raise ValueError("an entry has no valid DID")
    return did, _check_handle(entry.get("handle"))


def _check_handle(handle: object) -> str | None:
    if not isinstance(handle, str) or handle in (INVALID_HANDLE, ""):
        return None
    return normalize_account(handle)


def _name_page(page: Page) -> str:
    """Return the name that the API has for a page: a DID, or the URI of a record."""
    match page.type:
        case PageType.POST:
            return f"at://{page.account}/app.bsky.feed.post/{page.key}"
        case PageType.LIST:
            return f"at://{page.account}/app.bsky.graph.list/{page.key}"
        case PageType.PROFILE:
            return page.account


def _make_not_found_error(page: Page) -> PageNotFoundError:
    return PageNotFoundError(f"Bluesky does not show the {page.type} {page.url}")
