"""Parse the accounts to block, from a candidates file or a plain list.

A candidates file is JSON that names each account, the posts that qualify it, and the
target posts that those posts replied to or quoted. A plain list names one account on
each line. Both parsers stop at the first problem and say where it is.
"""

import json
import re
from dataclasses import dataclass
from enum import StrEnum

from bluesky_blocker.did import DID_PATTERN, DOMAIN_NAME
from bluesky_blocker.saved_posts import SavedPost

_FORMAT = "bluesky-block-candidates"
_VERSION = 1

_HANDLE_PATTERN = re.compile(DOMAIN_NAME)
_POST_URL_PATTERN = re.compile(
    r"https://bsky\.app/profile/(?P<author>[^/]+)/post/[A-Za-z0-9._:~-]{1,512}"
)


class CandidatesError(ValueError):
    """The input is not a valid candidates file or account list."""


class SourceKind(StrEnum):
    """What an account did to qualify. The values are stored in the ledger."""

    REPLY = "reply"
    QUOTE = "quote"
    REPOST = "repost"
    LIKE = "like"
    # Only a page of bsky.app leads to these, and not a candidates file.
    AUTHOR = "author"
    FOLLOWER = "follower"
    MEMBER = "member"


_FILE_KINDS = (SourceKind.REPLY, SourceKind.QUOTE, SourceKind.REPOST, SourceKind.LIKE)


@dataclass(frozen=True, kw_only=True)
class Post:
    """A post that matches the rule, or a profile or a list whose accounts were collected.

    `content` is None if nobody has read the post.
    """

    url: str
    reason: str
    content: SavedPost | None = None


@dataclass(frozen=True, kw_only=True)
class Source:
    """One reason to block an account.

    For a reply or quote, the post is the account's own. For a like or repost, it is the
    post that the account liked or reposted. For an author, it is the account's own post, whose
    likers or reposters the job can have. For a follower or member, it is the profile or the list.
    """

    kind: SourceKind
    post_url: str


@dataclass(frozen=True, kw_only=True)
class Account:
    """An account to block, with at least one source."""

    did: str
    handle: str | None
    sources: tuple[Source, ...]


@dataclass(frozen=True, kw_only=True)
class Candidates:
    """The contents of a candidates file, or the accounts that a page leads to.

    Each account and each post appears once, and every source names one of the posts.
    """

    rule: str
    target_author_dids: frozenset[str]
    posts: tuple[Post, ...]
    accounts: tuple[Account, ...]


def parse_candidates(text: str) -> Candidates:
    """Parse the text of a version 1 candidates file.

    Raises CandidatesError, with the path of the invalid value, at the first problem.
    """
    document = _load_document(text)
    _check_format(document)
    rule = document.get_member("rule").read_text()
    targets = document.get_member("targets").read_items()
    target_author_dids = frozenset(_match_post_url(target)["author"] for target in targets)
    posts = _parse_posts(document.get_member("posts"))
    accounts = _parse_accounts(document.get_member("accounts"), {post.url for post in posts})
    return Candidates(
        rule=rule, target_author_dids=target_author_dids, posts=posts, accounts=accounts
    )


def parse_account_list(text: str) -> tuple[str, ...]:
    """Parse a list with one DID or handle on each line, and skip blank lines.

    Handles are returned in lower case and without a leading @. Only DIDs contain a colon.
    Raises CandidatesError, with the line number, at the first problem.
    """
    line_numbers: dict[str, int] = {}
    for line_number, line in enumerate(text.splitlines(), start=1):
        entry = line.strip()
        if not entry:
            continue
        account = normalize_account(entry)
        if account is None:
            raise CandidatesError(f"line {line_number}: {entry!r} is not a valid DID or handle")
        if account in line_numbers:
            raise CandidatesError(
                f"line {line_number}: {account} is already on line {line_numbers[account]}"
            )
        line_numbers[account] = line_number
    if not line_numbers:
        raise CandidatesError("the list has no accounts")
    return tuple(line_numbers)


def is_storable(text: str) -> bool:
    """Say whether the ledger can store a text. Half of a surrogate pair is not valid Unicode."""
    try:
        text.encode()
    except UnicodeEncodeError:
        return False
    return True


def normalize_account(entry: str) -> str | None:
    """Return a DID unchanged, a handle in lower case without its @, or None if neither."""
    if DID_PATTERN.fullmatch(entry):
        return entry
    handle = entry.removeprefix("@")
    return handle.lower() if _HANDLE_PATTERN.fullmatch(handle) else None


class _Node:
    """A JSON value with its location in the file. The value is None if it is missing."""

    def __init__(self, value: object, location: str) -> None:
        self.value = value
        self.location = location

    def make_error(self, problem: str) -> CandidatesError:
        return CandidatesError(f"{self.location or 'top level'}: {problem}")

    def get_member(self, name: str) -> "_Node":
        if not isinstance(self.value, dict):
            raise self._make_type_error("an object")
        location = f"{self.location}.{name}" if self.location else name
        return _Node(self.value.get(name), location)

    def read_items(self) -> list["_Node"]:
        if not isinstance(self.value, list):
            raise self._make_type_error("a list")
        return [_Node(item, f"{self.location}[{index}]") for index, item in enumerate(self.value)]

    def read_text(self) -> str:
        if not isinstance(self.value, str):
            raise self._make_type_error("text")
        if not is_storable(self.value):
            raise self.make_error("is not valid Unicode")
        return self.value

    def _make_type_error(self, expected: str) -> CandidatesError:
        if self.value is None:
            return self.make_error(f"is missing, but must be {expected}")
        return self.make_error(f"must be {expected}")


def _load_document(text: str) -> _Node:
    try:
        return _Node(json.loads(text), location="")
    except json.JSONDecodeError as error:
        raise CandidatesError(
            f"line {error.lineno}, column {error.colno}: invalid JSON: {error.msg}"
        ) from error
    except RecursionError as error:
        raise CandidatesError("the file has too many levels") from error


def _check_format(document: _Node) -> None:
    for name, supported in (("format", _FORMAT), ("version", _VERSION)):
        member = document.get_member(name)
        if member.value != supported:
            raise member.make_error(f"{member.value!r} is not supported, only {supported!r}")


def _parse_posts(posts: _Node) -> tuple[Post, ...]:
    locations: dict[str, str] = {}
    parsed = []
    for post in posts.read_items():
        url = post.get_member("url")
        _match_post_url(url)
        _check_first_use(url, locations)
        parsed.append(Post(url=url.read_text(), reason=post.get_member("reason").read_text()))
    return tuple(parsed)


def _parse_accounts(accounts: _Node, post_urls: set[str]) -> tuple[Account, ...]:
    locations: dict[str, str] = {}
    parsed = []
    for account in accounts.read_items():
        did = account.get_member("did")
        if not DID_PATTERN.fullmatch(did.read_text()):
            raise did.make_error(f"{did.value!r} is not a valid did:plc or did:web DID")
        _check_first_use(did, locations)
        handle = account.get_member("handle")
        parsed.append(
            Account(
                did=did.read_text(),
                handle=None if handle.value is None else handle.read_text(),
                sources=_parse_sources(account.get_member("sources"), post_urls),
            )
        )
    if not parsed:
        raise accounts.make_error("must have at least one account")
    return tuple(parsed)


def _parse_sources(sources: _Node, post_urls: set[str]) -> tuple[Source, ...]:
    # A dict keeps the order of the file and finds a repeated source without a scan.
    parsed: dict[Source, None] = {}
    for item in sources.read_items():
        source = _parse_source(item, post_urls)
        if source in parsed:
            raise item.make_error("repeats an earlier source of this account")
        parsed[source] = None
    if not parsed:
        raise sources.make_error("must have at least one source")
    return tuple(parsed)


def _parse_source(source: _Node, post_urls: set[str]) -> Source:
    kind = source.get_member("kind")
    if kind.read_text() not in _FILE_KINDS:
        raise kind.make_error(f"{kind.value!r} is not one of {', '.join(_FILE_KINDS)}")
    post = source.get_member("post")
    if post.read_text() not in post_urls:
        raise post.make_error(f"{post.value} is not in posts")
    return Source(kind=SourceKind(kind.read_text()), post_url=post.read_text())


def _match_post_url(url: _Node) -> re.Match[str]:
    """Match a post URL whose author is a DID, because a handle can change."""
    match = _POST_URL_PATTERN.fullmatch(url.read_text())
    if match is None:
        raise url.make_error(f"{url.value!r} is not a bsky.app post URL")
    if not DID_PATTERN.fullmatch(match["author"]):
        raise url.make_error(f"{match['author']!r} must be a did:plc or did:web DID, not a handle")
    return match


def _check_first_use(text: _Node, locations: dict[str, str]) -> None:
    """Record where a text that must be unique appears, or raise if it appeared before."""
    first_location = locations.setdefault(text.read_text(), text.location)
    if first_location != text.location:
        raise text.make_error(f"{text.value} is already at {first_location}")
