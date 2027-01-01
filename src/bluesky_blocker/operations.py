"""The operations that need the account's current follows and blocks.

They are preview, collect, start, resume, and revert.

Reading from Bluesky can take a while, so a command and the worker can each do it. Both use this
module, so that a request has the same result either way.

This module makes no requests to Bluesky. First call `check_request`, then `resolve_accounts`. Then
read whether the user follows or blocks the accounts that `find_accounts_to_check` names, and call
`carry_out`.
"""

import sqlite3
from collections.abc import Callable, Mapping, Sequence
from collections.abc import Set as AbstractSet
from dataclasses import dataclass
from datetime import datetime

from bluesky_blocker.candidates import (
    Account,
    Candidates,
    CandidatesError,
    Post,
    Source,
    SourceKind,
    is_storable,
    parse_account_list,
    parse_candidates,
)
from bluesky_blocker.collection import (
    CollectedPage,
    NoAccountsError,
    Page,
    PageType,
    TooManyAccountsError,
    check_kinds,
    describe_accounts,
    describe_post_collection,
    parse_page_url,
)
from bluesky_blocker.jobs import (
    AccountLists,
    JobStateError,
    JobSummary,
    NamedAccount,
    preview_accounts,
    preview_candidates,
    read_action,
    read_deselected_dids,
    read_dids_to_check,
    read_rerun_source,
    require_action,
    require_started,
    require_status,
    resume_job,
    start_job,
)
from bluesky_blocker.ledger import JobAction, JobStatus
from bluesky_blocker.reverts import RevertSummary, preview_revert, resume_revert, start_revert

# Keeps one multi-post collection task from stalling active jobs or bloating task polling.
MAXIMUM_COLLECTION_POSTS = 25


@dataclass(frozen=True, kw_only=True)
class CurrentLists:
    """The follows and blocks of the account, and the time when the reading of them began."""

    lists: AccountLists
    began_at: datetime


@dataclass(frozen=True, kw_only=True)
class PreviewRequest:
    """Save a candidates file, or a plain list of DIDs and handles, as a preview."""

    text: str
    is_plain_list: bool = False
    include_followed: bool = False


@dataclass(frozen=True, kw_only=True)
class StartRequest:
    """Queue the preview of a block job or of a revert, if it has the expected number.

    `allow_large` lets this one job block more accounts than the settings allow.
    """

    job_id: int
    expected_count: int
    allow_large: bool = False


@dataclass(frozen=True, kw_only=True)
class ResumeRequest:
    """Queue a cancelled or failed job again."""

    job_id: int


@dataclass(frozen=True, kw_only=True)
class RevertRequest:
    """Save a preview that would undo a block job."""

    job_id: int
    post_url: str | None = None
    include_overlapping: bool = False


@dataclass(frozen=True, kw_only=True)
class RerunRequest:
    """Collect the same posts or pages as an earlier block job into a new preview."""

    job_id: int


@dataclass(frozen=True, kw_only=True)
class CollectRequest:
    """Save the accounts that a page of bsky.app leads to as a preview."""

    url: str
    author: bool = False
    likers: bool = False
    reposters: bool = False
    followers: bool = False
    members: bool = False
    include_followed: bool = False

    @property
    def kinds(self) -> frozenset[SourceKind]:
        """The kinds of account that were asked for."""
        choices = {
            SourceKind.AUTHOR: self.author,
            SourceKind.LIKE: self.likers,
            SourceKind.REPOST: self.reposters,
            SourceKind.FOLLOWER: self.followers,
            SourceKind.MEMBER: self.members,
        }
        return frozenset(kind for kind, is_chosen in choices.items() if is_chosen)


@dataclass(frozen=True, kw_only=True)
class CollectPostsRequest:
    """Save the accounts that several posts on bsky.app lead to as a single preview."""

    urls: tuple[str, ...]
    author: bool = False
    likers: bool = False
    reposters: bool = False
    include_followed: bool = False

    @property
    def kinds(self) -> frozenset[SourceKind]:
        """The kinds of account that were asked for."""
        choices = {
            SourceKind.AUTHOR: self.author,
            SourceKind.LIKE: self.likers,
            SourceKind.REPOST: self.reposters,
        }
        return frozenset(kind for kind, is_chosen in choices.items() if is_chosen)


Request = (
    PreviewRequest
    | CollectRequest
    | CollectPostsRequest
    | StartRequest
    | ResumeRequest
    | RevertRequest
    | RerunRequest
)


@dataclass(frozen=True, kw_only=True)
class QueuedJob:
    """A job that the worker will carry out."""

    job_id: int
    action: JobAction


# The accounts of a new preview. Only a candidates file and a page have sources for them.
NewAccounts = Candidates | tuple[NamedAccount, ...]

Outcome = JobSummary | RevertSummary | QueuedJob


def check_request(connection: sqlite3.Connection, request: Request) -> None:
    """Refuse what would fail anyway, before the account is read.

    `carry_out` checks everything again, because the job can change in the meantime.

    Raises CandidatesError or JobError.
    """
    check_input(request)
    check_job(connection, request)


def check_input(request: Request) -> None:
    """Refuse a list or a URL that is not valid. This can take a while for a long list.

    Raises CandidatesError.
    """
    texts = (value for value in vars(request).values() if isinstance(value, str))
    if not all(map(is_storable, texts)):
        raise CandidatesError("the text is not valid Unicode")
    match request:
        case PreviewRequest(is_plain_list=True):
            parse_account_list(request.text)
        case PreviewRequest():
            parse_candidates(request.text)
        case CollectRequest():
            check_kinds(parse_page_url(request.url), request.kinds)
        case CollectPostsRequest():
            _check_post_urls(request)


def check_job(connection: sqlite3.Connection, request: Request) -> None:
    """Refuse a request that does not fit its job in the ledger. Raises JobError."""
    match request:
        case StartRequest():
            require_status(connection, request.job_id, JobStatus.PREVIEW)
        case ResumeRequest():
            require_started(connection, request.job_id, JobStatus.CANCELLED, JobStatus.FAILED)
        case RevertRequest():
            require_started(
                connection,
                request.job_id,
                JobStatus.COMPLETED,
                JobStatus.CANCELLED,
                JobStatus.FAILED,
            )
            require_action(connection, request.job_id, JobAction.BLOCK)
        case RerunRequest():
            read_rerun_source(connection, request.job_id)
            if _has_pending_rerun(connection, request.job_id):
                raise JobStateError(f"job {request.job_id} already has a rerun waiting")


def _has_pending_rerun(connection: sqlite3.Connection, job_id: int) -> bool:
    return (
        connection.execute(
            """
            SELECT 1 FROM tasks
            WHERE operation = 'rerun' AND status = 'pending'
                AND json_extract(request, '$.job_id') = ?
            LIMIT 1
            """,
            (job_id,),
        ).fetchone()
        is not None
    )


def only_saves_preview(request: Request) -> bool:
    """Say whether a request changes no job, so that the worker need not check the active jobs."""
    return isinstance(
        request, (PreviewRequest, CollectRequest, CollectPostsRequest, RerunRequest, RevertRequest)
    )


def resolve_accounts(
    request: Request,
    find_dids: Callable[[Sequence[str]], Mapping[str, str | None]],
    collect: Callable[[Page, AbstractSet[SourceKind]], CollectedPage],
    *,
    connection: sqlite3.Connection,
    maximum_search_size: int,
) -> NewAccounts:
    """Return the accounts of a new preview, or nothing for any other request.

    `find_dids` returns the DID of each handle, or None if nobody has it. `collect` reads the
    accounts of a page. Neither is called for a candidates file.

    Raises CandidatesError if two entries of a plain list are the same account,
    NoAccountsError if a page leads to nobody, and TooManyAccountsError if several posts
    together exceed `maximum_search_size`.
    """
    match request:
        case PreviewRequest(is_plain_list=True):
            return _resolve_entries(parse_account_list(request.text), find_dids)
        case PreviewRequest():
            return parse_candidates(request.text)
        case CollectRequest():
            collected = collect(parse_page_url(request.url), request.kinds)
            return _combine_collected_posts([collected], request.kinds)
        case CollectPostsRequest():
            return _collect_posts(request, collect, maximum_search_size)
        case RerunRequest():
            source = read_rerun_source(connection, request.job_id)
            return _combine_collected_posts([collect(source.page, source.kinds)], source.kinds)
        case _:
            return ()


def _check_post_urls(request: CollectPostsRequest) -> tuple[Page, ...]:
    if not request.urls:
        raise CandidatesError("give at least one post address")
    if not all(map(is_storable, request.urls)):
        raise CandidatesError("the text is not valid Unicode")
    pages: list[Page] = []
    seen_urls: set[str] = set()
    for url in request.urls:
        page = parse_page_url(url)
        if page.type != PageType.POST:
            raise CandidatesError(f"{url.strip()!r} is not the address of a post on bsky.app")
        check_kinds(page, request.kinds)
        if page.url not in seen_urls:
            seen_urls.add(page.url)
            pages.append(page)
    if len(pages) > MAXIMUM_COLLECTION_POSTS:
        raise CandidatesError(f"combine at most {MAXIMUM_COLLECTION_POSTS} posts in one job")
    return tuple(pages)


def _collect_posts(
    request: CollectPostsRequest,
    collect: Callable[[Page, AbstractSet[SourceKind]], CollectedPage],
    maximum_search_size: int,
) -> Candidates:
    pages = _check_post_urls(request)
    collected_pages: list[CollectedPage] = []
    seen_dids: set[str] = set()
    for page in pages:
        collected = collect(page, request.kinds)
        seen_dids.update(account.did for account in collected.accounts)
        if len(seen_dids) > maximum_search_size:
            message = (
                None
                if len(pages) == 1
                else f"the posts lead to more than {maximum_search_size:,} accounts"
            )
            raise TooManyAccountsError(maximum_search_size, message)
        collected_pages.append(collected)
    return _combine_collected_posts(collected_pages, request.kinds)


def _combine_collected_posts(
    collected_pages: Sequence[CollectedPage], kinds: AbstractSet[SourceKind]
) -> Candidates:
    """Merge accounts and posts across collected pages, deduplicating by canonical URL."""
    posts_by_url: dict[str, Post] = {}
    first_page: Page | None = None
    handles_by_did: dict[str, str | None] = {}
    sources_by_did: dict[str, set[Source]] = {}
    for collected in collected_pages:
        url = collected.page.url
        if first_page is None:
            first_page = collected.page
        posts_by_url.setdefault(
            url,
            Post(
                url=url,
                reason=describe_accounts(collected.page, kinds),
                content=collected.post,
            ),
        )
        for account in collected.accounts:
            existing_handle = handles_by_did.get(account.did)
            if existing_handle is None:
                handles_by_did[account.did] = account.handle
            sources = sources_by_did.setdefault(account.did, set())
            for kind in account.kinds:
                sources.add(Source(kind=kind, post_url=url))

    assert first_page is not None
    if len(posts_by_url) == 1:
        rule = describe_accounts(first_page, kinds)
    else:
        rule = describe_post_collection(len(posts_by_url), kinds)
    if not handles_by_did:
        raise NoAccountsError(f"there are no {rule}")
    return Candidates(
        rule=rule,
        target_author_dids=frozenset(),
        posts=tuple(posts_by_url.values()),
        accounts=tuple(
            Account(
                did=did,
                handle=handle,
                sources=tuple(
                    sorted(sources_by_did[did], key=lambda source: (source.post_url, source.kind))
                ),
            )
            for did, handle in handles_by_did.items()
        ),
    )


def _resolve_entries(
    entries: Sequence[str], find_dids: Callable[[Sequence[str]], Mapping[str, str | None]]
) -> tuple[NamedAccount, ...]:
    """Find the DIDs of a plain list, in its order. An entry with a colon is a DID already."""
    did_by_handle = find_dids([entry for entry in entries if ":" not in entry])
    accounts: list[NamedAccount] = []
    entry_by_did: dict[str, str] = {}
    for entry in entries:
        if ":" in entry:
            account = NamedAccount(did=entry)
        else:
            account = NamedAccount(did=did_by_handle[entry], handle=entry)
        if account.did is not None:
            if account.did in entry_by_did:
                raise CandidatesError(f"{entry} is the same account as {entry_by_did[account.did]}")
            entry_by_did[account.did] = entry
        accounts.append(account)
    return tuple(accounts)


def find_accounts_to_check(
    connection: sqlite3.Connection, request: Request, accounts: NewAccounts
) -> AbstractSet[str]:
    """Return the accounts whose blocks a request depends on.

    `accounts` is the result of `resolve_accounts`. A job that does not exist has none.
    """
    match request:
        case PreviewRequest() | CollectRequest() | CollectPostsRequest() | RerunRequest():
            named = accounts.accounts if isinstance(accounts, Candidates) else accounts
            return {account.did for account in named if account.did is not None}
        case StartRequest() | ResumeRequest():
            return read_dids_to_check(connection, request.job_id)
        case RevertRequest():
            return read_dids_to_check(connection, request.job_id, only_blocked=True)


def carry_out(
    connection: sqlite3.Connection,
    request: Request,
    current: CurrentLists,
    now: datetime,
    *,
    accounts: NewAccounts,
    maximum_job_size: int,
) -> Outcome:
    """Do what a request asks for. `accounts` is the result of `resolve_accounts`.

    Raises CandidatesError or JobError, and then queues nothing.
    """
    match request:
        case PreviewRequest() | CollectRequest() | CollectPostsRequest() | RerunRequest():
            include_followed = (
                False if isinstance(request, RerunRequest) else request.include_followed
            )
            deselected_dids = (
                read_deselected_dids(connection, request.job_id)
                if isinstance(request, RerunRequest)
                else frozenset()
            )
            if isinstance(accounts, Candidates):
                return preview_candidates(
                    connection,
                    accounts,
                    current.lists,
                    now,
                    include_followed=include_followed,
                    deselected_dids=deselected_dids,
                )
            return preview_accounts(
                connection, accounts, current.lists, now, include_followed=include_followed
            )
        case StartRequest():
            return _start(connection, request, current, now, maximum_job_size)
        case ResumeRequest():
            return _resume(connection, request, current)
        case RevertRequest():
            return preview_revert(
                connection,
                request.job_id,
                current.lists,
                now,
                listing_began_at=current.began_at,
                post_url=request.post_url,
                include_overlapping=request.include_overlapping,
            )


def _start(
    connection: sqlite3.Connection,
    request: StartRequest,
    current: CurrentLists,
    now: datetime,
    maximum_job_size: int,
) -> QueuedJob:
    action = read_action(connection, request.job_id)
    if action == JobAction.BLOCK:
        start_job(
            connection,
            request.job_id,
            current.lists,
            now,
            expected_count=request.expected_count,
            maximum_count=maximum_job_size,
            allow_large=request.allow_large,
        )
    else:
        start_revert(
            connection,
            request.job_id,
            current.lists,
            now,
            listing_began_at=current.began_at,
            expected_count=request.expected_count,
        )
    return QueuedJob(job_id=request.job_id, action=action)


def _resume(
    connection: sqlite3.Connection, request: ResumeRequest, current: CurrentLists
) -> QueuedJob:
    action = read_action(connection, request.job_id)
    if action == JobAction.BLOCK:
        resume_job(connection, request.job_id, current.lists)
    else:
        resume_revert(connection, request.job_id, current.lists, listing_began_at=current.began_at)
    return QueuedJob(job_id=request.job_id, action=action)
