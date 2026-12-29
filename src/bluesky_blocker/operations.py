"""The operations that need the account's current follows and blocks: preview, start, resume, revert.

Reading the account takes minutes, so a command and the worker can each do it. Both use this
module, so that a request has the same result either way.

This module makes no requests to Bluesky. First call `check_request`, then `resolve_accounts`, and
then read the account and call `carry_out`.
"""

import sqlite3
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime

from bluesky_blocker.candidates import CandidatesError, parse_account_list, parse_candidates
from bluesky_blocker.jobs import (
    AccountLists,
    JobSummary,
    NamedAccount,
    preview_accounts,
    preview_candidates,
    read_action,
    require_action,
    require_started,
    require_status,
    resume_job,
    start_job,
)
from bluesky_blocker.ledger import JobAction, JobStatus
from bluesky_blocker.reverts import RevertSummary, preview_revert, resume_revert, start_revert


@dataclass(frozen=True, kw_only=True)
class CurrentLists:
    """The follows and blocks of the account, and the time when the listing began."""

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
    """Queue the preview of a block job or of a revert, if it has the expected number."""

    job_id: int
    expected_count: int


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


Request = PreviewRequest | StartRequest | ResumeRequest | RevertRequest


@dataclass(frozen=True, kw_only=True)
class QueuedJob:
    """A job that the worker will carry out."""

    job_id: int
    action: JobAction


Outcome = JobSummary | RevertSummary | QueuedJob


def check_request(connection: sqlite3.Connection, request: Request) -> None:
    """Refuse what would fail anyway, before the account is read.

    `carry_out` checks everything again, because the job can change in the meantime.

    Raises CandidatesError or JobError.
    """
    match request:
        case PreviewRequest(is_plain_list=True):
            parse_account_list(request.text)
        case PreviewRequest():
            parse_candidates(request.text)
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


def resolve_accounts(
    request: Request, find_did: Callable[[str], str | None]
) -> tuple[NamedAccount, ...]:
    """Resolve the entries of a plain list to DIDs, in the order of the list.

    Any other request has no entries. An entry with a colon is a DID. Any other entry is a
    handle, and `find_did` returns None if nobody has it.

    Raises CandidatesError if two entries are the same account.
    """
    if not isinstance(request, PreviewRequest) or not request.is_plain_list:
        return ()
    accounts: list[NamedAccount] = []
    entry_by_did: dict[str, str] = {}
    for entry in parse_account_list(request.text):
        if ":" in entry:
            account = NamedAccount(did=entry)
        else:
            account = NamedAccount(did=find_did(entry), handle=entry)
        if account.did is not None:
            if account.did in entry_by_did:
                raise CandidatesError(f"{entry} is the same account as {entry_by_did[account.did]}")
            entry_by_did[account.did] = entry
        accounts.append(account)
    return tuple(accounts)


def carry_out(
    connection: sqlite3.Connection,
    request: Request,
    current: CurrentLists,
    now: datetime,
    *,
    accounts: Sequence[NamedAccount],
    maximum_job_size: int,
) -> Outcome:
    """Do what a request asks for. `accounts` is the result of `resolve_accounts`.

    Raises CandidatesError or JobError, and then queues nothing.
    """
    match request:
        case PreviewRequest(is_plain_list=True):
            return preview_accounts(
                connection, accounts, current.lists, now, include_followed=request.include_followed
            )
        case PreviewRequest():
            candidates = parse_candidates(request.text)
            return preview_candidates(
                connection,
                candidates,
                current.lists,
                now,
                include_followed=request.include_followed,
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
