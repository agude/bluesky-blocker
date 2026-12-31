"""The results of the commands as JSON documents, for programs.

A program relies on these names, so add members, but do not rename or remove any. Times are ISO
8601 in UTC, and a member without a value is null.
"""

from collections.abc import Iterable
from dataclasses import asdict
from datetime import datetime

from bluesky_blocker.api_tokens import ApiToken
from bluesky_blocker.connections import Connection
from bluesky_blocker.job_posts import JobPost
from bluesky_blocker.jobs import ItemPage, JobItem, JobSummary
from bluesky_blocker.ledger import JobAction, JobStatus
from bluesky_blocker.oauth import Account, SignIn
from bluesky_blocker.operations import Outcome, QueuedJob, Request, RevertRequest
from bluesky_blocker.rebuild import RebuiltJob, SharedTime
from bluesky_blocker.reverts import RevertSummary
from bluesky_blocker.saved_posts import SavedPost
from bluesky_blocker.status import JobReport, Overview, find_job

Document = dict[str, object]


def make_outcome_document(request: Request, outcome: Outcome) -> Document:
    """Describe what an operation did."""
    match outcome:
        case JobSummary():
            return {
                "job_id": outcome.job_id,
                "action": JobAction.BLOCK,
                "status": JobStatus.PREVIEW,
                "accounts_to_block": outcome.accounts_to_block,
                "excluded": dict(outcome.excluded),
                "followed": _make_items(outcome.followed),
                "tie_count": outcome.tie_count,
            }
        case RevertSummary():
            assert isinstance(request, RevertRequest)
            return {
                "job_id": outcome.job_id,
                "action": JobAction.REVERT,
                "status": JobStatus.PREVIEW,
                "target_job_id": request.job_id,
                "blocks_to_delete": outcome.records_to_delete,
                "blocks_of_other_jobs": outcome.records_of_other_jobs,
                "blocks_to_hand_over": outcome.records_to_hand_over,
            }
        case QueuedJob():
            return {
                "job_id": outcome.job_id,
                "action": outcome.action,
                "status": JobStatus.QUEUED,
            }


def make_items_document(job_id: int, page: ItemPage) -> Document:
    """Describe some or all accounts of a job. `next_cursor` is null at the end."""
    return {"job_id": job_id, "items": _make_items(page.items), "next_cursor": page.next_cursor}


def make_posts_document(job_id: int, posts: Iterable[JobPost]) -> Document:
    """Describe the posts that led to a job. Every text and every address comes from a stranger."""
    return {
        "job_id": job_id,
        "posts": [{"url": post.url, **asdict(post.content)} for post in posts],
    }


def make_choice_document(summary: JobSummary, items: Iterable[JobItem]) -> Document:
    """Describe the size of a preview after a choice, and the accounts that were chosen."""
    return {
        "job_id": summary.job_id,
        "accounts_to_block": summary.accounts_to_block,
        "items": _make_items(items),
    }


def make_status_document(overview: Overview, job_id: int | None = None) -> Document:
    """Describe the worker, the sign-in, the rate limit, and either all jobs or only one.

    Raises UnknownJobError if there is no such job.
    """
    report, sign_in = overview.report, overview.sign_in
    jobs = report.jobs if job_id is None else (find_job(report, job_id),)
    return {
        "now": _format_time(report.now),
        "worker": {
            "is_running": overview.silence is None,
            "problem": report.worker_error,
            "problem_at": _format_time(report.worker_error_at),
        },
        "sign_in": None if sign_in is None else make_sign_in_document(sign_in),
        "next_send_time": _format_time(report.next_send_time),
        "maximum_job_size": overview.maximum_job_size,
        "are_ties_complete": report.are_ties_complete,
        "jobs": [_make_job(job) for job in jobs],
    }


def make_sign_in_document(sign_in: SignIn) -> Document:
    """Describe a sign-in. It is of no use after `ends_at`."""
    return {**make_account_document(sign_in.account), "ends_at": _format_time(sign_in.ends_at)}


def make_new_token_document(name: str, token: str) -> Document:
    """Describe a new token. This is the only document that ever has the token itself."""
    return {"name": name, "token": token}


def make_tokens_document(tokens: Iterable[ApiToken]) -> Document:
    """Describe the tokens of the HTTP API, without the tokens themselves."""
    return {
        "tokens": [
            {"name": token.name, "created_at": _format_time(token.created_at)} for token in tokens
        ]
    }


def make_connection_document(connection: Connection) -> Document:
    """Describe a connection. Its link, which only a ready one has, leads to Bluesky's page."""
    return {
        "connection_id": connection.connection_id,
        "status": connection.status,
        "link": connection.link,
        "error": connection.error,
    }


def make_job_status_document(job_id: int, status: JobStatus) -> Document:
    """Describe the new status of a job, after a request to cancel it."""
    return {"job_id": job_id, "status": status}


def make_account_document(account: Account) -> Document:
    """Describe the account of a sign-in."""
    return {"did": account.did, "handle": account.handle}


def make_rebuilt_job_document(rebuilt: RebuiltJob) -> Document:
    """Describe the job that got its lost blocks back."""
    return {
        "job_id": rebuilt.job_id,
        "block_count": rebuilt.block_count,
        "is_new": rebuilt.is_new,
    }


def make_shared_times_document(shared_times: Iterable[SharedTime]) -> Document:
    """Describe the creation times that several blocks share."""
    return {
        "shared_times": [
            {
                "created_at": shared_time.created_at,
                "block_count": shared_time.block_count,
                "lost_count": shared_time.lost_count,
                "job_id": shared_time.job_id,
            }
            for shared_time in shared_times
        ]
    }


def _make_items(items: Iterable[JobItem]) -> list[Document]:
    return [
        {
            "did": item.did,
            "handle": item.handle,
            "status": item.status,
            "exclusion": item.exclusion,
            "choice": item.choice,
            "is_followed": item.is_followed,
            "tie": None if item.tie is None else asdict(item.tie),
        }
        for item in items
    ]


def _make_job(job: JobReport) -> Document:
    return {
        "job_id": job.job_id,
        "action": job.action,
        "status": job.status,
        "target_job_id": job.target_job_id,
        "description": job.description,
        "post_count": job.post_count,
        "first_post": None if job.first_post is None else _make_short_post(job.first_post),
        "blocks_to_delete": job.blocks_to_delete,
        "counts": dict(job.counts),
        "excluded": dict(job.excluded),
        "followed_count": job.followed_count,
        "followed_pending_count": job.followed_pending_count,
        "tie_counts": dict(job.tie_counts),
        "can_rerun": job.can_rerun,
        "error": job.error,
        "created_at": _format_time(job.created_at),
        "started_at": _format_time(job.started_at),
        "finished_at": _format_time(job.finished_at),
        "finish_estimate": _format_time(job.finish_estimate),
        "preview_estimate": _format_time(job.preview_estimate),
    }


def _make_short_post(post: SavedPost) -> Document:
    return {
        "author_did": post.author_did,
        "author_handle": post.author_handle,
        "author_name": post.author_name,
        "text": post.text,
    }


def _format_time(moment: datetime | None) -> str | None:
    return None if moment is None else moment.isoformat()
