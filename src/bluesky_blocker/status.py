"""Report the jobs, the rate limit, and any worker problem, from the ledger alone.

Nothing here sends a request or changes the ledger. The caller passes the time, so that the
report and its waits agree with each other.
"""

import sqlite3
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta

from bluesky_blocker.batches import POINTS_PER_WRITE, read_history
from bluesky_blocker.clock import from_microseconds
from bluesky_blocker.config import Settings
from bluesky_blocker.exclusions import Exclusion
from bluesky_blocker.health import describe_silence
from bluesky_blocker.jobs import TIE_KIND, UnknownJobError, find_rerunnable_job_ids
from bluesky_blocker.ledger import ItemStatus, JobAction, JobStatus, read_snapshot
from bluesky_blocker.limits import Caps, SentBatch, choose_batch_size, find_next_send_time
from bluesky_blocker.oauth import SignIn
from bluesky_blocker.saved_posts import SavedPost, load_post
from bluesky_blocker.ties import are_ties_complete

_MINUTE = timedelta(minutes=1)
_HOUR = timedelta(hours=1)
# Long enough to notice, in a session of two weeks.
_SIGN_IN_WARNING_TIME = timedelta(days=3)
_TIME_FORMAT = "%Y-%m-%d %H:%M UTC"
_ACTIVE_STATUSES = (JobStatus.QUEUED, JobStatus.RUNNING)


@dataclass(frozen=True, kw_only=True)
class JobReport:
    """One job, with the number of its items in each state."""

    job_id: int
    action: JobAction
    status: JobStatus
    target_job_id: int | None
    # Where the accounts of a block job came from, or the rule of a candidates file.
    description: str | None
    # The posts whose words are known, and the first of them. An undo has those of its job, or only
    # the one that it is about, as in `list_job_posts`.
    post_count: int
    first_post: SavedPost | None
    # Only for a revert, and only correct while it is a preview.
    blocks_to_delete: int | None
    counts: Mapping[ItemStatus, int]
    excluded: Mapping[Exclusion, int]
    # The accounts that the user followed before the start, and those of them that are pending.
    followed_count: int
    followed_pending_count: int
    # The accounts that the user may know.
    tie_counts: Mapping[ItemStatus, int]
    # Whether this job has posts or pages that can be collected again into a new preview.
    can_rerun: bool
    error: str | None
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    finish_estimate: datetime | None
    # For a preview, the time at which it would end if it started now.
    preview_estimate: datetime | None


@dataclass(frozen=True, kw_only=True)
class Report:
    """Every job of the ledger, and the rate limit as it stands at `now`."""

    now: datetime
    worker_error: str | None
    worker_error_at: datetime | None
    next_send_time: datetime | None
    jobs: tuple[JobReport, ...]
    # Whether the worker has found out at least once whom the user may know.
    are_ties_complete: bool


@dataclass(frozen=True, kw_only=True)
class Overview:
    """The jobs, who is signed in, and a sentence about the worker if it does not run."""

    report: Report
    sign_in: SignIn | None
    silence: str | None
    maximum_job_size: int


def read_overview(
    connection: sqlite3.Connection, settings: Settings, now: datetime, sign_in: SignIn | None
) -> Overview:
    """Read everything that a person or a program needs to follow the jobs.

    Raises OSError if the worker's heartbeat cannot be read.
    """
    caps = Caps(hourly=settings.hourly_cap, daily=settings.daily_cap)
    can_send = sign_in is not None and now < sign_in.ends_at
    return Overview(
        report=read_report(connection, caps, now, is_paused=not can_send),
        sign_in=sign_in,
        silence=describe_silence(settings.data_directory, now),
        maximum_job_size=settings.maximum_job_size,
    )


def read_report(
    connection: sqlite3.Connection, caps: Caps, now: datetime, *, is_paused: bool = False
) -> Report:
    """Read every job and the batch history in one transaction, and estimate when jobs end.

    While the jobs are paused for a sign-in, nobody knows when they end, so nothing is estimated.
    """
    with read_snapshot(connection):
        worker_error, worker_error_at = connection.execute(
            "SELECT worker_error, worker_error_at FROM ledger_meta"
        ).fetchone()
        job_rows = connection.execute(
            """
            SELECT id, action, status, reverts_job_id, error, started_at, finished_at,
                rule, blocks_to_delete, created_at
            FROM jobs ORDER BY id
            """
        ).fetchall()
        job_ids = [job_id for job_id, *_ in job_rows]
        counts, followed_counts = _read_item_counts(connection, job_ids)
        excluded = _read_exclusion_counts(connection, job_ids)
        tie_counts = _read_tie_counts(connection, job_ids)
        rerunnable_job_ids = find_rerunnable_job_ids(connection)
        ties_are_complete = are_ties_complete(connection)
        # With min(), SQLite takes the other columns from the row that has the minimum.
        posts = {
            job_id: (count, load_post(content))
            for job_id, count, content, _ in connection.execute(
                """
                SELECT jobs.id, count(*), posts.content, min(posts.id)
                FROM jobs JOIN posts ON posts.job_id = coalesce(jobs.reverts_job_id, jobs.id)
                WHERE posts.content <> 'null'
                    AND posts.id = coalesce(jobs.reverts_post_id, posts.id)
                GROUP BY jobs.id
                """
            )
        }
        history = read_history(connection, now)

    active_jobs = [
        (job_id, JobAction(action), counts[job_id][ItemStatus.PENDING])
        for job_id, action, status, *_ in job_rows
        if status in _ACTIVE_STATUSES
    ]
    finish_estimates, next_send_time = _estimate_sends(
        [] if is_paused else active_jobs, history, caps, now
    )

    previews = [
        (job_id, JobAction(action), blocks_to_delete or counts[job_id][ItemStatus.PENDING])
        for job_id, action, status, *_, blocks_to_delete, _ in job_rows
        if status == JobStatus.PREVIEW and not is_paused
    ]
    preview_estimates = {
        preview[0]: _estimate_sends([*active_jobs, preview], history, caps, now)[0][preview[0]]
        for preview in previews
        if preview[2] > 0
    }

    jobs = tuple(
        JobReport(
            job_id=job_id,
            action=JobAction(action),
            status=JobStatus(status),
            target_job_id=target_job_id,
            description=description,
            post_count=posts.get(job_id, (0, None))[0],
            first_post=posts.get(job_id, (0, None))[1],
            blocks_to_delete=blocks_to_delete,
            counts=counts[job_id],
            excluded=excluded[job_id],
            followed_count=sum(followed_counts[job_id].values()),
            followed_pending_count=followed_counts[job_id][ItemStatus.PENDING],
            tie_counts=tie_counts[job_id],
            can_rerun=job_id in rerunnable_job_ids,
            error=error,
            created_at=from_microseconds(created_at),
            started_at=_optional_time(started_at),
            finished_at=_optional_time(finished_at),
            finish_estimate=finish_estimates.get(job_id),
            preview_estimate=preview_estimates.get(job_id),
        )
        for (
            job_id,
            action,
            status,
            target_job_id,
            error,
            started_at,
            finished_at,
            description,
            blocks_to_delete,
            created_at,
        ) in job_rows
    )
    return Report(
        now=now,
        worker_error=worker_error,
        worker_error_at=_optional_time(worker_error_at),
        next_send_time=next_send_time,
        jobs=jobs,
        are_ties_complete=ties_are_complete,
    )


def describe_report(report: Report) -> str:
    """Describe the worker problem, the rate limit, and every job, one line each."""
    sections = [*_describe_worker_problem(report), *_describe_wait_to_send(report)]
    if report.jobs:
        sections.append("\n".join(_describe_job_line(job, report.now) for job in report.jobs))
    else:
        sections.append("There are no jobs.")
    return "\n\n".join(sections)


def describe_job(report: Report, job_id: int) -> str:
    """Describe one job in detail. Raises UnknownJobError if there is no such job."""
    job = find_job(report, job_id)
    sections: list[str] = []
    if job.status in (*_ACTIVE_STATUSES, JobStatus.CANCELLING):
        sections.extend(_describe_worker_problem(report))
    if job.status in _ACTIVE_STATUSES:
        sections.extend(_describe_wait_to_send(report))
    sections.append(_describe_job_line(job, report.now))

    details = _describe_times_and_error(job, report.now)
    if details:
        sections.append("\n".join(details))
    accounts = _describe_counts(job)
    if accounts:
        sections.append("\n".join(accounts))
    left_out = _describe_exclusions(job)
    if left_out:
        sections.append("\n".join(left_out))
    return "\n\n".join(sections)


def describe_overview(overview: Overview, job_id: int | None = None) -> str:
    """Describe the worker and the sign-in, and then all jobs, or one in detail.

    Raises UnknownJobError if there is no such job.
    """
    report = overview.report
    sections = [] if overview.silence is None else [overview.silence]
    if overview.sign_in is not None:
        sections.append(describe_sign_in(overview.sign_in, report.now))
    sections.append(describe_report(report) if job_id is None else describe_job(report, job_id))
    return "\n\n".join(sections)


def describe_sign_in(sign_in: SignIn, now: datetime) -> str:
    """Say who is signed in and until when, and what to do if that is soon or has passed."""
    handle, ends_at = sign_in.account.handle, sign_in.ends_at
    if ends_at <= now:
        return (
            f"The sign-in as {handle} ended at {_describe_time(ends_at, now)}. "
            "Run `bluesky-blocker sign-in` to sign in again."
        )
    text = f"Signed in as {handle} until {_describe_time(ends_at, now)}."
    if ends_at - now <= _SIGN_IN_WARNING_TIME:
        text += " Run `bluesky-blocker sign-in` before then."
    return text


def count_words(count: int, singular: str, plural: str) -> str:
    """Return a count with its noun, such as `1 account` or `1,234 accounts`."""
    return f"{count:,} {singular if count == 1 else plural}"


def _read_item_counts(
    connection: sqlite3.Connection, job_ids: Sequence[int]
) -> tuple[dict[int, dict[ItemStatus, int]], dict[int, dict[ItemStatus, int]]]:
    """Return the number of items of each job by status, and that of the followed accounts."""
    counts = {job_id: dict.fromkeys(ItemStatus, 0) for job_id in job_ids}
    followed_counts = {job_id: dict.fromkeys(ItemStatus, 0) for job_id in job_ids}
    rows = connection.execute(
        "SELECT job_id, status, count(*), sum(is_followed) FROM items GROUP BY job_id, status"
    )
    for job_id, status, count, followed_count in rows:
        counts[job_id][ItemStatus(status)] = count
        followed_counts[job_id][ItemStatus(status)] = followed_count
    return counts, followed_counts


def _read_tie_counts(
    connection: sqlite3.Connection, job_ids: Sequence[int]
) -> dict[int, dict[ItemStatus, int]]:
    tie_counts = {job_id: dict.fromkeys(ItemStatus, 0) for job_id in job_ids}
    rows = connection.execute(
        f"""
        SELECT job_id, status, count(*) FROM items JOIN ties ON ties.did = items.subject_did
        WHERE operation = 'create' AND {TIE_KIND} <> 'none' GROUP BY job_id, status
        """
    )
    for job_id, status, count in rows:
        tie_counts[job_id][ItemStatus(status)] = count
    return tie_counts


def _read_exclusion_counts(
    connection: sqlite3.Connection, job_ids: Sequence[int]
) -> dict[int, dict[Exclusion, int]]:
    excluded: dict[int, dict[Exclusion, int]] = {
        job_id: dict.fromkeys(Exclusion, 0) for job_id in job_ids
    }
    rows = connection.execute(
        """
        SELECT job_id, exclusion, count(*) FROM items
        WHERE exclusion IS NOT NULL GROUP BY job_id, exclusion
        """
    )
    for job_id, exclusion, count in rows:
        excluded[job_id][Exclusion(exclusion)] = count
    return excluded


def _estimate_sends(
    active_jobs: Sequence[tuple[int, JobAction, int]],
    history: Sequence[SentBatch],
    caps: Caps,
    now: datetime,
) -> tuple[dict[int, datetime], datetime | None]:
    """Send the pending items of the active jobs in imagination, the way the worker does.

    The shortest job goes first, as in `build_next_batch`. Return the time of the last batch
    of each job, and the time of the first batch. A job with nothing pending ends when its turn
    comes.
    """
    finish_estimates: dict[int, datetime] = {}
    next_send_time: datetime | None = None
    sent_batches = list(history)
    time = now
    for job_id, action, pending in sorted(active_jobs, key=lambda job: (job[2], job[0])):
        points_per_write = POINTS_PER_WRITE[action]
        items_left = pending
        while items_left > 0:
            size = choose_batch_size(items_left, points_per_write, caps)
            points = size * points_per_write
            time = find_next_send_time(sent_batches, points, caps, time)
            sent_batches.append(SentBatch(sent_at=time, points=points))
            if next_send_time is None:
                next_send_time = time
            items_left -= size
        finish_estimates[job_id] = time
    return finish_estimates, next_send_time


def _describe_worker_problem(report: Report) -> list[str]:
    if report.worker_error is None or report.worker_error_at is None:
        return []
    at = _describe_time(report.worker_error_at, report.now)
    return [f"Worker problem at {at}: {report.worker_error}"]


def _describe_wait_to_send(report: Report) -> list[str]:
    if report.next_send_time is None or report.next_send_time <= report.now:
        return []
    at = _describe_time(report.next_send_time, report.now)
    return [f"The rate limit has room for the next batch at {at}."]


def _describe_job_line(job: JobReport, now: datetime) -> str:
    if job.action == JobAction.BLOCK:
        header = f"Job {job.job_id} (block)"
    else:
        header = f"Job {job.job_id} (revert of job {job.target_job_id})"

    pending = job.counts[ItemStatus.PENDING]
    if job.status == JobStatus.PREVIEW:
        if job.action == JobAction.REVERT:
            if job.blocks_to_delete is None:
                return f"{header}: preview"
            blocks = count_words(job.blocks_to_delete, "block", "blocks")
            return f"{header}: preview, would delete {blocks}"
        return f"{header}: preview, would block {count_words(pending, 'account', 'accounts')}"

    total = sum(count for status, count in job.counts.items() if status != ItemStatus.SKIPPED)
    done = sum(
        job.counts[status]
        for status in (ItemStatus.APPLIED, ItemStatus.FAILED, ItemStatus.REVERTED)
    )
    parts = [f"{job.status.value}, {done:,} of {total:,} done"]
    failed = job.counts[ItemStatus.FAILED]
    if failed != 0:
        parts.append(f"{failed:,} failed")
    if job.finish_estimate is not None:
        parts.append(f"ends at about {_describe_time(job.finish_estimate, now)}")
    if job.counts[ItemStatus.IN_FLIGHT] != 0:
        parts.append("waiting for the result of a batch")
    return f"{header}: {', '.join(parts)}"


def _describe_times_and_error(job: JobReport, now: datetime) -> list[str]:
    lines: list[str] = []
    if job.started_at is not None:
        lines.append(f"Started: {_describe_time(job.started_at, now)}")
    if job.finished_at is not None:
        lines.append(f"Finished: {_describe_time(job.finished_at, now)}")
    if job.error is not None:
        lines.append(f"Error: {job.error}")
    return lines


def _describe_counts(job: JobReport) -> list[str]:
    """Return the count of each item state that is not zero, in the order of ItemStatus."""
    heading = "Accounts:" if job.action == JobAction.BLOCK else "Blocks:"
    lines = [
        f"  {status.value}: {job.counts[status]:,}"
        for status in ItemStatus
        # A block job shows its skipped accounts by reason, below.
        if not (job.action == JobAction.BLOCK and status == ItemStatus.SKIPPED)
        and job.counts[status] != 0
    ]
    return [heading, *lines] if lines else []


def _describe_exclusions(job: JobReport) -> list[str]:
    lines = [
        f"  {reason.value}: {count:,}"
        for reason, count in sorted(job.excluded.items())
        if count != 0
    ]
    return ["Left out:", *lines] if lines else []


def _describe_time(moment: datetime, now: datetime) -> str:
    """Return a time in UTC, with the wait until it if it is after `now`."""
    text = moment.strftime(_TIME_FORMAT)
    if moment <= now:
        return text
    return f"{text} (in {_describe_wait(moment - now)})"


def _describe_wait(wait: timedelta) -> str:
    """Return a wait in minutes, hours, or days, rounded up to a whole minute, hour, or day.

    The unit is chosen after rounding to minutes, so that 48 hours is shown as days.
    """
    minutes = _ceiling_count(wait, _MINUTE)
    if minutes < 60:
        return f"{minutes} min"
    if minutes < 48 * 60:
        hours, rest_minutes = divmod(minutes, 60)
        return f"{hours} h" if rest_minutes == 0 else f"{hours} h {rest_minutes} min"
    days, rest_hours = divmod(_ceiling_count(wait, _HOUR), 24)
    return f"{days} d" if rest_hours == 0 else f"{days} d {rest_hours} h"


def _ceiling_count(duration: timedelta, unit: timedelta) -> int:
    return -((-duration) // unit)


def _optional_time(microseconds: int | None) -> datetime | None:
    return None if microseconds is None else from_microseconds(microseconds)


def find_job(report: Report, job_id: int) -> JobReport:
    """Return one job of a report. Raises UnknownJobError if there is no such job."""
    for job in report.jobs:
        if job.job_id == job_id:
            return job
    raise UnknownJobError(f"there is no job {job_id}")
