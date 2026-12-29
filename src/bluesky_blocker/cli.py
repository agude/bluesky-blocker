"""Command-line interface for bluesky-blocker."""

import argparse
import logging
import os
import sqlite3
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path

from bluesky_blocker import __version__
from bluesky_blocker.account_access import AccountAccess
from bluesky_blocker.candidates import (
    CandidatesError,
    normalize_account,
    parse_account_list,
    parse_candidates,
)
from bluesky_blocker.clock import Clock, SystemClock
from bluesky_blocker.config import Settings, SettingsError, read_settings
from bluesky_blocker.exclusions import Choice, Exclusion
from bluesky_blocker.health import describe_silence
from bluesky_blocker.identity import IdentityError
from bluesky_blocker.jobs import (
    JobError,
    JobItem,
    JobSummary,
    cancel_job,
    find_did,
    list_items,
    preview_accounts,
    preview_candidates,
    read_action,
    require_action,
    require_started,
    require_status,
    resume_job,
    set_choice,
    start_job,
    summarize_job,
)
from bluesky_blocker.ledger import ItemStatus, JobAction, JobStatus, LedgerError, open_ledger
from bluesky_blocker.limits import Caps
from bluesky_blocker.rebuild import RebuiltJob, SharedTime, find_shared_times, rebuild_job
from bluesky_blocker.reverts import RevertSummary, preview_revert, resume_revert, start_revert
from bluesky_blocker.status import count_words, describe_job, describe_report, read_report
from bluesky_blocker.worker import LEDGER_FILE, WorkerRunningError, run_worker
from bluesky_blocker.xrpc import XrpcClient, XrpcError

# Errors that the user can fix. Any other exception is a bug, and its traceback must show.
_USER_ERRORS = (
    SettingsError,
    CandidatesError,
    JobError,
    LedgerError,
    IdentityError,
    XrpcError,
    OSError,
    UnicodeDecodeError,
    sqlite3.OperationalError,
)


@dataclass(frozen=True, kw_only=True)
class _Session:
    """What a command needs: the ledger, the settings, the client, and the clock."""

    connection: sqlite3.Connection
    settings: Settings
    client: XrpcClient
    clock: Clock


def build_parser() -> argparse.ArgumentParser:
    """Build the argument parser for bluesky-blocker."""
    parser = argparse.ArgumentParser(
        prog="bluesky-blocker",
        description="Block large lists of Bluesky accounts within the rate limits, and undo any run.",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    commands = parser.add_subparsers(dest="command", required=True, metavar="COMMAND")
    _add_preview_command(commands)
    _add_items_command(commands)
    _add_status_command(commands)
    _add_choice_command(commands, "select", Choice.SELECTED)
    _add_choice_command(commands, "deselect", Choice.DESELECTED)
    _add_start_command(commands)
    _add_cancel_command(commands)
    _add_resume_command(commands)
    _add_revert_command(commands)
    _add_rebuild_command(commands)
    commands.add_parser("worker", help="carry out the queued jobs, until the process is stopped")
    commands.add_parser(
        "healthcheck",
        help="exit with 0 if the worker has checked in within the last 5 minutes",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run bluesky-blocker with the real network and clock, and return its exit status."""
    clock = SystemClock()
    return run(argv, os.environ, XrpcClient(clock), clock)


def run(
    argv: Sequence[str] | None,
    environment: Mapping[str, str],
    client: XrpcClient,
    clock: Clock,
) -> int:
    """Run one command and return its exit status.

    The client and the clock are passed in so that tests can replace them. The worker makes its
    own.
    """
    arguments = build_parser().parse_args(argv)
    if arguments.command == "worker":
        return _run_worker(environment)
    if arguments.command == "healthcheck":
        return _run_healthcheck(environment, clock)
    try:
        settings = read_settings(environment)
        ledger_path = settings.data_directory / LEDGER_FILE
        with closing(open_ledger(ledger_path, clock.now())) as connection:
            session = _Session(connection=connection, settings=settings, client=client, clock=clock)
            command: Callable[[argparse.Namespace, _Session], int] = arguments.handle_command
            return command(arguments, session)
    except KeyboardInterrupt:
        return 130
    except _USER_ERRORS as error:
        return _report_error(error)


def _run_worker(environment: Mapping[str, str]) -> int:
    try:
        settings = read_settings(environment)
        _show_worker_messages()
        run_worker(settings)
    except KeyboardInterrupt:
        return 130
    # Any other error, such as a full disk, ends a run of days, so its traceback must show.
    except (SettingsError, WorkerRunningError, LedgerError) as error:
        return _report_error(error)
    return 0


def _run_healthcheck(environment: Mapping[str, str], clock: Clock) -> int:
    """Return 0 if the worker has checked in recently. The ledger is never opened."""
    try:
        settings = read_settings(environment)
        silence = describe_silence(settings.data_directory, clock.now())
    except _USER_ERRORS as error:
        return _report_error(error)
    if silence is None:
        return 0
    print(f"bluesky-blocker: {silence}", file=sys.stderr)
    return 1


def _show_worker_messages() -> None:
    """Write the messages of this package to standard error, with the time in UTC.

    Other loggers stay as they are. At this level, httpx logs every address, and some of them
    contain the account's DID.
    """
    formatter = logging.Formatter("%(asctime)s %(levelname)s %(message)s", "%Y-%m-%dT%H:%M:%SZ")
    formatter.converter = time.gmtime
    handler = logging.StreamHandler()
    handler.setFormatter(formatter)
    package_logger = logging.getLogger("bluesky_blocker")
    package_logger.addHandler(handler)
    package_logger.setLevel(logging.INFO)


def _report_error(error: Exception) -> int:
    """Show an error that the user can fix, and return the exit status for it."""
    print(f"bluesky-blocker: {error}", file=sys.stderr)
    return 1


def _add_preview_command(commands: "argparse._SubParsersAction[argparse.ArgumentParser]") -> None:
    preview = commands.add_parser(
        "preview", help="save a job for a list of accounts, and show what it would block"
    )
    preview.add_argument(
        "--dids", action="store_true", help="read a plain list with one DID or handle per line"
    )
    preview.add_argument(
        "--include-followed",
        action="store_true",
        help="also block the accounts that you follow, which are left out otherwise",
    )
    preview.add_argument(
        "file", metavar="FILE", help="a candidates file, or a list with --dids; - is stdin"
    )
    preview.set_defaults(handle_command=_run_preview)


def _run_preview(arguments: argparse.Namespace, session: _Session) -> int:
    # Read and parse the whole input before the first request.
    text = _read_input(arguments.file)
    access = _account_access(session)
    if arguments.dids:
        entries = parse_account_list(text)
        accounts = access.resolve_accounts(entries)
        current = access.list_current()
        summary = preview_accounts(
            session.connection,
            accounts,
            current.lists,
            session.clock.now(),
            include_followed=arguments.include_followed,
        )
    else:
        candidates = parse_candidates(text)
        current = access.list_current()
        summary = preview_candidates(
            session.connection,
            candidates,
            current.lists,
            session.clock.now(),
            include_followed=arguments.include_followed,
        )
    print(describe_preview(summary))
    return 0


def describe_preview(summary: JobSummary) -> str:
    """Describe a preview job: what it would block, why accounts are left out, and how to start it."""
    accounts = count_words(summary.accounts_to_block, "account", "accounts")
    sections = [f"Job {summary.job_id} would block {accounts}."]

    left_out_lines = [
        f"  {reason}: {count:,}" for reason, count in sorted(summary.excluded.items()) if count > 0
    ]
    if left_out_lines:
        sections.append("\n".join(["Left out:", *left_out_lines]))

    if summary.followed:
        followed_lines = [f"  {_describe_followed(item)}" for item in summary.followed]
        sections.append(
            "\n".join(
                [
                    f"You follow {len(summary.followed):,} of the accounts in this list:",
                    *followed_lines,
                ]
            )
        )

    sections.append(
        f"To block these accounts: bluesky-blocker start {summary.job_id} "
        f"--expect {summary.accounts_to_block}"
    )
    return "\n\n".join(sections)


def _describe_followed(item: JobItem) -> str:
    name = item.did if item.handle is None else f"{item.handle} ({item.did})"
    outcome = "will be blocked" if item.status == ItemStatus.PENDING else "left out"
    return f"{name}: {outcome}"


def describe_revert(target_job_id: int, summary: RevertSummary) -> str:
    """Describe a revert preview: what it would delete, what other jobs keep, and how to start it."""
    deletes = count_words(summary.records_to_delete, "block", "blocks")
    sections = [f"Job {summary.job_id} would delete {deletes} to revert job {target_job_id}."]

    if summary.records_of_other_jobs > 0:
        sections.append(f"Other jobs own {summary.records_of_other_jobs:,} of these blocks.")
    if summary.records_to_hand_over > 0:
        kept = count_words(summary.records_to_hand_over, "more block", "more blocks")
        sections.append(f"{kept} would stay, because other jobs block the same accounts.")

    sections.append(
        f"To delete these blocks: bluesky-blocker start {summary.job_id} "
        f"--expect {summary.records_to_delete}"
    )
    return "\n\n".join(sections)


def describe_shared_times(shared_times: Sequence[SharedTime]) -> str:
    """Describe the creation times that several blocks share, and the job that has each one."""
    if not shared_times:
        return "No creation time is shared by several blocks."

    lines = []
    for shared_time in shared_times:
        blocks = count_words(shared_time.block_count, "block", "blocks")
        lines.append(f"  {shared_time.created_at}: {blocks}{_describe_owner(shared_time)}")
    return "\n\n".join(
        [
            "These creation times are shared by several blocks:",
            "\n".join(lines),
            "To get the lost blocks of one time back: bluesky-blocker rebuild --created-at TIME",
        ]
    )


def _describe_owner(shared_time: SharedTime) -> str:
    if shared_time.job_id is None:
        return ", lost"
    if shared_time.lost_count == 0:
        return f", job {shared_time.job_id}"
    return f", job {shared_time.job_id}, which has lost {shared_time.lost_count:,} of them"


def describe_rebuilt_job(rebuilt: RebuiltJob, created_at: str) -> str:
    """Describe a rebuilt job: what it now has, what is lost, and how to undo it."""
    blocks = count_words(rebuilt.block_count, "lost block", "lost blocks")
    verb = "was" if rebuilt.block_count == 1 else "were"
    sections = [f"Job {rebuilt.job_id} now has the {blocks} that {verb} created at {created_at}."]
    if rebuilt.is_new:
        sections.append(
            "The posts and the reasons for these blocks are lost. If a block was handed over "
            "to another job, it is in the job that created it."
        )
    sections.append(f"To undo this job, save a preview: bluesky-blocker revert {rebuilt.job_id}")
    return "\n\n".join(sections)


def _add_items_command(commands: "argparse._SubParsersAction[argparse.ArgumentParser]") -> None:
    items = commands.add_parser("items", help="list the accounts of a job, with their status")
    items.add_argument("job", metavar="JOB", type=int)
    items.add_argument(
        "--excluded",
        metavar="REASON",
        choices=[reason.value for reason in Exclusion],
        help="list only the accounts that were left out for this reason",
    )
    items.set_defaults(handle_command=_run_items)


def _run_items(arguments: argparse.Namespace, session: _Session) -> int:
    exclusion = None if arguments.excluded is None else Exclusion(arguments.excluded)
    for item in list_items(session.connection, arguments.job, exclusion):
        columns = [_or_dash(item.did), _or_dash(item.handle), item.status, _or_dash(item.exclusion)]
        print("\t".join(columns))
    return 0


def _add_status_command(commands: "argparse._SubParsersAction[argparse.ArgumentParser]") -> None:
    status = commands.add_parser(
        "status", help="show every job, the rate limit, and any worker problem"
    )
    status.add_argument(
        "job", metavar="JOB", type=int, nargs="?", help="show one job in detail instead"
    )
    status.set_defaults(handle_command=_run_status)


def _run_status(arguments: argparse.Namespace, session: _Session) -> int:
    silence = describe_silence(session.settings.data_directory, session.clock.now())
    if silence is not None:
        print(silence)
        print()
    caps = Caps(hourly=session.settings.hourly_cap, daily=session.settings.daily_cap)
    report = read_report(session.connection, caps, session.clock.now())
    if arguments.job is None:
        print(describe_report(report))
    else:
        print(describe_job(report, arguments.job))
    return 0


def _add_choice_command(
    commands: "argparse._SubParsersAction[argparse.ArgumentParser]", name: str, choice: Choice
) -> None:
    command = commands.add_parser(name, help=f"{name} an account of a preview")
    command.add_argument("job", metavar="JOB", type=int)
    command.add_argument("account", metavar="ACCOUNT", help="a DID or a handle")
    command.set_defaults(handle_command=_run_choice, choice=choice)


def _run_choice(arguments: argparse.Namespace, session: _Session) -> int:
    connection = session.connection
    did = _find_account_did(connection, arguments.job, arguments.account)
    set_choice(connection, arguments.job, did, arguments.choice)
    # The count depends on the exclusions only, not on the followed accounts.
    count = summarize_job(connection, arguments.job, frozenset()).accounts_to_block
    print(f"Job {arguments.job} would now block {count_words(count, 'account', 'accounts')}.")
    return 0


def _find_account_did(connection: sqlite3.Connection, job_id: int, account: str) -> str:
    """Return the DID that a DID or a handle names, in the job. A handle is never looked up online."""
    normalized = normalize_account(account)
    if normalized is None:
        raise CandidatesError(f"{account!r} is not a valid DID or handle")
    if ":" in normalized:
        return normalized
    return find_did(connection, job_id, normalized)


def _add_start_command(commands: "argparse._SubParsersAction[argparse.ArgumentParser]") -> None:
    start = commands.add_parser("start", help="queue a job, if it has the expected number")
    start.add_argument("job", metavar="JOB", type=int)
    start.add_argument(
        "--expect",
        metavar="N",
        type=int,
        required=True,
        help="the number that the preview showed",
    )
    start.set_defaults(handle_command=_run_start)


def _run_start(arguments: argparse.Namespace, session: _Session) -> int:
    connection = session.connection
    job_id = arguments.job
    # Refuse before the listing, which takes minutes.
    require_status(connection, job_id, JobStatus.PREVIEW)
    action = read_action(connection, job_id)

    current = _account_access(session).list_current()
    now = session.clock.now()
    if action == JobAction.BLOCK:
        start_job(connection, job_id, current.lists, now, expected_count=arguments.expect)
        accounts = count_words(arguments.expect, "account", "accounts")
        print(f"Job {job_id} is queued to block {accounts}.")
    else:
        start_revert(
            connection,
            job_id,
            current.lists,
            now,
            listing_began_at=current.began_at,
            expected_count=arguments.expect,
        )
        blocks = count_words(arguments.expect, "block", "blocks")
        print(f"Job {job_id} is queued to delete {blocks}.")
    return 0


def _add_cancel_command(commands: "argparse._SubParsersAction[argparse.ArgumentParser]") -> None:
    cancel = commands.add_parser("cancel", help="stop a job that is not finished")
    cancel.add_argument("job", metavar="JOB", type=int)
    cancel.set_defaults(handle_command=_run_cancel)


def _run_cancel(arguments: argparse.Namespace, session: _Session) -> int:
    status = cancel_job(session.connection, arguments.job, session.clock.now())
    if status == JobStatus.CANCELLING:
        print(
            f"Job {arguments.job} is cancelling. "
            "It ends when the result of its last batch is known."
        )
    else:
        print(f"Job {arguments.job} is cancelled.")
    return 0


def _add_resume_command(commands: "argparse._SubParsersAction[argparse.ArgumentParser]") -> None:
    resume = commands.add_parser("resume", help="queue a cancelled or failed job again")
    resume.add_argument("job", metavar="JOB", type=int)
    resume.set_defaults(handle_command=_run_resume)


def _run_resume(arguments: argparse.Namespace, session: _Session) -> int:
    connection = session.connection
    job_id = arguments.job
    # Refuse before the listing, which takes minutes.
    require_started(connection, job_id, JobStatus.CANCELLED, JobStatus.FAILED)
    action = read_action(connection, job_id)

    current = _account_access(session).list_current()
    if action == JobAction.BLOCK:
        resume_job(connection, job_id, current.lists)
    else:
        resume_revert(connection, job_id, current.lists, listing_began_at=current.began_at)
    print(f"Job {job_id} is queued again.")
    return 0


def _add_revert_command(commands: "argparse._SubParsersAction[argparse.ArgumentParser]") -> None:
    revert = commands.add_parser("revert", help="save a preview of a revert, which deletes nothing")
    revert.add_argument("job", metavar="JOB", type=int)
    revert.add_argument(
        "--post",
        metavar="URL",
        help="revert only the accounts that this post brought into the job",
    )
    revert.add_argument(
        "--include-overlapping",
        action="store_true",
        help="also delete the blocks that other jobs own for the same accounts",
    )
    revert.set_defaults(handle_command=_run_revert)


def _run_revert(arguments: argparse.Namespace, session: _Session) -> int:
    connection = session.connection
    job_id = arguments.job
    # Refuse before the listing, which takes minutes.
    require_started(connection, job_id, JobStatus.COMPLETED, JobStatus.CANCELLED, JobStatus.FAILED)
    require_action(connection, job_id, JobAction.BLOCK)

    current = _account_access(session).list_current()
    summary = preview_revert(
        connection,
        job_id,
        current.lists,
        session.clock.now(),
        listing_began_at=current.began_at,
        post_url=arguments.post,
        include_overlapping=arguments.include_overlapping,
    )
    print(describe_revert(job_id, summary))
    return 0


def _add_rebuild_command(commands: "argparse._SubParsersAction[argparse.ArgumentParser]") -> None:
    rebuild = commands.add_parser(
        "rebuild", help="get a lost job back from the blocks on the account"
    )
    rebuild.add_argument(
        "--created-at",
        metavar="TIME",
        help="save the lost blocks created at this time in a job; without it, list the times",
    )
    rebuild.set_defaults(handle_command=_run_rebuild)


def _run_rebuild(arguments: argparse.Namespace, session: _Session) -> int:
    blocks = _account_access(session).list_blocks()
    if arguments.created_at is None:
        print(describe_shared_times(find_shared_times(session.connection, blocks)))
        return 0
    rebuilt = rebuild_job(session.connection, blocks, arguments.created_at, session.clock.now())
    print(describe_rebuilt_job(rebuilt, arguments.created_at))
    return 0


def _account_access(session: _Session) -> AccountAccess:
    return AccountAccess(session.connection, session.settings, session.client, session.clock, _show)


def _or_dash(value: str | None) -> str:
    return "-" if value is None else str(value)


def _read_input(file: str) -> str:
    if file == "-":
        return sys.stdin.buffer.read().decode("utf-8")
    return Path(file).read_text(encoding="utf-8")


def _show(line: str) -> None:
    print(line, file=sys.stderr)
