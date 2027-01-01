"""Command-line interface for bluesky-blocker."""

import argparse
import json
import logging
import os
import sqlite3
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from contextlib import closing
from dataclasses import dataclass
from functools import partial
from pathlib import Path

from bluesky_blocker import __version__
from bluesky_blocker.account_access import AccountAccess
from bluesky_blocker.account_connection import connect_account, disconnect_account
from bluesky_blocker.api_tokens import create_token, list_tokens, revoke_token
from bluesky_blocker.browser_access import describe_identity_client, end_all_sessions
from bluesky_blocker.candidates import CandidatesError, normalize_account
from bluesky_blocker.clock import Clock, SystemClock
from bluesky_blocker.config import (
    WEB_ORIGIN_VARIABLE,
    Settings,
    SettingsError,
    read_settings,
    read_web_settings,
)
from bluesky_blocker.connections import describe_connect_client, make_connect_client
from bluesky_blocker.documents import (
    Document,
    make_account_document,
    make_choice_document,
    make_items_document,
    make_job_status_document,
    make_new_token_document,
    make_outcome_document,
    make_posts_document,
    make_rebuilt_job_document,
    make_shared_times_document,
    make_sign_in_document,
    make_status_document,
    make_tokens_document,
)
from bluesky_blocker.errors import (
    USER_ERRORS,
    NoTerminalError,
    WebNotInstalledError,
    make_error_document,
)
from bluesky_blocker.exclusions import Choice, Exclusion
from bluesky_blocker.health import describe_silence
from bluesky_blocker.job_posts import JobPost, list_job_posts
from bluesky_blocker.jobs import (
    ItemFilter,
    JobItem,
    JobSummary,
    TieKind,
    cancel_job,
    find_did,
    find_items,
    read_item_page,
    set_choices,
)
from bluesky_blocker.ledger import (
    ItemStatus,
    JobAction,
    JobStatus,
    LedgerError,
    TaskStatus,
    open_ledger,
)
from bluesky_blocker.oauth import PendingSignIn, SignInError, WrongAddressError, read_code
from bluesky_blocker.operations import (
    CollectRequest,
    Outcome,
    PreviewRequest,
    QueuedJob,
    Request,
    ResumeRequest,
    RevertRequest,
    StartRequest,
    carry_out,
    check_request,
    find_accounts_to_check,
    resolve_accounts,
)
from bluesky_blocker.rebuild import RebuiltJob, SharedTime, find_shared_times, rebuild_job
from bluesky_blocker.reverts import RevertSummary
from bluesky_blocker.session_file import SessionFile
from bluesky_blocker.status import (
    count_words,
    describe_overview,
    describe_sign_in,
    read_overview,
)
from bluesky_blocker.tasks import (
    Task,
    TaskProgress,
    TaskStep,
    add_task,
    list_tasks,
    make_task_document,
    make_tasks_document,
    read_task,
)
from bluesky_blocker.worker import LEDGER_FILE, WorkerRunningError, run_worker
from bluesky_blocker.xrpc import XrpcClient

# These commands run until they are stopped, or answer only with their exit status.
_COMMANDS_WITHOUT_JSON = frozenset({"worker", "web", "healthcheck"})
# These commands read from Bluesky, which can take minutes for a large page.
_BACKGROUND_COMMANDS = ("preview", "collect", "start", "resume", "revert")

# How many tasks `task` lists. All that still wait are always there.
_TASK_COUNT = 20

_COLLECTED_ACCOUNTS = {
    "author": "a post",
    "likers": "a post",
    "reposters": "a post",
    "followers": "a profile",
    "members": "a list",
}


@dataclass(frozen=True, kw_only=True)
class _Session:
    """What a command needs: the ledger, the settings, the client, and the clock."""

    connection: sqlite3.Connection
    settings: Settings
    environment: Mapping[str, str]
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
    _add_sign_in_command(commands)
    _add_sign_out_command(commands)
    _add_preview_command(commands)
    _add_collect_command(commands)
    _add_items_command(commands)
    _add_posts_command(commands)
    _add_status_command(commands)
    _add_choice_command(commands, "select", Choice.SELECTED, "block accounts of a preview")
    _add_choice_command(commands, "deselect", Choice.DESELECTED, "leave accounts out of a preview")
    _add_choice_command(commands, "clear-choice", None, "undo select or deselect")
    _add_start_command(commands)
    _add_cancel_command(commands)
    _add_resume_command(commands)
    _add_revert_command(commands)
    _add_rebuild_command(commands)
    _add_task_command(commands)
    _add_token_commands(commands)
    _add_web_command(commands)
    commands.add_parser("worker", help="carry out the queued jobs, until the process is stopped")
    commands.add_parser(
        "healthcheck",
        help="exit with 0 if the worker has checked in within the last 5 minutes",
    )
    for name in _BACKGROUND_COMMANDS:
        commands.choices[name].add_argument(
            "--background",
            action="store_true",
            help="leave the work to the worker, and print the number of its task at once",
        )
    for name, command in commands.choices.items():
        if name not in _COMMANDS_WITHOUT_JSON:
            command.add_argument(
                "--json",
                dest="wants_json",
                action="store_true",
                help="print the result, or the error, as one JSON object",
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
    if arguments.command == "web":
        return _run_web(arguments, environment)
    if arguments.command == "healthcheck":
        return _run_healthcheck(environment, clock)
    try:
        settings = read_settings(environment)
        ledger_path = settings.data_directory / LEDGER_FILE
        with closing(open_ledger(ledger_path, clock.now())) as connection:
            session = _Session(
                connection=connection,
                settings=settings,
                environment=environment,
                client=client,
                clock=clock,
            )
            command: Callable[[argparse.Namespace, _Session], int] = arguments.handle_command
            return command(arguments, session)
    except KeyboardInterrupt:
        return 130
    except USER_ERRORS as error:
        if arguments.wants_json:
            print(json.dumps({"error": make_error_document(error)}))
            return 1
        return _report_error(error)


def _run_worker(environment: Mapping[str, str]) -> int:
    try:
        settings = read_settings(environment)
        web_settings = read_web_settings(environment)
        _show_worker_messages()
        run_worker(settings, web_settings)
    except KeyboardInterrupt:
        return 130
    # Any other error, such as a full disk, ends a run of days, so its traceback must show.
    except (SettingsError, WorkerRunningError, LedgerError) as error:
        return _report_error(error)
    return 0


def _run_web(arguments: argparse.Namespace, environment: Mapping[str, str]) -> int:
    try:
        settings = read_settings(environment)
        web_settings = read_web_settings(environment)
        try:
            from bluesky_blocker.web import run_web
        except ModuleNotFoundError as error:
            raise WebNotInstalledError(
                f"{error.name} is missing. Install the package as bluesky-blocker[web]"
            ) from error
        run_web(settings, web_settings, arguments.host, arguments.port)
    except KeyboardInterrupt:
        return 130
    except USER_ERRORS as error:
        return _report_error(error)
    return 0


def _run_healthcheck(environment: Mapping[str, str], clock: Clock) -> int:
    """Return 0 if the worker has checked in recently. The ledger is never opened."""
    try:
        settings = read_settings(environment)
        silence = describe_silence(settings.data_directory, clock.now())
    except USER_ERRORS as error:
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


def _add_sign_in_command(commands: "argparse._SubParsersAction[argparse.ArgumentParser]") -> None:
    sign_in = commands.add_parser("sign-in", help="let this program block from your account")
    sign_in.add_argument(
        "account",
        metavar="HANDLE",
        nargs="?",
        help="the handle of your account, which only the first sign-in needs",
    )
    sign_in.set_defaults(handle_command=_run_sign_in)


def _run_sign_in(arguments: argparse.Namespace, session: _Session) -> int:
    if not sys.stdin.isatty():
        raise NoTerminalError("sign-in needs a person at a terminal")
    oauth_session = connect_account(
        session.connection,
        SessionFile(session.settings.data_directory),
        session.client,
        session.clock,
        arguments.account,
        _ask_for_code,
    )
    _print_result(
        arguments,
        describe_sign_in(oauth_session.sign_in, session.clock.now()),
        make_sign_in_document(oauth_session.sign_in),
    )
    return 0


def _ask_for_code(pending: PendingSignIn) -> str:
    """Show the link, and ask for the address until it is the right one.

    Raises SignInError if the sign-in was refused, or if the input ends.
    """
    _show(
        f"Sign in as {pending.account.handle}, to create and delete blocks.\n\n"
        "1. Open this link on any device, and approve:\n\n"
        f"{pending.link}\n\n"
        "2. The browser then shows an error page. That is expected.\n"
        "   Copy the whole address of that page, and paste it here.\n"
    )
    while True:
        print("Address: ", end="", file=sys.stderr, flush=True)
        line = sys.stdin.readline()
        if not line:
            raise SignInError("no address was given")
        try:
            return read_code(pending, line)
        except WrongAddressError as error:
            _show(f"\nThat did not work: {error}. Try again with the same link.\n")


def _add_sign_out_command(commands: "argparse._SubParsersAction[argparse.ArgumentParser]") -> None:
    sign_out = commands.add_parser("sign-out", help="end the sign-in, and delete it")
    sign_out.set_defaults(handle_command=_run_sign_out)


def _run_sign_out(arguments: argparse.Namespace, session: _Session) -> int:
    account = disconnect_account(
        session.connection,
        SessionFile(session.settings.data_directory),
        session.client,
        session.clock,
    )
    _print_result(arguments, f"Signed out {account.handle}.", make_account_document(account))
    return 0


def _add_preview_command(commands: "argparse._SubParsersAction[argparse.ArgumentParser]") -> None:
    preview = commands.add_parser(
        "preview", help="save a job for a list of accounts, and show what it would block"
    )
    preview.add_argument(
        "--dids", action="store_true", help="read a plain list with one DID or handle per line"
    )
    _add_include_followed_option(preview)
    preview.add_argument(
        "file", metavar="FILE", help="a candidates file, or a list with --dids; - is stdin"
    )
    preview.set_defaults(handle_command=_run_preview)


def _run_preview(arguments: argparse.Namespace, session: _Session) -> int:
    request = PreviewRequest(
        text=_read_input(arguments.file),
        is_plain_list=arguments.dids,
        include_followed=arguments.include_followed,
    )
    return _run_operation(arguments, session, request)


def _add_collect_command(commands: "argparse._SubParsersAction[argparse.ArgumentParser]") -> None:
    collect = commands.add_parser(
        "collect", help="save a job for the accounts of a post, a profile, or a list"
    )
    collect.add_argument("url", metavar="URL", help="the address of the page on bsky.app")
    for name, page in _COLLECTED_ACCOUNTS.items():
        collect.add_argument(f"--{name}", action="store_true", help=f"the {name} of {page}")
    _add_include_followed_option(collect)
    collect.set_defaults(handle_command=_run_collect)


def _run_collect(arguments: argparse.Namespace, session: _Session) -> int:
    request = CollectRequest(
        url=arguments.url,
        author=arguments.author,
        likers=arguments.likers,
        reposters=arguments.reposters,
        followers=arguments.followers,
        members=arguments.members,
        include_followed=arguments.include_followed,
    )
    return _run_operation(arguments, session, request)


def _add_include_followed_option(command: argparse.ArgumentParser) -> None:
    command.add_argument(
        "--include-followed",
        action="store_true",
        help="also block the accounts that you follow, which are left out otherwise",
    )


def _run_operation(arguments: argparse.Namespace, session: _Session, request: Request) -> int:
    """Read the account and do what the request asks for, or leave both to the worker."""
    if arguments.background:
        task_id = add_task(session.connection, request, session.clock.now())
        _print_result(
            arguments,
            f"Task {task_id} waits for the worker. "
            f"To see its result: bluesky-blocker task {task_id}",
            make_task_document(read_task(session.connection, task_id)),
        )
        return 0
    check_request(session.connection, request)
    access = _account_access(session)
    accounts = resolve_accounts(
        request,
        access.find_dids,
        partial(access.collect, maximum_count=session.settings.maximum_search_size),
        connection=session.connection,
        maximum_search_size=session.settings.maximum_search_size,
    )
    current = access.read_current(find_accounts_to_check(session.connection, request, accounts))
    outcome = carry_out(
        session.connection,
        request,
        current,
        session.clock.now(),
        accounts=accounts,
        maximum_job_size=session.settings.maximum_job_size,
    )
    _print_result(
        arguments, describe_outcome(request, outcome), make_outcome_document(request, outcome)
    )
    return 0


def _print_result(arguments: argparse.Namespace, text: str, document: Document) -> None:
    print(json.dumps(document) if arguments.wants_json else text)


def describe_outcome(request: Request, outcome: Outcome) -> str:
    """Describe what an operation did, and what to do next."""
    match request, outcome:
        case _, JobSummary():
            return describe_preview(outcome)
        case RevertRequest(job_id=target_job_id), RevertSummary():
            return describe_revert(target_job_id, outcome)
        case StartRequest(expected_count=count), QueuedJob(action=JobAction.BLOCK):
            accounts = count_words(count, "account", "accounts")
            return f"Job {request.job_id} is queued to block {accounts}."
        case StartRequest(expected_count=count), QueuedJob():
            blocks = count_words(count, "block", "blocks")
            return f"Job {request.job_id} is queued to delete {blocks}."
        case ResumeRequest(job_id=job_id), QueuedJob():
            return f"Job {job_id} is queued again."
        case _:
            raise AssertionError(f"{type(outcome).__name__} is not the outcome of this request")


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

    if summary.tie_count > 0:
        sections.append(
            f"You may know {summary.tie_count:,} of the accounts that it would block. "
            f"To list them: bluesky-blocker items {summary.job_id} --status pending --tie any"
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


def _add_posts_command(commands: "argparse._SubParsersAction[argparse.ArgumentParser]") -> None:
    posts = commands.add_parser("posts", help="show the posts whose likers or reposters a job has")
    posts.add_argument("job", metavar="JOB", type=int)
    posts.set_defaults(handle_command=_run_posts)


def _run_posts(arguments: argparse.Namespace, session: _Session) -> int:
    posts = list_job_posts(session.connection, arguments.job)
    text = "\n\n".join(_describe_post(post) for post in posts) or "No post is saved for this job."
    _print_result(arguments, text, make_posts_document(arguments.job, posts))
    return 0


def _describe_post(post: JobPost) -> str:
    content = post.content
    # A stranger wrote it, and a terminal obeys some characters that are not printable.
    words = "".join(char if char.isprintable() else " " for char in content.text)
    handle = content.author_handle
    author = handle if handle and handle.isprintable() else content.author_did
    return f"{post.url}\n{author}: {words}"


def _add_items_command(commands: "argparse._SubParsersAction[argparse.ArgumentParser]") -> None:
    items = commands.add_parser("items", help="list the accounts of a job, with their status")
    items.add_argument("job", metavar="JOB", type=int)
    items.add_argument(
        "--excluded",
        metavar="REASON",
        choices=[reason.value for reason in Exclusion],
        help="list only the accounts that were left out for this reason",
    )
    items.add_argument(
        "--status",
        choices=[status.value for status in ItemStatus],
        help="list only the accounts with this status",
    )
    items.add_argument(
        "--followed",
        action="store_true",
        help="list only the accounts that you followed before the job started",
    )
    items.add_argument(
        "--tie",
        choices=[kind.value for kind in TieKind],
        help="list only the accounts that you may know, directly, through your circle, or by any "
        "tie, or only the others",
    )
    items.add_argument(
        "--limit", metavar="N", type=_positive_number, help="list at most this many accounts"
    )
    items.add_argument(
        "--after",
        metavar="CURSOR",
        type=int,
        default=0,
        help="go on after an earlier list, with its next_cursor",
    )
    items.set_defaults(handle_command=_run_items)


def _run_items(arguments: argparse.Namespace, session: _Session) -> int:
    page = read_item_page(
        session.connection,
        arguments.job,
        ItemFilter(
            status=None if arguments.status is None else ItemStatus(arguments.status),
            exclusion=None if arguments.excluded is None else Exclusion(arguments.excluded),
            is_followed=True if arguments.followed else None,
            tie=None if arguments.tie is None else TieKind(arguments.tie),
        ),
        cursor=arguments.after,
        limit=arguments.limit,
    )
    if arguments.wants_json:
        print(json.dumps(make_items_document(arguments.job, page)))
        return 0
    for item in page.items:
        columns = [_or_dash(item.did), _or_dash(item.handle), item.status, _or_dash(item.exclusion)]
        print("\t".join(columns))
    if page.next_cursor is not None:
        _show(f"There are more accounts. To list them, add: --after {page.next_cursor}")
    return 0


def _positive_number(text: str) -> int:
    number = int(text)
    if number < 1:
        raise argparse.ArgumentTypeError(f"{text} is less than 1")
    return number


def _add_status_command(commands: "argparse._SubParsersAction[argparse.ArgumentParser]") -> None:
    status = commands.add_parser(
        "status", help="show every job, the rate limit, and any worker problem"
    )
    status.add_argument(
        "job", metavar="JOB", type=int, nargs="?", help="show one job in detail instead"
    )
    status.set_defaults(handle_command=_run_status)


def _run_status(arguments: argparse.Namespace, session: _Session) -> int:
    oauth_session = SessionFile(session.settings.data_directory).read()
    overview = read_overview(
        session.connection,
        session.settings,
        session.clock.now(),
        None if oauth_session is None else oauth_session.sign_in,
    )
    _print_result(
        arguments,
        describe_overview(overview, arguments.job),
        make_status_document(overview, arguments.job),
    )
    return 0


def _add_choice_command(
    commands: "argparse._SubParsersAction[argparse.ArgumentParser]",
    name: str,
    choice: Choice | None,
    description: str,
) -> None:
    command = commands.add_parser(name, help=description)
    command.add_argument("job", metavar="JOB", type=int)
    command.add_argument("accounts", metavar="ACCOUNT", nargs="+", help="a DID or a handle")
    command.set_defaults(handle_command=_run_choice, choice=choice)


def _run_choice(arguments: argparse.Namespace, session: _Session) -> int:
    connection = session.connection
    dids = {_find_account_did(connection, arguments.job, account) for account in arguments.accounts}
    summary = set_choices(connection, arguments.job, dids, arguments.choice)
    accounts = count_words(summary.accounts_to_block, "account", "accounts")
    _print_result(
        arguments,
        f"Job {arguments.job} would now block {accounts}.",
        make_choice_document(summary, find_items(connection, arguments.job, dids)),
    )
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
    start.add_argument(
        "--allow-large",
        action="store_true",
        help="let this job block more accounts than BLUESKY_BLOCKER_MAX_JOB_SIZE",
    )
    start.set_defaults(handle_command=_run_start)


def _run_start(arguments: argparse.Namespace, session: _Session) -> int:
    request = StartRequest(
        job_id=arguments.job,
        expected_count=arguments.expect,
        allow_large=arguments.allow_large,
    )
    return _run_operation(arguments, session, request)


def _add_cancel_command(commands: "argparse._SubParsersAction[argparse.ArgumentParser]") -> None:
    cancel = commands.add_parser("cancel", help="stop a job that is not finished")
    cancel.add_argument("job", metavar="JOB", type=int)
    cancel.set_defaults(handle_command=_run_cancel)


def _run_cancel(arguments: argparse.Namespace, session: _Session) -> int:
    status = cancel_job(session.connection, arguments.job, session.clock.now())
    if status == JobStatus.CANCELLING:
        text = (
            f"Job {arguments.job} is cancelling. "
            "It ends when the result of its last batch is known."
        )
    else:
        text = f"Job {arguments.job} is cancelled."
    _print_result(arguments, text, make_job_status_document(arguments.job, status))
    return 0


def _add_resume_command(commands: "argparse._SubParsersAction[argparse.ArgumentParser]") -> None:
    resume = commands.add_parser("resume", help="queue a cancelled or failed job again")
    resume.add_argument("job", metavar="JOB", type=int)
    resume.set_defaults(handle_command=_run_resume)


def _run_resume(arguments: argparse.Namespace, session: _Session) -> int:
    return _run_operation(arguments, session, ResumeRequest(job_id=arguments.job))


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
    request = RevertRequest(
        job_id=arguments.job,
        post_url=arguments.post,
        include_overlapping=arguments.include_overlapping,
    )
    return _run_operation(arguments, session, request)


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
        shared_times = find_shared_times(session.connection, blocks)
        _print_result(
            arguments, describe_shared_times(shared_times), make_shared_times_document(shared_times)
        )
        return 0
    rebuilt = rebuild_job(session.connection, blocks, arguments.created_at, session.clock.now())
    _print_result(
        arguments,
        describe_rebuilt_job(rebuilt, arguments.created_at),
        make_rebuilt_job_document(rebuilt),
    )
    return 0


def _add_task_command(commands: "argparse._SubParsersAction[argparse.ArgumentParser]") -> None:
    task = commands.add_parser("task", help="show the result of a command with --background")
    task.add_argument(
        "task", metavar="TASK", type=int, nargs="?", help="without it, list the newest tasks"
    )
    task.set_defaults(handle_command=_run_task)


def _run_task(arguments: argparse.Namespace, session: _Session) -> int:
    if arguments.task is None:
        tasks = list_tasks(session.connection, _TASK_COUNT)
        lines = [describe_task(task).partition("\n")[0] for task in tasks]
        text = "\n".join(lines) or "There are no tasks."
        _print_result(arguments, text, make_tasks_document(tasks))
        return 0
    task = read_task(session.connection, arguments.task)
    _print_result(arguments, describe_task(task), make_task_document(task))
    return 0


def describe_task(task: Task) -> str:
    """Describe a task, with its result or its error if it is finished."""
    header = f"Task {task.task_id} ({task.operation})"
    if task.status == TaskStatus.PENDING:
        return f"{header}: {_describe_progress(task.progress)}"
    if task.error is not None:
        return f"{header}: failed. {task.error['message']}"
    return f"{header}: done\n{json.dumps(task.result, indent=2)}"


def _add_token_commands(commands: "argparse._SubParsersAction[argparse.ArgumentParser]") -> None:
    create = commands.add_parser("create-token", help="let a program use the HTTP API")
    create.add_argument("name", metavar="NAME", help="the name of the program, for your own use")
    create.set_defaults(handle_command=_run_create_token)
    tokens = commands.add_parser("tokens", help="list the programs that can use the HTTP API")
    tokens.set_defaults(handle_command=_run_tokens)
    revoke = commands.add_parser("revoke-token", help="keep a program out of the HTTP API")
    revoke.add_argument("name", metavar="NAME")
    revoke.set_defaults(handle_command=_run_revoke_token)


def _run_create_token(arguments: argparse.Namespace, session: _Session) -> int:
    token = create_token(session.connection, arguments.name, session.clock.now())
    if not arguments.wants_json:
        _show("Copy this token now. Nothing can show it again:")
    _print_result(arguments, token, make_new_token_document(arguments.name, token))
    return 0


def _run_tokens(arguments: argparse.Namespace, session: _Session) -> int:
    tokens = list_tokens(session.connection)
    lines = [f"{token.name}\t{token.created_at:%Y-%m-%d %H:%M} UTC" for token in tokens]
    _print_result(
        arguments, "\n".join(lines) or "There are no tokens.", make_tokens_document(tokens)
    )
    return 0


def _run_revoke_token(arguments: argparse.Namespace, session: _Session) -> int:
    revoke_token(session.connection, arguments.name)
    _print_result(
        arguments, f"The token {arguments.name} does not work any more.", {"name": arguments.name}
    )
    return 0


def _add_web_command(commands: "argparse._SubParsersAction[argparse.ArgumentParser]") -> None:
    metadata = commands.add_parser(
        "client-metadata", help="print the public file that the website needs at Bluesky"
    )
    metadata.add_argument(
        "--connect",
        action="store_true",
        help="print the second file, which lets a browser connect the account. Run this where the "
        "worker runs, because it makes a key",
    )
    metadata.set_defaults(handle_command=_run_client_metadata)
    sign_out = commands.add_parser(
        "sign-out-browsers", help="sign out every browser from the website"
    )
    sign_out.set_defaults(handle_command=_run_sign_out_browsers)
    web = commands.add_parser("web", help="run the website, until the process is stopped")
    web.add_argument(
        "--host", default="127.0.0.1", help="the address to listen on (default: this computer only)"
    )
    web.add_argument("--port", type=int, default=8080, help="the port to listen on (default: 8080)")


def _run_client_metadata(arguments: argparse.Namespace, session: _Session) -> int:
    web_settings = read_web_settings(session.environment)
    if web_settings is None or web_settings.is_local:
        raise SettingsError(f"{WEB_ORIGIN_VARIABLE} is not the https address of a website")
    if arguments.connect:
        session_file = SessionFile(session.settings.data_directory)
        document = describe_connect_client(make_connect_client(web_settings, session_file))
    else:
        document = describe_identity_client(web_settings)
    _print_result(arguments, json.dumps(document, indent=2), document)
    return 0


def _run_sign_out_browsers(arguments: argparse.Namespace, session: _Session) -> int:
    count = end_all_sessions(session.connection, session.clock.now())
    browsers = count_words(count, "browser", "browsers")
    _print_result(arguments, f"Signed out {browsers}.", {"browser_count": count})
    return 0


def _describe_progress(progress: TaskProgress | None) -> str:
    match progress:
        case TaskProgress(step=TaskStep.COLLECTING, count=count):
            return f"found {count_words(count, 'account', 'accounts')} so far"
        case TaskProgress(step=TaskStep.LISTING, count=count):
            return f"has read {count_words(count, 'record', 'records')} so far"
        case _:
            return "waits for the worker"


def _account_access(session: _Session) -> AccountAccess:
    return AccountAccess(session.connection, session.client, session.clock, _show)


def _or_dash(value: str | None) -> str:
    return "-" if value is None else str(value)


def _read_input(file: str) -> str:
    if file == "-":
        return sys.stdin.buffer.read().decode("utf-8")
    return Path(file).read_text(encoding="utf-8")


def _show(line: str) -> None:
    print(line, file=sys.stderr)
