"""Command-line interface for bluesky-blocker."""

import argparse
import os
import sqlite3
import sys
from collections.abc import Callable, Mapping, Sequence
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path

from bluesky_blocker import __version__
from bluesky_blocker.account_access import AccountAccess
from bluesky_blocker.candidates import (
    CandidatesError,
    parse_account_list,
    parse_candidates,
)
from bluesky_blocker.clock import Clock, SystemClock
from bluesky_blocker.config import Settings, SettingsError, read_settings
from bluesky_blocker.identity import IdentityError
from bluesky_blocker.jobs import (
    JobError,
    JobItem,
    JobSummary,
    preview_accounts,
    preview_candidates,
)
from bluesky_blocker.ledger import ItemStatus, LedgerError, open_ledger
from bluesky_blocker.worker import LEDGER_FILE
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

    The client and the clock are passed in so that tests can replace them.
    """
    arguments = build_parser().parse_args(argv)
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
        "file", metavar="FILE", help="a candidates file, or a list with --dids; - is stdin"
    )
    preview.set_defaults(handle_command=_run_preview)


def _run_preview(arguments: argparse.Namespace, session: _Session) -> int:
    # Read and parse the whole input before the first request.
    text = _read_input(arguments.file)
    access = AccountAccess(
        session.connection, session.settings, session.client, session.clock, _show
    )
    if arguments.dids:
        entries = parse_account_list(text)
        accounts = access.resolve_accounts(entries)
        current = access.list_current()
        summary = preview_accounts(session.connection, accounts, current.lists, session.clock.now())
    else:
        candidates = parse_candidates(text)
        current = access.list_current()
        summary = preview_candidates(
            session.connection, candidates, current.lists, session.clock.now()
        )
    print(describe_preview(summary))
    return 0


def describe_preview(summary: JobSummary) -> str:
    """Describe a preview job: what it would block, why accounts are left out, and how to start it."""
    account_word = "account" if summary.accounts_to_block == 1 else "accounts"
    sections = [f"Job {summary.job_id} would block {summary.accounts_to_block:,} {account_word}."]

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


def _read_input(file: str) -> str:
    if file == "-":
        return sys.stdin.buffer.read().decode("utf-8")
    return Path(file).read_text(encoding="utf-8")


def _show(line: str) -> None:
    print(line, file=sys.stderr)
