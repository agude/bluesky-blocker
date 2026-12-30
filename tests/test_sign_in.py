"""Tests for the commands that connect a ledger to its account."""

import io
import json
import sqlite3
from collections.abc import Callable
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
from fake_clock import FakeClock
from fake_oauth import FakeOAuthServer
from fake_pds import FakeBluesky

from bluesky_blocker.cli import run
from bluesky_blocker.config import DATA_DIRECTORY_VARIABLE
from bluesky_blocker.jobs import AccountLists, NamedAccount, preview_accounts, start_job
from bluesky_blocker.ledger import bind_owner, open_ledger, read_owner
from bluesky_blocker.oauth import OAuthSession
from bluesky_blocker.session_file import SESSION_DIRECTORY, SESSION_FILE, SessionFile
from bluesky_blocker.worker import LEDGER_FILE

START = datetime(2026, 12, 28, 12, tzinfo=UTC)
HANDLE = FakeBluesky.handle
NO_LISTS = AccountLists(followed_dids=frozenset(), block_records={})


class Terminal:
    """Standard input from a person, who pastes one line for each prompt."""

    def __init__(self, capsys: pytest.CaptureFixture[str], *pastes: Callable[[str], str]) -> None:
        self.shown = ""
        self._capsys = capsys
        self._pastes = list(pastes)

    def isatty(self) -> bool:
        return True

    def readline(self) -> str:
        self.shown += self._capsys.readouterr().err
        (link,) = (line for line in self.shown.splitlines() if line.startswith("https://"))
        return self._pastes.pop(0)(link) + "\n" if self._pastes else ""


class Computer:
    """A data directory, and the commands that run in it."""

    def __init__(
        self,
        directory: Path,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        self.clock = FakeClock(START)
        self.server = FakeOAuthServer(FakeBluesky(self.clock), self.clock)
        self.directory = directory
        self._monkeypatch = monkeypatch
        self._capsys = capsys

    def run(self, *arguments: str, stdin: Terminal | None = None) -> tuple[int, str, str]:
        """Run a command, and return its exit status, output, and messages."""
        self._monkeypatch.setattr("sys.stdin", io.StringIO() if stdin is None else stdin)
        environment = {DATA_DIRECTORY_VARIABLE: str(self.directory)}
        status = run(arguments, environment, self.server.make_client(), self.clock)
        captured = self._capsys.readouterr()
        return status, captured.out, captured.err

    def sign_in(self, *arguments: str) -> tuple[int, str, str]:
        terminal = Terminal(self._capsys, self.server.approve)
        return self.run("sign-in", *arguments, stdin=terminal)

    def terminal(self, *pastes: Callable[[str], str]) -> Terminal:
        return Terminal(self._capsys, *pastes)

    @property
    def session(self) -> OAuthSession | None:
        return SessionFile(self.directory).read()

    @property
    def owner(self) -> str | None:
        with closing(self.open_ledger()) as connection:
            return read_owner(connection)

    def open_ledger(self) -> sqlite3.Connection:
        return open_ledger(self.directory / LEDGER_FILE, START)


@pytest.fixture
def computer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> Computer:
    return Computer(tmp_path, monkeypatch, capsys)


def error_name(output: str) -> str:
    document: dict[str, Any] = json.loads(output)
    name = document["error"]["name"]
    assert isinstance(name, str)
    return name


def test_first_sign_in_connects_the_ledger(computer: Computer) -> None:
    terminal = computer.terminal(computer.server.approve)
    status, output, _ = computer.run("sign-in", HANDLE, stdin=terminal)

    assert status == 0
    assert output == f"Signed in as {HANDLE} until 2027-01-11 12:00 UTC (in 14 d).\n"
    assert terminal.shown.startswith(f"Sign in as {HANDLE}, to create and delete blocks.\n")
    assert "That is expected." in terminal.shown
    assert computer.owner == FakeBluesky.did
    assert computer.session is not None
    assert computer.server.live_refresh_tokens == [computer.session.refresh_token]


def test_later_sign_in_needs_no_handle_and_ends_the_earlier_session(computer: Computer) -> None:
    computer.sign_in(HANDLE)
    first_session = computer.session

    assert computer.sign_in()[0] == 0
    assert first_session is not None
    assert computer.session is not None
    assert computer.session.account == first_session.account
    assert computer.server.live_refresh_tokens == [computer.session.refresh_token]


def test_account_can_be_named_by_its_did(computer: Computer) -> None:
    assert computer.sign_in(FakeBluesky.did)[0] == 0
    assert computer.session is not None
    assert computer.session.account.handle == HANDLE


def test_earlier_session_that_cannot_be_ended_does_not_stop_a_sign_in(computer: Computer) -> None:
    computer.sign_in(HANDLE)
    computer.server.answers["revoke"] = httpx.Response(500)

    assert computer.sign_in()[0] == 0


def test_damaged_session_is_replaced(computer: Computer) -> None:
    computer.sign_in(HANDLE)
    path = computer.directory / SESSION_DIRECTORY / SESSION_FILE
    path.write_text("damaged", encoding="ascii")
    assert error_name(computer.run("status", "--json")[1]) == "sign_in_unreadable"

    assert computer.sign_in()[0] == 0
    assert computer.session is not None


def test_wrong_paste_can_be_corrected(computer: Computer) -> None:
    terminal = computer.terminal(lambda link: link, lambda _: "", computer.server.approve)
    status, _, _ = computer.run("sign-in", HANDLE, stdin=terminal)

    assert status == 0
    assert terminal.shown.count("Try again with the same link.") == 2


def test_end_of_input_ends_the_sign_in(computer: Computer) -> None:
    status, output, messages = computer.run("sign-in", HANDLE, stdin=computer.terminal())

    assert (status, output) == (1, "")
    assert "no address was given" in messages
    assert computer.session is None
    assert computer.owner is None


def test_first_sign_in_without_a_handle_is_refused(computer: Computer) -> None:
    status, output, _ = computer.sign_in("--json")

    assert status == 1
    assert error_name(output) == "not_signed_in"


@pytest.mark.parametrize(
    ("name", "error"), [("not a handle", "invalid_input"), ("nobody.example", "unknown_handle")]
)
def test_unknown_account_is_refused(computer: Computer, name: str, error: str) -> None:
    computer.server.bluesky.other_handles["nobody.example"] = None

    assert error_name(computer.sign_in(name, "--json")[1]) == error


@pytest.mark.parametrize("name", [HANDLE, FakeBluesky.did])
def test_ledger_of_another_account_is_refused_before_the_user_does_anything(
    computer: Computer, name: str
) -> None:
    with closing(computer.open_ledger()) as connection:
        bind_owner(connection, "did:plc:first")

    assert error_name(computer.sign_in(name, "--json")[1]) == "wrong_ledger"
    assert computer.server.forms == []


def test_failed_sign_in_keeps_the_earlier_session(computer: Computer) -> None:
    computer.sign_in(HANDLE)
    first_session = computer.session
    computer.server.token_changes = {"scope": "atproto"}

    assert error_name(computer.sign_in("--json")[1]) == "sign_in_failed"
    assert first_session is not None
    assert computer.session is not None
    assert computer.session.refresh_token == first_session.refresh_token
    assert computer.server.live_refresh_tokens == [first_session.refresh_token]


def test_session_that_cannot_be_saved_is_ended(computer: Computer) -> None:
    (computer.directory / SESSION_DIRECTORY).write_text("in the way", encoding="ascii")

    assert error_name(computer.sign_in(HANDLE, "--json")[1]) == "file_unavailable"
    assert [name for name, _ in computer.server.forms] == ["par", "token", "revoke"]
    assert computer.server.live_refresh_tokens == []


def test_program_without_a_terminal_is_refused_at_once(computer: Computer) -> None:
    status, output, _ = computer.run("sign-in", HANDLE, "--json")

    assert status == 1
    assert error_name(output) == "terminal_required"
    assert computer.server.forms == []


def test_json_goes_to_standard_output_alone(computer: Computer) -> None:
    _, output, _ = computer.sign_in(HANDLE, "--json")

    assert computer.session is not None
    assert json.loads(output) == {
        "did": FakeBluesky.did,
        "handle": HANDLE,
        "ends_at": computer.session.ends_at.isoformat(),
    }


def test_sign_out_ends_and_deletes_the_session(computer: Computer) -> None:
    computer.sign_in(HANDLE)

    assert computer.run("sign-out") == (0, f"Signed out {HANDLE}.\n", "")
    assert computer.session is None
    assert computer.server.live_refresh_tokens == []
    assert computer.owner == FakeBluesky.did
    assert error_name(computer.run("sign-out", "--json")[1]) == "not_signed_in"


def test_sign_out_can_be_tried_again_after_an_outage(computer: Computer) -> None:
    computer.sign_in(HANDLE)
    computer.server.answers["revoke"] = httpx.Response(503)

    assert error_name(computer.run("sign-out", "--json")[1]) == "bluesky_unavailable"
    assert computer.session is not None
    assert computer.run("sign-out", "--json")[0] == 0


@pytest.mark.parametrize(
    ("days", "message"),
    [
        (0, f"Signed in as {HANDLE} until 2027-01-11 12:00 UTC (in 14 d).\n"),
        (
            12,
            f"Signed in as {HANDLE} until 2027-01-11 12:00 UTC (in 2 d). "
            "Run `bluesky-blocker sign-in` before then.\n",
        ),
        (
            15,
            f"The sign-in as {HANDLE} ended at 2027-01-11 12:00 UTC. "
            "Run `bluesky-blocker sign-in` to sign in again.\n",
        ),
    ],
)
def test_status_says_when_the_sign_in_ends(computer: Computer, days: int, message: str) -> None:
    computer.sign_in(HANDLE)
    computer.clock.time += timedelta(days=days)

    assert message in computer.run("status")[1]
    document = json.loads(computer.run("status", "--json")[1])
    assert computer.session is not None
    assert document["sign_in"]["ends_at"] == computer.session.ends_at.isoformat()


def test_status_without_a_sign_in(computer: Computer) -> None:
    assert "igned in" not in computer.run("status")[1]
    assert json.loads(computer.run("status", "--json")[1])["sign_in"] is None


def test_status_estimates_the_end_of_a_job_only_while_the_worker_can_send(
    computer: Computer,
) -> None:
    computer.sign_in(HANDLE)
    with closing(computer.open_ledger()) as connection:
        accounts = [NamedAccount(did="did:plc:alice")]
        job_id = preview_accounts(connection, accounts, NO_LISTS, START).job_id
        start_job(connection, job_id, NO_LISTS, START, expected_count=1)

    def read_estimates() -> tuple[str | None, str | None]:
        document = json.loads(computer.run("status", "--json")[1])
        return document["next_send_time"], document["jobs"][0]["finish_estimate"]

    assert None not in read_estimates()

    computer.clock.time += timedelta(days=15)
    assert read_estimates() == (None, None)
    assert "ends at about" not in computer.run("status")[1]

    computer.sign_in()
    assert None not in read_estimates()

    computer.run("sign-out")
    assert read_estimates() == (None, None)


def test_no_command_shows_a_secret(computer: Computer) -> None:
    terminal = computer.terminal(computer.server.approve)
    texts = [*computer.run("sign-in", HANDLE, stdin=terminal)[1:], terminal.shown]
    session = computer.session
    assert session is not None
    texts += computer.run("status", "--json")[1:]
    texts += computer.run("sign-out", "--json")[1:]
    ledger_files = list(computer.directory.glob(f"{LEDGER_FILE}*"))
    assert ledger_files

    for secret in (session.access_token, session.refresh_token, session.key.to_pem()):
        assert not [text for text in texts if secret in text]
        assert not [path for path in ledger_files if secret.encode() in path.read_bytes()]
