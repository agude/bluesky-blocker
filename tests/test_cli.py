"""Tests for the bluesky-blocker command-line interface."""

import io
import runpy
import sys
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path

import pytest
from fake_clock import FakeClock
from fake_pds import FakeBluesky

from bluesky_blocker import __version__
from bluesky_blocker.candidates import parse_candidates
from bluesky_blocker.cli import main, run
from bluesky_blocker.config import DATA_DIRECTORY_VARIABLE, HANDLE_VARIABLE
from bluesky_blocker.exclusions import Exclusion
from bluesky_blocker.jobs import JobItem, UnknownJobError, list_items
from bluesky_blocker.ledger import open_ledger
from bluesky_blocker.worker import LEDGER_FILE

START = datetime(2026, 12, 28, 12, tzinfo=UTC)
CANDIDATES_FILE = Path(__file__).parent / "fixtures" / "candidates-v1.json"
LIST_RECORDS = "com.atproto.repo.listRecords"


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock(START)


@pytest.fixture
def bluesky(clock: FakeClock) -> FakeBluesky:
    return FakeBluesky(clock)


def _environment(data_directory: Path) -> dict[str, str]:
    return {HANDLE_VARIABLE: FakeBluesky.handle, DATA_DIRECTORY_VARIABLE: str(data_directory)}


def _preview(data_directory: Path, bluesky: FakeBluesky, clock: FakeClock, *arguments: str) -> int:
    return run(["preview", *arguments], _environment(data_directory), bluesky.make_client(), clock)


def _saved_items(data_directory: Path, job_id: int = 1) -> list[JobItem]:
    with closing(open_ledger(data_directory / LEDGER_FILE, START)) as connection:
        return list_items(connection, job_id)


def _write(path: Path, text: str) -> Path:
    path.write_text(text, encoding="utf-8")
    return path


def test_main_without_a_command_exits_with_status_2(
    tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock
) -> None:
    with pytest.raises(SystemExit) as exit_info:
        run([], _environment(tmp_path), bluesky.make_client(), clock)
    assert exit_info.value.code == 2


def test_version_flag_prints_version(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exit_info:
        main(["--version"])
    assert exit_info.value.code == 0
    assert capsys.readouterr().out == f"bluesky-blocker {__version__}\n"


def test_module_entry_point_runs_main(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sys, "argv", ["bluesky-blocker", "--version"])
    with pytest.raises(SystemExit) as exit_info:
        runpy.run_module("bluesky_blocker", run_name="__main__")
    assert exit_info.value.code == 0


def test_preview_reads_standard_input(
    tmp_path: Path,
    bluesky: FakeBluesky,
    clock: FakeClock,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    text = "did:plc:alice\nbob.example\n"
    bluesky.other_handles["bob.example"] = "did:plc:bob"
    list_path = _write(tmp_path / "accounts.txt", text)
    file_directory = tmp_path / "from-file"
    file_directory.mkdir()
    stdin_directory = tmp_path / "from-stdin"
    stdin_directory.mkdir()

    assert _preview(file_directory, bluesky, clock, "--dids", str(list_path)) == 0
    file_output = capsys.readouterr().out

    stdin = io.TextIOWrapper(io.BytesIO(text.encode("utf-8")), encoding="utf-8")
    monkeypatch.setattr(sys, "stdin", stdin)
    assert _preview(stdin_directory, bluesky, clock, "--dids", "-") == 0
    stdin_output = capsys.readouterr().out

    saved_items = _saved_items(file_directory)
    assert len(saved_items) == 2
    assert stdin_output == file_output
    assert _saved_items(stdin_directory) == saved_items


def test_preview_saves_a_candidates_file(
    tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock
) -> None:
    candidates = parse_candidates(CANDIDATES_FILE.read_text(encoding="utf-8"))

    assert _preview(tmp_path, bluesky, clock, str(CANDIDATES_FILE)) == 0

    saved_dids = [item.did for item in _saved_items(tmp_path)]
    assert saved_dids == [account.did for account in candidates.accounts]
    with closing(open_ledger(tmp_path / LEDGER_FILE, START)) as connection:
        saved_posts = connection.execute("SELECT url, reason FROM posts ORDER BY id").fetchall()
    assert saved_posts == [(post.url, post.reason) for post in candidates.posts]


def test_handle_that_nobody_has_is_reported(
    tmp_path: Path,
    bluesky: FakeBluesky,
    clock: FakeClock,
    capsys: pytest.CaptureFixture[str],
) -> None:
    bluesky.handle_did = None

    assert _preview(tmp_path, bluesky, clock, str(CANDIDATES_FILE)) == 1

    assert capsys.readouterr().err == (
        f"bluesky-blocker: no account has the handle {FakeBluesky.handle}\n"
    )


def test_preview_rejects_one_account_named_twice(
    tmp_path: Path,
    bluesky: FakeBluesky,
    clock: FakeClock,
    capsys: pytest.CaptureFixture[str],
) -> None:
    bluesky.other_handles["bob.example"] = "did:plc:bob"
    list_path = _write(tmp_path / "accounts.txt", "bob.example\ndid:plc:bob\n")

    assert _preview(tmp_path, bluesky, clock, "--dids", str(list_path)) == 1

    assert capsys.readouterr().err == (
        "bluesky-blocker: did:plc:bob is the same account as bob.example\n"
    )
    with pytest.raises(UnknownJobError):
        _saved_items(tmp_path)
    assert not [request for request in bluesky.requests if request.method == LIST_RECORDS]


def test_preview_prints_followed_accounts(
    tmp_path: Path,
    bluesky: FakeBluesky,
    clock: FakeClock,
    capsys: pytest.CaptureFixture[str],
) -> None:
    bluesky.other_handles["alice.example"] = "did:plc:alice"
    bluesky.follow("did:plc:alice")
    list_path = _write(tmp_path / "accounts.txt", "alice.example\n")

    assert _preview(tmp_path, bluesky, clock, "--dids", str(list_path)) == 0

    assert "  alice.example (did:plc:alice): left out" in capsys.readouterr().out.splitlines()


def test_preview_prints_the_whole_summary(
    tmp_path: Path,
    bluesky: FakeBluesky,
    clock: FakeClock,
    capsys: pytest.CaptureFixture[str],
) -> None:
    bluesky.follow("did:plc:alice")
    bluesky.block("did:plc:bob")
    bluesky.other_handles.update(
        {
            "alice.example": "did:plc:alice",
            "bob.example": "did:plc:bob",
            "carol.example": "did:plc:carol",
            "dave.example": "did:plc:dave",
            "nobody.example": None,
        }
    )
    list_text = "\n".join(
        ["alice.example", "bob.example", "carol.example", "dave.example", "nobody.example"]
    )
    list_path = _write(tmp_path / "accounts.txt", list_text)

    assert _preview(tmp_path, bluesky, clock, "--dids", str(list_path)) == 0

    assert capsys.readouterr().out == (
        "Job 1 would block 2 accounts.\n"
        "\n"
        "Left out:\n"
        "  already_blocked: 1\n"
        "  following: 1\n"
        "  not_found: 1\n"
        "\n"
        "You follow 1 of the accounts in this list:\n"
        "  alice.example (did:plc:alice): left out\n"
        "\n"
        "To block these accounts: bluesky-blocker start 1 --expect 2\n"
    )


def test_preview_saves_an_unknown_handle_as_not_found(
    tmp_path: Path,
    bluesky: FakeBluesky,
    clock: FakeClock,
) -> None:
    bluesky.other_handles["nobody.example"] = None
    list_path = _write(tmp_path / "accounts.txt", "nobody.example\n")

    assert _preview(tmp_path, bluesky, clock, "--dids", str(list_path)) == 0

    (item,) = _saved_items(tmp_path)
    assert item.did is None
    assert item.handle == "nobody.example"
    assert item.exclusion == Exclusion.NOT_FOUND


def test_invalid_file_is_rejected_before_any_request(
    tmp_path: Path,
    bluesky: FakeBluesky,
    clock: FakeClock,
    capsys: pytest.CaptureFixture[str],
) -> None:
    candidates_path = _write(tmp_path / "candidates.json", "{not a candidates file")

    assert _preview(tmp_path, bluesky, clock, str(candidates_path)) == 1

    assert bluesky.requests == []
    assert bluesky.lookup_times == []
    assert capsys.readouterr().err.startswith("bluesky-blocker: ")


def test_missing_handle_setting_has_no_traceback(
    tmp_path: Path,
    bluesky: FakeBluesky,
    clock: FakeClock,
    capsys: pytest.CaptureFixture[str],
) -> None:
    list_path = _write(tmp_path / "accounts.txt", "did:plc:alice\n")
    environment = {DATA_DIRECTORY_VARIABLE: str(tmp_path)}

    status = run(["preview", "--dids", str(list_path)], environment, bluesky.make_client(), clock)

    assert status == 1
    assert capsys.readouterr().err == "bluesky-blocker: BSKY_HANDLE is not set\n"


def test_unexpected_error_is_not_hidden(
    tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock
) -> None:
    def fail(_request: object) -> None:
        raise RuntimeError("synthetic bug")

    bluesky.before_request = fail
    list_path = _write(tmp_path / "accounts.txt", "did:plc:alice\n")

    with pytest.raises(RuntimeError, match="synthetic bug"):
        _preview(tmp_path, bluesky, clock, "--dids", str(list_path))
