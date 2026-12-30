"""Tests for the bluesky-blocker command-line interface."""

import io
import json
import logging
import os
import re
import runpy
import sqlite3
import sys
from collections.abc import Iterator
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from fake_clock import FakeClock
from fake_pds import BLOCK, FakeBluesky, ReceivedRequest

from bluesky_blocker import __version__, cli
from bluesky_blocker.batches import Batch, SizeLimits, build_next_batch
from bluesky_blocker.candidates import parse_candidates
from bluesky_blocker.cli import (
    describe_rebuilt_job,
    describe_revert,
    describe_shared_times,
    main,
    run,
)
from bluesky_blocker.clock import to_microseconds
from bluesky_blocker.config import (
    APP_PASSWORD_VARIABLE,
    DAILY_CAP_VARIABLE,
    DATA_DIRECTORY_VARIABLE,
    DEFAULT_DAILY_CAP,
    DEFAULT_HOURLY_CAP,
    Settings,
    read_settings,
)
from bluesky_blocker.exclusions import Exclusion
from bluesky_blocker.health import HEARTBEAT_FILE, LONGEST_SILENCE
from bluesky_blocker.jobs import JobItem, UnknownJobError, list_items, summarize_job
from bluesky_blocker.ledger import bind_owner, open_ledger
from bluesky_blocker.limits import Caps
from bluesky_blocker.rebuild import RebuiltJob, SharedTime
from bluesky_blocker.reverts import RevertSummary
from bluesky_blocker.worker import LEDGER_FILE, Worker, hold_worker_lock

START = datetime(2026, 12, 28, 12, tzinfo=UTC)
CANDIDATES_FILE = Path(__file__).parent / "fixtures" / "candidates-v1.json"
LIST_RECORDS = "com.atproto.repo.listRecords"
APPLY_WRITES = "com.atproto.repo.applyWrites"
SESSION_METHODS = "com.atproto.server."
APP_PASSWORD = "synthetic-app-password"
POST_URL = "https://bsky.app/profile/did:plc:author/post/3aaaaaaaaaaaa"
POST_URI = "at://did:plc:author/app.bsky.feed.post/3aaaaaaaaaaaa"
ALICE = "did:plc:alice"
BOB = "did:plc:bob"
CAROL = "did:plc:carol"
ALICE_POST = "https://bsky.app/profile/did:plc:alice/post/3alicereply"
CAPS = Caps(hourly=DEFAULT_HOURLY_CAP, daily=DEFAULT_DAILY_CAP)


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock(START)


@pytest.fixture
def bluesky(clock: FakeClock) -> FakeBluesky:
    return FakeBluesky(clock)


def _environment(data_directory: Path) -> dict[str, str]:
    """Return the settings for a ledger that has its account, as after the first sign-in."""
    with closing(open_ledger(data_directory / LEDGER_FILE, START)) as connection:
        bind_owner(connection, FakeBluesky.did)
    return {DATA_DIRECTORY_VARIABLE: str(data_directory)}


def _preview(data_directory: Path, bluesky: FakeBluesky, clock: FakeClock, *arguments: str) -> int:
    return run(["preview", *arguments], _environment(data_directory), bluesky.make_client(), clock)


def _saved_items(data_directory: Path, job_id: int = 1) -> list[JobItem]:
    with closing(open_ledger(data_directory / LEDGER_FILE, START)) as connection:
        return list_items(connection, job_id)


def _check_in(data_directory: Path, clock: FakeClock) -> None:
    """Set the heartbeat file to the clock's time, as a running worker does."""
    path = data_directory / HEARTBEAT_FILE
    path.touch()
    nanoseconds = to_microseconds(clock.now()) * 1000
    os.utime(path, ns=(nanoseconds, nanoseconds))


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


@pytest.mark.parametrize("is_plain_list", [True, False], ids=["plain-list", "candidates-file"])
def test_preview_can_include_followed_accounts(
    tmp_path: Path,
    bluesky: FakeBluesky,
    clock: FakeClock,
    capsys: pytest.CaptureFixture[str],
    *,
    is_plain_list: bool,
) -> None:
    bluesky.follow("did:plc:alice")
    if is_plain_list:
        source = ["--dids", str(_write(tmp_path / "accounts.txt", "did:plc:alice\n"))]
    else:
        source = [str(CANDIDATES_FILE)]

    assert _preview(tmp_path, bluesky, clock, "--include-followed", *source) == 0

    _, followed_section = capsys.readouterr().out.split(
        "You follow 1 of the accounts in this list:\n"
    )
    followed_line = followed_section.splitlines()[0]
    assert "did:plc:alice" in followed_line
    assert followed_line.endswith(": will be blocked")
    outcomes = {item.did: item.status for item in _saved_items(tmp_path)}
    assert outcomes["did:plc:alice"] == "pending"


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


def test_command_before_the_first_sign_in_has_no_traceback(
    tmp_path: Path,
    bluesky: FakeBluesky,
    clock: FakeClock,
    capsys: pytest.CaptureFixture[str],
) -> None:
    list_path = _write(tmp_path / "accounts.txt", "did:plc:alice\n")
    environment = {DATA_DIRECTORY_VARIABLE: str(tmp_path)}

    status = run(["preview", "--dids", str(list_path)], environment, bluesky.make_client(), clock)

    assert status == 1
    assert capsys.readouterr().err == (
        "bluesky-blocker: the ledger has no account yet. "
        "Run `bluesky-blocker sign-in HANDLE` first\n"
    )


def test_unexpected_error_is_not_hidden(
    tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock
) -> None:
    def fail(_request: object) -> None:
        raise RuntimeError("synthetic bug")

    bluesky.before_request = fail
    list_path = _write(tmp_path / "accounts.txt", "did:plc:alice\n")

    with pytest.raises(RuntimeError, match="synthetic bug"):
        _preview(tmp_path, bluesky, clock, "--dids", str(list_path))


class _StopWhenIdle:
    """The clock of one worker run. The worker stops at its first sleep, when no job is left."""

    def __init__(self, clock: FakeClock) -> None:
        self._clock = clock
        self.worker: Worker | None = None

    def now(self) -> datetime:
        return self._clock.now()

    def sleep(self, seconds: float) -> None:
        self._clock.sleep(seconds)
        assert self.worker is not None
        self.worker.request_stop()


def _run_worker(data_directory: Path, bluesky: FakeBluesky, clock: FakeClock) -> None:
    """Run the real worker until it has nothing left to do."""
    environment = {**_environment(data_directory), APP_PASSWORD_VARIABLE: APP_PASSWORD}
    stopping_clock = _StopWhenIdle(clock)
    worker = Worker(read_settings(environment), bluesky.make_client(), stopping_clock)
    stopping_clock.worker = worker
    worker.run()


def _command(data_directory: Path, bluesky: FakeBluesky, clock: FakeClock, *arguments: str) -> int:
    return run(list(arguments), _environment(data_directory), bluesky.make_client(), clock)


def _requests_of(
    bluesky: FakeBluesky, clock: FakeClock, data_directory: Path, *arguments: str
) -> list[ReceivedRequest]:
    """Run a command, and return only the requests that it sent."""
    first_index = len(bluesky.requests)
    assert _command(data_directory, bluesky, clock, *arguments) == 0
    return bluesky.requests[first_index:]


def _job_status(data_directory: Path, job_id: int) -> str:
    with closing(open_ledger(data_directory / LEDGER_FILE, START)) as connection:
        (status,) = connection.execute("SELECT status FROM jobs WHERE id = ?", (job_id,)).fetchone()
    return str(status)


def _accounts_to_block(data_directory: Path, job_id: int) -> int:
    with closing(open_ledger(data_directory / LEDGER_FILE, START)) as connection:
        return summarize_job(connection, job_id).accounts_to_block


def _preview_dids(tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock, *dids: str) -> None:
    """Preview a plain list as job 1, and clear the output of the preview."""
    list_path = _write(tmp_path / "accounts.txt", "".join(f"{did}\n" for did in dids))
    assert _preview(tmp_path, bluesky, clock, "--dids", str(list_path)) == 0


def test_items_lists_accounts_and_reasons(
    tmp_path: Path,
    bluesky: FakeBluesky,
    clock: FakeClock,
    capsys: pytest.CaptureFixture[str],
) -> None:
    bluesky.other_handles.update(
        {"alice.example": ALICE, "bob.example": BOB, "nobody.example": None}
    )
    bluesky.follow(BOB)
    list_path = _write(
        tmp_path / "accounts.txt",
        "alice.example\nbob.example\ndid:plc:carol\nnobody.example\n",
    )
    assert _preview(tmp_path, bluesky, clock, "--dids", str(list_path)) == 0
    capsys.readouterr()

    assert _command(tmp_path, bluesky, clock, "items", "1") == 0

    assert capsys.readouterr().out == (
        f"{ALICE}\talice.example\tpending\t-\n"
        f"{BOB}\tbob.example\tskipped\tfollowing\n"
        f"{CAROL}\t-\tpending\t-\n"
        "-\tnobody.example\tskipped\tnot_found\n"
    )


def test_items_can_show_one_reason_only(
    tmp_path: Path,
    bluesky: FakeBluesky,
    clock: FakeClock,
    capsys: pytest.CaptureFixture[str],
) -> None:
    bluesky.other_handles.update({"alice.example": ALICE, "bob.example": BOB})
    bluesky.follow(BOB)
    _preview_dids(tmp_path, bluesky, clock, ALICE, BOB)
    capsys.readouterr()

    assert _command(tmp_path, bluesky, clock, "items", "1", "--excluded", "following") == 0

    assert capsys.readouterr().out == f"{BOB}\t-\tskipped\tfollowing\n"


def test_items_can_be_read_in_parts(
    tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock, capsys: pytest.CaptureFixture[str]
) -> None:
    bluesky.follow(BOB)
    _preview_dids(tmp_path, bluesky, clock, ALICE, BOB, CAROL)
    pending = ("items", "1", "--status", "pending", "--limit", "1")
    capsys.readouterr()

    first = _json_command(tmp_path, bluesky, clock, capsys, *pending)
    after = ("--after", str(first["next_cursor"]))
    second = _json_command(tmp_path, bluesky, clock, capsys, *pending, *after)
    followed = _json_command(tmp_path, bluesky, clock, capsys, "items", "1", "--followed")
    assert _command(tmp_path, bluesky, clock, *pending) == 0

    assert [item["did"] for item in first["items"]] == [ALICE]
    assert [item["did"] for item in second["items"]] == [CAROL]
    assert second["next_cursor"] is None
    assert [item["did"] for item in followed["items"]] == [BOB]
    # A person sees that the list goes on.
    assert after[1] in capsys.readouterr().err
    with pytest.raises(SystemExit):
        _command(tmp_path, bluesky, clock, "items", "1", "--limit", "0")


def test_choices_of_several_accounts_can_be_taken_back(
    tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock, capsys: pytest.CaptureFixture[str]
) -> None:
    bluesky.follow(BOB)
    _preview_dids(tmp_path, bluesky, clock, ALICE, BOB, CAROL)

    def change(command: str, *dids: str) -> Any:
        result = _json_command(tmp_path, bluesky, clock, capsys, command, "1", *dids)
        return result["accounts_to_block"]

    assert change("deselect", ALICE, CAROL) == 0
    assert change("select", BOB) == 1
    assert change("clear-choice", ALICE, BOB, CAROL) == 2


def test_deselect_prints_the_new_count(
    tmp_path: Path,
    bluesky: FakeBluesky,
    clock: FakeClock,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _preview_dids(tmp_path, bluesky, clock, ALICE, BOB, CAROL)
    capsys.readouterr()

    assert _command(tmp_path, bluesky, clock, "deselect", "1", ALICE) == 0

    assert capsys.readouterr().out == "Job 1 would now block 2 accounts.\n"


def test_select_accepts_a_handle(
    tmp_path: Path,
    bluesky: FakeBluesky,
    clock: FakeClock,
    capsys: pytest.CaptureFixture[str],
) -> None:
    bluesky.other_handles["bob.example"] = BOB
    list_path = _write(tmp_path / "accounts.txt", f"{ALICE}\nbob.example\n")
    assert _preview(tmp_path, bluesky, clock, "--dids", str(list_path)) == 0
    capsys.readouterr()

    assert _command(tmp_path, bluesky, clock, "deselect", "1", "bob.example") == 0
    assert capsys.readouterr().out == "Job 1 would now block 1 account.\n"

    assert _command(tmp_path, bluesky, clock, "select", "1", "@Bob.Example") == 0
    assert capsys.readouterr().out == "Job 1 would now block 2 accounts.\n"


def test_select_rejects_a_name_that_is_neither_did_nor_handle(
    tmp_path: Path,
    bluesky: FakeBluesky,
    clock: FakeClock,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _preview_dids(tmp_path, bluesky, clock, ALICE)
    capsys.readouterr()

    assert _command(tmp_path, bluesky, clock, "select", "1", "not a handle") == 1

    assert capsys.readouterr().err == (
        "bluesky-blocker: 'not a handle' is not a valid DID or handle\n"
    )


def test_select_makes_no_request(tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock) -> None:
    _preview_dids(tmp_path, bluesky, clock, ALICE, BOB)
    request_count = len(bluesky.requests)

    assert _command(tmp_path, bluesky, clock, "deselect", "1", ALICE) == 0
    assert _command(tmp_path, bluesky, clock, "select", "1", ALICE) == 0
    assert _command(tmp_path, bluesky, clock, "items", "1") == 0
    assert _command(tmp_path, bluesky, clock, "cancel", "1") == 0

    assert len(bluesky.requests) == request_count


def test_start_queues_exactly_the_expected_number(
    tmp_path: Path,
    bluesky: FakeBluesky,
    clock: FakeClock,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _preview_dids(tmp_path, bluesky, clock, ALICE, BOB)
    capsys.readouterr()

    assert _command(tmp_path, bluesky, clock, "start", "1", "--expect", "2") == 0

    assert capsys.readouterr().out == "Job 1 is queued to block 2 accounts.\n"
    assert _job_status(tmp_path, 1) == "queued"
    _run_worker(tmp_path, bluesky, clock)
    assert _job_status(tmp_path, 1) == "completed"
    assert set(bluesky.blocks.values()) == {ALICE, BOB}


def test_start_with_another_number_queues_nothing(
    tmp_path: Path,
    bluesky: FakeBluesky,
    clock: FakeClock,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _preview_dids(tmp_path, bluesky, clock, ALICE, BOB)
    capsys.readouterr()

    assert _command(tmp_path, bluesky, clock, "start", "1", "--expect", "3") == 1

    assert capsys.readouterr().err == (
        "bluesky-blocker: job 1 would block 2 accounts, not the expected 3\n"
    )
    assert _job_status(tmp_path, 1) == "preview"


def test_start_requires_the_expected_number(
    tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock
) -> None:
    _preview_dids(tmp_path, bluesky, clock, ALICE)

    with pytest.raises(SystemExit) as exit_info:
        _command(tmp_path, bluesky, clock, "start", "1")
    assert exit_info.value.code == 2


def test_start_of_a_queued_job_is_refused_before_the_listing(
    tmp_path: Path,
    bluesky: FakeBluesky,
    clock: FakeClock,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _preview_dids(tmp_path, bluesky, clock, ALICE)
    assert _command(tmp_path, bluesky, clock, "start", "1", "--expect", "1") == 0
    capsys.readouterr()

    first_index = len(bluesky.requests)
    assert _command(tmp_path, bluesky, clock, "start", "1", "--expect", "1") == 1

    methods = [request.method for request in bluesky.requests[first_index:]]
    assert LIST_RECORDS not in methods
    assert capsys.readouterr().err == ("bluesky-blocker: job 1 is queued, but must be preview\n")


def test_cancel_says_whether_a_batch_is_unsettled(
    tmp_path: Path,
    bluesky: FakeBluesky,
    clock: FakeClock,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _preview_dids(tmp_path, bluesky, clock, ALICE)
    assert _command(tmp_path, bluesky, clock, "start", "1", "--expect", "1") == 0
    capsys.readouterr()
    assert _command(tmp_path, bluesky, clock, "cancel", "1") == 0
    assert capsys.readouterr().out == "Job 1 is cancelled.\n"

    list_path = _write(tmp_path / "second.txt", f"{BOB}\n")
    assert _preview(tmp_path, bluesky, clock, "--dids", str(list_path)) == 0
    assert _command(tmp_path, bluesky, clock, "start", "2", "--expect", "1") == 0
    with closing(open_ledger(tmp_path / LEDGER_FILE, START)) as connection:
        batch = build_next_batch(connection, CAPS, SizeLimits(), clock)
    assert isinstance(batch, Batch)
    capsys.readouterr()

    assert _command(tmp_path, bluesky, clock, "cancel", "2") == 0
    assert capsys.readouterr().out == (
        "Job 2 is cancelling. It ends when the result of its last batch is known.\n"
    )


def test_resume_continues_a_cancelled_job(
    tmp_path: Path,
    bluesky: FakeBluesky,
    clock: FakeClock,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _preview_dids(tmp_path, bluesky, clock, ALICE, BOB)
    assert _command(tmp_path, bluesky, clock, "start", "1", "--expect", "2") == 0
    assert _command(tmp_path, bluesky, clock, "cancel", "1") == 0
    assert _job_status(tmp_path, 1) == "cancelled"
    capsys.readouterr()

    assert _command(tmp_path, bluesky, clock, "resume", "1") == 0

    assert capsys.readouterr().out == "Job 1 is queued again.\n"
    _run_worker(tmp_path, bluesky, clock)
    assert _job_status(tmp_path, 1) == "completed"
    assert set(bluesky.blocks.values()) == {ALICE, BOB}


def _block_and_complete(tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock) -> None:
    """Block alice and bob as job 1, and run the worker until the job is completed."""
    _preview_dids(tmp_path, bluesky, clock, ALICE, BOB)
    assert _command(tmp_path, bluesky, clock, "start", "1", "--expect", "2") == 0
    _run_worker(tmp_path, bluesky, clock)
    assert _job_status(tmp_path, 1) == "completed"


def test_revert_deletes_the_blocks_of_a_job(
    tmp_path: Path,
    bluesky: FakeBluesky,
    clock: FakeClock,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _block_and_complete(tmp_path, bluesky, clock)
    capsys.readouterr()

    assert _command(tmp_path, bluesky, clock, "revert", "1") == 0
    assert capsys.readouterr().out == (
        "Job 2 would delete 2 blocks to revert job 1.\n"
        "\n"
        "To delete these blocks: bluesky-blocker start 2 --expect 2\n"
    )
    assert _command(tmp_path, bluesky, clock, "start", "2", "--expect", "2") == 0
    _run_worker(tmp_path, bluesky, clock)

    assert _job_status(tmp_path, 2) == "completed"
    assert bluesky.blocks == {}


def test_revert_only_saves_a_preview(
    tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock
) -> None:
    _block_and_complete(tmp_path, bluesky, clock)
    blocks_before = dict(bluesky.blocks)

    requests = _requests_of(bluesky, clock, tmp_path, "revert", "1")

    assert APPLY_WRITES not in [request.method for request in requests]
    assert bluesky.blocks == blocks_before
    assert _job_status(tmp_path, 2) == "preview"


def test_revert_of_a_revert_is_refused_before_the_listing(
    tmp_path: Path,
    bluesky: FakeBluesky,
    clock: FakeClock,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _block_and_complete(tmp_path, bluesky, clock)
    assert _command(tmp_path, bluesky, clock, "revert", "1") == 0
    assert _command(tmp_path, bluesky, clock, "start", "2", "--expect", "2") == 0
    _run_worker(tmp_path, bluesky, clock)
    request_count = len(bluesky.requests)
    capsys.readouterr()

    assert _command(tmp_path, bluesky, clock, "revert", "2") == 1

    assert capsys.readouterr().err == ("bluesky-blocker: job 2 is a revert job, not a block job\n")
    assert len(bluesky.requests) == request_count


def test_revert_of_one_post_leaves_the_rest(
    tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock
) -> None:
    assert _command(tmp_path, bluesky, clock, "preview", str(CANDIDATES_FILE)) == 0
    assert (
        _command(
            tmp_path, bluesky, clock, "start", "1", "--expect", str(_accounts_to_block(tmp_path, 1))
        )
        == 0
    )
    _run_worker(tmp_path, bluesky, clock)
    assert set(bluesky.blocks.values()) == {ALICE, BOB, CAROL, "did:web:dave.example"}

    assert _command(tmp_path, bluesky, clock, "revert", "1", "--post", ALICE_POST) == 0
    assert _command(tmp_path, bluesky, clock, "start", "2", "--expect", "2") == 0
    _run_worker(tmp_path, bluesky, clock)

    assert set(bluesky.blocks.values()) == {BOB, CAROL}


def test_revert_can_include_other_jobs(
    tmp_path: Path,
    bluesky: FakeBluesky,
    clock: FakeClock,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _block_and_complete(tmp_path, bluesky, clock)
    # The user unblocks alice in an app, so job 2 can block alice again.
    alice_record_key = next(key for key, did in bluesky.blocks.items() if did == ALICE)
    bluesky.delete_record(BLOCK, alice_record_key)
    _preview_dids(tmp_path, bluesky, clock, ALICE)
    assert _command(tmp_path, bluesky, clock, "start", "2", "--expect", "1") == 0
    _run_worker(tmp_path, bluesky, clock)
    capsys.readouterr()

    assert _command(tmp_path, bluesky, clock, "revert", "1") == 0
    plain = capsys.readouterr().out
    assert _command(tmp_path, bluesky, clock, "revert", "1", "--include-overlapping") == 0
    overlapping = capsys.readouterr().out

    assert plain != overlapping
    assert "Other jobs own" not in plain
    assert "Other jobs own" in overlapping


def test_revert_prints_the_whole_summary() -> None:
    summary = RevertSummary(
        job_id=4, records_to_delete=1234, records_of_other_jobs=12, records_to_hand_over=56
    )

    assert describe_revert(3, summary) == (
        "Job 4 would delete 1,234 blocks to revert job 3.\n"
        "\n"
        "Other jobs own 12 of these blocks.\n"
        "\n"
        "56 more blocks would stay, because other jobs block the same accounts.\n"
        "\n"
        "To delete these blocks: bluesky-blocker start 4 --expect 1234"
    )


def test_revert_counts_of_one_use_the_singular() -> None:
    summary = RevertSummary(
        job_id=4, records_to_delete=1, records_of_other_jobs=0, records_to_hand_over=0
    )

    assert describe_revert(3, summary) == (
        "Job 4 would delete 1 block to revert job 3.\n"
        "\n"
        "To delete these blocks: bluesky-blocker start 4 --expect 1"
    )


def test_shared_times_are_described_with_their_jobs() -> None:
    shared_times = [
        SharedTime(
            created_at="2026-01-03T03:04:05.000Z", block_count=1_234, lost_count=1_234, job_id=None
        ),
        SharedTime(
            created_at="2026-01-02T03:04:05.000Z", block_count=9_000, lost_count=2_000, job_id=2
        ),
        SharedTime(created_at="2026-01-01T03:04:05.000Z", block_count=12, lost_count=0, job_id=1),
    ]

    assert describe_shared_times(shared_times) == (
        "These creation times are shared by several blocks:\n"
        "\n"
        "  2026-01-03T03:04:05.000Z: 1,234 blocks, lost\n"
        "  2026-01-02T03:04:05.000Z: 9,000 blocks, job 2, which has lost 2,000 of them\n"
        "  2026-01-01T03:04:05.000Z: 12 blocks, job 1\n"
        "\n"
        "To get the lost blocks of one time back: bluesky-blocker rebuild --created-at TIME"
    )


def test_no_shared_time_says_so() -> None:
    assert describe_shared_times([]) == "No creation time is shared by several blocks."


def test_rebuilt_job_is_described_with_its_losses_and_its_undo() -> None:
    rebuilt = RebuiltJob(job_id=3, block_count=1_234, is_new=True)

    assert describe_rebuilt_job(rebuilt, "2026-01-02T03:04:05.000Z") == (
        "Job 3 now has the 1,234 lost blocks that were created at 2026-01-02T03:04:05.000Z.\n"
        "\n"
        "The posts and the reasons for these blocks are lost. If a block was handed over "
        "to another job, it is in the job that created it.\n"
        "\n"
        "To undo this job, save a preview: bluesky-blocker revert 3"
    )


def test_known_job_that_gets_one_block_back_keeps_its_posts() -> None:
    rebuilt = RebuiltJob(job_id=3, block_count=1, is_new=False)

    assert describe_rebuilt_job(rebuilt, "2026-01-02T03:04:05.000Z") == (
        "Job 3 now has the 1 lost block that was created at 2026-01-02T03:04:05.000Z.\n"
        "\n"
        "To undo this job, save a preview: bluesky-blocker revert 3"
    )


def test_revert_counts_of_one_with_other_jobs_use_the_singular() -> None:
    summary = RevertSummary(
        job_id=4, records_to_delete=1, records_of_other_jobs=1, records_to_hand_over=1
    )

    assert describe_revert(3, summary) == (
        "Job 4 would delete 1 block to revert job 3.\n"
        "\n"
        "Other jobs own 1 of these blocks.\n"
        "\n"
        "1 more block would stay, because other jobs block the same accounts.\n"
        "\n"
        "To delete these blocks: bluesky-blocker start 4 --expect 1"
    )


def test_cancelled_revert_can_be_resumed(
    tmp_path: Path,
    bluesky: FakeBluesky,
    clock: FakeClock,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _block_and_complete(tmp_path, bluesky, clock)
    assert _command(tmp_path, bluesky, clock, "revert", "1") == 0
    assert _command(tmp_path, bluesky, clock, "start", "2", "--expect", "2") == 0
    assert _command(tmp_path, bluesky, clock, "cancel", "2") == 0
    capsys.readouterr()

    assert _command(tmp_path, bluesky, clock, "resume", "2") == 0

    assert capsys.readouterr().out == "Job 2 is queued again.\n"
    _run_worker(tmp_path, bluesky, clock)
    assert _job_status(tmp_path, 2) == "completed"
    assert bluesky.blocks == {}


def test_status_prints_every_job(
    tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock, capsys: pytest.CaptureFixture[str]
) -> None:
    _preview_dids(tmp_path, bluesky, clock, ALICE, BOB)
    _preview_dids(tmp_path, bluesky, clock, CAROL)
    _check_in(tmp_path, clock)
    capsys.readouterr()

    assert _requests_of(bluesky, clock, tmp_path, "status") == []

    assert capsys.readouterr().out == (
        "Job 1 (block): preview, would block 2 accounts\n"
        "Job 2 (block): preview, would block 1 account\n"
    )


def test_status_of_one_job(
    tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock, capsys: pytest.CaptureFixture[str]
) -> None:
    _preview_dids(tmp_path, bluesky, clock, ALICE, BOB)
    _check_in(tmp_path, clock)
    capsys.readouterr()

    assert _requests_of(bluesky, clock, tmp_path, "status", "1") == []

    assert capsys.readouterr().out == (
        "Job 1 (block): preview, would block 2 accounts\n\nAccounts:\n  pending: 2\n"
    )


def test_healthcheck_follows_the_heartbeat(
    tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock, capsys: pytest.CaptureFixture[str]
) -> None:
    def check_health() -> int:
        environment = {DATA_DIRECTORY_VARIABLE: str(tmp_path)}
        return run(["healthcheck"], environment, bluesky.make_client(), clock)

    assert check_health() == 1
    assert capsys.readouterr().err == "bluesky-blocker: The worker has never run.\n"

    _check_in(tmp_path, clock)
    assert check_health() == 0
    assert capsys.readouterr() == ("", "")

    clock.time += LONGEST_SILENCE + timedelta(seconds=1)
    assert check_health() == 1
    assert capsys.readouterr().err == (
        "bluesky-blocker: The worker is not running. It last checked in at 2026-12-28 12:00 UTC.\n"
    )
    assert not (tmp_path / LEDGER_FILE).exists()


def test_status_says_that_the_worker_is_not_running(
    tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock, capsys: pytest.CaptureFixture[str]
) -> None:
    _preview_dids(tmp_path, bluesky, clock, ALICE)
    capsys.readouterr()

    assert _command(tmp_path, bluesky, clock, "status") == 0
    assert capsys.readouterr().out == (
        "The worker has never run.\n\nJob 1 (block): preview, would block 1 account\n"
    )

    _check_in(tmp_path, clock)
    clock.time += LONGEST_SILENCE + timedelta(seconds=1)
    assert _command(tmp_path, bluesky, clock, "status") == 0
    captured = capsys.readouterr()
    assert captured.out == (
        "The worker is not running. It last checked in at 2026-12-28 12:00 UTC.\n\n"
        "Job 1 (block): preview, would block 1 account\n"
    )
    assert captured.err == ""


def _json_command(
    data_directory: Path,
    bluesky: FakeBluesky,
    clock: FakeClock,
    capsys: pytest.CaptureFixture[str],
    *arguments: str,
    exit_status: int = 0,
    settings: dict[str, str] | None = None,
) -> Any:
    """Run a command with --json, and return the one document that it prints."""
    capsys.readouterr()
    environment = {**_environment(data_directory), **(settings or {})}
    result = run([*arguments, "--json"], environment, bluesky.make_client(), clock)
    assert result == exit_status
    (line,) = capsys.readouterr().out.splitlines()
    return json.loads(line)


def test_a_program_can_block_and_revert_without_reading_prose(
    tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock, capsys: pytest.CaptureFixture[str]
) -> None:
    def command(*arguments: str) -> Any:
        return _json_command(tmp_path, bluesky, clock, capsys, *arguments)

    bluesky.follow(CAROL)
    list_path = _write(tmp_path / "accounts.txt", f"{ALICE}\n{BOB}\n{CAROL}\n")

    preview = command("preview", "--dids", str(list_path))
    carol = {
        "did": CAROL,
        "handle": None,
        "status": "skipped",
        "exclusion": "following",
        "choice": None,
        "is_followed": True,
        "tie": None,
    }
    assert preview["excluded"].pop("following") == 1
    assert set(preview["excluded"].values()) == {0}
    assert preview == {
        "job_id": 1,
        "action": "block",
        "status": "preview",
        "accounts_to_block": 2,
        "excluded": preview["excluded"],
        "followed": [carol],
        "tie_count": 0,
    }
    job = str(preview["job_id"])
    assert command("items", job, "--excluded", "following") == {
        "job_id": 1,
        "items": [carol],
        "next_cursor": None,
    }
    bob = {
        "did": BOB,
        "handle": None,
        "status": "skipped",
        "exclusion": "deselected",
        "choice": "deselected",
        "is_followed": False,
        "tie": None,
    }
    deselected = {"job_id": 1, "accounts_to_block": 1, "items": [bob]}
    assert command("deselect", job, BOB) == deselected
    assert command("clear-choice", job, BOB)["accounts_to_block"] == 2
    queued = {"job_id": 1, "action": "block", "status": "queued"}
    assert command("start", job, "--expect", str(preview["accounts_to_block"])) == queued
    assert command("cancel", job) == {"job_id": 1, "status": "cancelled"}
    assert command("resume", job) == queued
    _run_worker(tmp_path, bluesky, clock)
    assert set(bluesky.blocks.values()) == {ALICE, BOB}

    revert = command("revert", job)
    assert revert == {
        "job_id": 2,
        "action": "revert",
        "status": "preview",
        "target_job_id": 1,
        "blocks_to_delete": 2,
        "blocks_of_other_jobs": 0,
        "blocks_to_hand_over": 0,
    }
    started = command("start", "2", "--expect", str(revert["blocks_to_delete"]))
    assert started == {"job_id": 2, "action": "revert", "status": "queued"}
    _run_worker(tmp_path, bluesky, clock)
    assert bluesky.blocks == {}


def test_collected_accounts_become_a_job_that_blocks_them(
    tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock, capsys: pytest.CaptureFixture[str]
) -> None:
    bluesky.app_view.likers[POST_URI] = {ALICE: "alice.example"}
    bluesky.app_view.reposters[POST_URI] = {BOB: "bob.example", CAROL: "carol.example"}
    bluesky.follow(CAROL)

    assert _command(tmp_path, bluesky, clock, "collect", POST_URL, "--likers", "--reposters") == 0

    output = capsys.readouterr().out
    assert output.startswith("Job 1 would block 2 accounts.\n\nLeft out:\n  following: 1\n")
    assert output.endswith("bluesky-blocker start 1 --expect 2\n")
    assert _command(tmp_path, bluesky, clock, "start", "1", "--expect", "2") == 0
    _run_worker(tmp_path, bluesky, clock)
    assert sorted(bluesky.blocks.values()) == [ALICE, BOB]


def test_collect_can_include_followed_accounts(
    tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock, capsys: pytest.CaptureFixture[str]
) -> None:
    bluesky.app_view.likers[POST_URI] = {ALICE: "alice.example"}
    bluesky.follow(ALICE)

    options = ["--likers", "--include-followed"]
    result = _json_command(tmp_path, bluesky, clock, capsys, "collect", POST_URL, *options)

    assert result["accounts_to_block"] == 1


@pytest.mark.parametrize(
    ("arguments", "name"),
    [
        ([POST_URL], "invalid_input"),
        ([POST_URL, "--followers"], "invalid_input"),
        (["https://example.com/", "--likers"], "invalid_input"),
        ([f"{POST_URL}b", "--likers"], "page_not_found"),
        ([POST_URL, "--reposters"], "no_accounts"),
        ([POST_URL, "--likers"], "too_many_accounts"),
    ],
)
def test_collect_that_is_refused_has_a_named_error_and_saves_nothing(
    tmp_path: Path,
    bluesky: FakeBluesky,
    clock: FakeClock,
    capsys: pytest.CaptureFixture[str],
    arguments: list[str],
    name: str,
) -> None:
    bluesky.app_view.likers[POST_URI] = {ALICE: "alice.example", BOB: "bob.example"}

    document = _json_command(
        tmp_path,
        bluesky,
        clock,
        capsys,
        "collect",
        *arguments,
        exit_status=1,
        settings={"BLUESKY_BLOCKER_MAX_SEARCH_SIZE": "1"},
    )

    assert document["error"]["name"] == name
    # It fails before the minutes that it takes to read the account.
    assert bluesky.requests == []
    assert _json_command(tmp_path, bluesky, clock, capsys, "status")["jobs"] == []


def test_json_status_has_the_worker_and_the_jobs(
    tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock, capsys: pytest.CaptureFixture[str]
) -> None:
    _preview_dids(tmp_path, bluesky, clock, ALICE, BOB)
    _preview_dids(tmp_path, bluesky, clock, CAROL)
    assert _command(tmp_path, bluesky, clock, "start", "1", "--expect", "2") == 0

    report = _json_command(tmp_path, bluesky, clock, capsys, "status")

    assert report["now"] == clock.now().isoformat()
    assert report["worker"] == {"is_running": False, "problem": None, "problem_at": None}
    # Nobody is signed in.
    assert report["next_send_time"] is None
    assert [(job["job_id"], job["status"]) for job in report["jobs"]] == [
        (1, "queued"),
        (2, "preview"),
    ]
    started_job = report["jobs"][0]
    assert started_job["counts"]["pending"] == 2
    assert started_job["started_at"] == clock.now().isoformat()
    assert started_job["finished_at"] is None

    _check_in(tmp_path, clock)
    one_job = _json_command(tmp_path, bluesky, clock, capsys, "status", "2")
    assert one_job["worker"]["is_running"] is True
    assert [job["job_id"] for job in one_job["jobs"]] == [2]


def test_json_rebuild_lists_and_returns_lost_blocks(
    tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock, capsys: pytest.CaptureFixture[str]
) -> None:
    _block_and_complete(tmp_path, bluesky, clock)
    new_directory = tmp_path / "new"
    new_directory.mkdir()

    listed = _json_command(new_directory, bluesky, clock, capsys, "rebuild")
    (shared_time,) = listed["shared_times"]
    created_at = shared_time.pop("created_at")
    assert shared_time == {"block_count": 2, "lost_count": 2, "job_id": None}

    rebuilt = _json_command(
        new_directory, bluesky, clock, capsys, "rebuild", "--created-at", created_at
    )
    assert rebuilt == {"job_id": 1, "block_count": 2, "is_new": True}


@pytest.mark.parametrize("command", ["preview", "collect", "start", "resume", "revert"])
def test_background_command_sends_nothing_and_names_its_task(
    tmp_path: Path,
    bluesky: FakeBluesky,
    clock: FakeClock,
    capsys: pytest.CaptureFixture[str],
    command: str,
) -> None:
    _block_and_complete(tmp_path, bluesky, clock)
    _preview_dids(tmp_path, bluesky, clock, CAROL)
    _preview_dids(tmp_path, bluesky, clock, CAROL)
    assert _command(tmp_path, bluesky, clock, "start", "3", "--expect", "1") == 0
    assert _command(tmp_path, bluesky, clock, "cancel", "3") == 0
    arguments = {
        "preview": ["--dids", str(tmp_path / "accounts.txt")],
        "collect": [POST_URL, "--likers"],
        "start": ["2", "--expect", "1"],
        "resume": ["3"],
        "revert": ["1"],
    }[command]
    bluesky.app_view.likers[POST_URI] = {ALICE: "alice.example"}
    request_count = len(bluesky.requests)
    bluesky.app_view.requests.clear()

    task = _json_command(tmp_path, bluesky, clock, capsys, command, *arguments, "--background")
    assert (task["task_id"], task["operation"], task["status"]) == (1, command, "pending")
    assert _command(tmp_path, bluesky, clock, "task", "1") == 0
    assert capsys.readouterr().out == f"Task 1 ({command}): waits for the worker\n"
    assert len(bluesky.requests) == request_count
    assert bluesky.app_view.requests == []

    _run_worker(tmp_path, bluesky, clock)
    finished = _json_command(tmp_path, bluesky, clock, capsys, "task", "1")
    assert finished["status"] == "done"
    assert (
        finished["result"]["job_id"]
        == {"preview": 4, "collect": 4, "start": 2, "resume": 3, "revert": 4}[command]
    )
    assert finished["error"] is None
    assert _command(tmp_path, bluesky, clock, "task", "1") == 0
    header, *result = capsys.readouterr().out.splitlines()
    assert header == f"Task 1 ({command}): done"
    assert json.loads("\n".join(result)) == finished["result"]


def test_failed_task_shows_its_error(
    tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock, capsys: pytest.CaptureFixture[str]
) -> None:
    _preview_dids(tmp_path, bluesky, clock, ALICE)
    assert _command(tmp_path, bluesky, clock, "start", "1", "--expect", "5", "--background") == 0
    _run_worker(tmp_path, bluesky, clock)

    task = _json_command(tmp_path, bluesky, clock, capsys, "task", "1")
    assert (task["status"], task["result"]) == ("failed", None)
    assert task["error"]["name"] == "unexpected_count"
    assert _command(tmp_path, bluesky, clock, "task", "1") == 0
    assert capsys.readouterr().out == (
        "Task 1 (start): failed. job 1 would block 1 accounts, not the expected 5\n"
    )
    unknown = _json_command(tmp_path, bluesky, clock, capsys, "task", "2", exit_status=1)
    assert unknown["error"]["name"] == "unknown_task"


def test_json_errors_have_names_and_numbers(
    tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock, capsys: pytest.CaptureFixture[str]
) -> None:
    def fail(*arguments: str, settings: dict[str, str] | None = None) -> Any:
        document = _json_command(
            tmp_path, bluesky, clock, capsys, *arguments, exit_status=1, settings=settings
        )
        assert document["error"].pop("message")
        return document

    _preview_dids(tmp_path, bluesky, clock, ALICE, BOB)

    assert fail("status", "9") == {"error": {"name": "unknown_job"}}
    assert fail("start", "1", "--expect", "3") == {
        "error": {"name": "unexpected_count", "expected_count": 3, "actual_count": 2}
    }
    small_jobs = {"BLUESKY_BLOCKER_MAX_JOB_SIZE": "1"}
    assert fail("start", "1", "--expect", "2", settings=small_jobs) == {
        "error": {"name": "job_too_large", "actual_count": 2, "maximum_count": 1}
    }
    allowed = _json_command(
        *(tmp_path, bluesky, clock, capsys, "start", "1", "--expect", "2", "--allow-large"),
        settings=small_jobs,
    )
    assert allowed["status"] == "queued"
    assert fail("preview", "--dids", str(tmp_path / "missing")) == {
        "error": {"name": "file_unavailable"}
    }
    assert fail("status", settings={DAILY_CAP_VARIABLE: "many"}) == {
        "error": {"name": "invalid_settings"}
    }


def test_commands_never_sign_in(tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock) -> None:
    environment = {**_environment(tmp_path), APP_PASSWORD_VARIABLE: APP_PASSWORD}
    list_path = _write(tmp_path / "accounts.txt", f"{ALICE}\n{BOB}\n")

    def command_requests(*arguments: str, exit_status: int = 0) -> list[str]:
        first_index = len(bluesky.requests)
        assert run(list(arguments), environment, bluesky.make_client(), clock) == exit_status
        return [request.method for request in bluesky.requests[first_index:]]

    preview_methods = command_requests("preview", "--dids", str(list_path))
    status_methods = [*command_requests("status"), *command_requests("status", "1")]
    assert status_methods == []
    methods = [
        *preview_methods,
        *command_requests("items", "1"),
        *command_requests("deselect", "1", ALICE),
        *command_requests("select", "1", ALICE),
        *command_requests("start", "1", "--expect", "2"),
        *command_requests("cancel", "1"),
        *command_requests("resume", "1"),
    ]
    _run_worker(tmp_path, bluesky, clock)
    methods += command_requests("rebuild")
    methods += command_requests(
        "rebuild", "--created-at", "2000-01-01T00:00:00.000Z", exit_status=1
    )
    methods += command_requests("revert", "1")
    methods += command_requests("start", "2", "--expect", "2")
    _run_worker(tmp_path, bluesky, clock)
    methods += command_requests("healthcheck")

    assert LIST_RECORDS in methods
    assert not [method for method in methods if method.startswith(SESSION_METHODS)]
    assert APPLY_WRITES not in methods


@pytest.fixture
def package_logger() -> Iterator[logging.Logger]:
    """The logger that the worker command changes, which is restored after the test."""
    logger = logging.getLogger("bluesky_blocker")
    handlers, level = list(logger.handlers), logger.level
    yield logger
    logger.handlers[:] = handlers
    logger.setLevel(level)


@pytest.mark.usefixtures("package_logger")
def test_worker_command_runs_the_worker_and_shows_only_its_messages(
    tmp_path: Path,
    bluesky: FakeBluesky,
    clock: FakeClock,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    used_settings = []

    def run_worker(settings: Settings, _: object) -> None:
        used_settings.append(settings)
        logging.getLogger("httpx").info("GET a synthetic address with a DID")
        logging.getLogger("bluesky_blocker.worker").info("The worker has started")

    monkeypatch.setattr(cli, "run_worker", run_worker)
    monkeypatch.setattr(logging.getLogger("httpx"), "level", logging.INFO)

    assert _command(tmp_path, bluesky, clock, "worker") == 0

    assert used_settings == [read_settings(_environment(tmp_path))]
    assert re.fullmatch(
        r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ INFO The worker has started\n", capsys.readouterr().err
    )


@pytest.mark.usefixtures("package_logger")
def test_worker_with_a_wrong_setting_does_not_start(
    tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock, capsys: pytest.CaptureFixture[str]
) -> None:
    environment = {**_environment(tmp_path), DAILY_CAP_VARIABLE: "many"}

    assert run(["worker"], environment, bluesky.make_client(), clock) == 1

    assert DAILY_CAP_VARIABLE in capsys.readouterr().err


@pytest.mark.usefixtures("package_logger")
def test_second_worker_does_not_start(
    tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock, capsys: pytest.CaptureFixture[str]
) -> None:
    environment = {**_environment(tmp_path), APP_PASSWORD_VARIABLE: APP_PASSWORD}

    with hold_worker_lock(tmp_path):
        assert run(["worker"], environment, bluesky.make_client(), clock) == 1

    assert capsys.readouterr().err == (
        f"bluesky-blocker: another worker is already using {tmp_path}\n"
    )


@pytest.mark.usefixtures("package_logger")
def test_unexpected_error_of_the_worker_is_not_hidden(
    tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail(_: Settings, __: object) -> None:
        raise sqlite3.OperationalError("database or disk is full")

    monkeypatch.setattr(cli, "run_worker", fail)

    with pytest.raises(sqlite3.OperationalError):
        _command(tmp_path, bluesky, clock, "worker")
