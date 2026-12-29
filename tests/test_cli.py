"""Tests for the bluesky-blocker command-line interface."""

import io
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
    DATA_DIRECTORY_VARIABLE,
    DEFAULT_DAILY_CAP,
    DEFAULT_HOURLY_CAP,
    HANDLE_VARIABLE,
    Settings,
    read_settings,
)
from bluesky_blocker.exclusions import Exclusion
from bluesky_blocker.health import LONGEST_SILENCE
from bluesky_blocker.jobs import JobItem, UnknownJobError, list_items, summarize_job
from bluesky_blocker.ledger import open_ledger
from bluesky_blocker.limits import Caps
from bluesky_blocker.rebuild import RebuiltJob, SharedTime
from bluesky_blocker.reverts import RevertSummary
from bluesky_blocker.worker import HEARTBEAT_FILE, LEDGER_FILE, Worker, hold_worker_lock

START = datetime(2026, 12, 28, 12, tzinfo=UTC)
CANDIDATES_FILE = Path(__file__).parent / "fixtures" / "candidates-v1.json"
LIST_RECORDS = "com.atproto.repo.listRecords"
APPLY_WRITES = "com.atproto.repo.applyWrites"
SESSION_METHODS = "com.atproto.server."
APP_PASSWORD = "synthetic-app-password"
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
    return {HANDLE_VARIABLE: FakeBluesky.handle, DATA_DIRECTORY_VARIABLE: str(data_directory)}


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
        return summarize_job(connection, job_id, frozenset()).accounts_to_block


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
    assert _command(tmp_path, bluesky, clock, "healthcheck") == 1
    assert capsys.readouterr().err == "bluesky-blocker: The worker has never run.\n"

    _check_in(tmp_path, clock)
    assert _command(tmp_path, bluesky, clock, "healthcheck") == 0
    assert capsys.readouterr() == ("", "")

    clock.time += LONGEST_SILENCE + timedelta(seconds=1)
    assert _command(tmp_path, bluesky, clock, "healthcheck") == 1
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

    def run_worker(settings: Settings) -> None:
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
def test_worker_without_a_password_does_not_start(
    tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _command(tmp_path, bluesky, clock, "worker") == 1

    assert capsys.readouterr().err == f"bluesky-blocker: {APP_PASSWORD_VARIABLE} is not set\n"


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
    def fail(_: Settings) -> None:
        raise sqlite3.OperationalError("database or disk is full")

    monkeypatch.setattr(cli, "run_worker", fail)

    with pytest.raises(sqlite3.OperationalError):
        _command(tmp_path, bluesky, clock, "worker")
