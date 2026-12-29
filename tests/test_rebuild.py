"""Tests for getting a lost job back from the blocks on the account."""

import re
import sqlite3
from collections.abc import Iterator
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from fake_clock import FakeClock
from fake_pds import BLOCK, FakeBluesky

from bluesky_blocker.backup import SNAPSHOT_DIRECTORY, SNAPSHOT_FILE, save_snapshot
from bluesky_blocker.cli import run
from bluesky_blocker.config import (
    APP_PASSWORD_VARIABLE,
    DATA_DIRECTORY_VARIABLE,
    read_settings,
)
from bluesky_blocker.ledger import bind_owner, open_ledger
from bluesky_blocker.rebuild import (
    RebuildError,
    RebuiltJob,
    SharedTime,
    find_shared_times,
    rebuild_job,
)
from bluesky_blocker.repository import Record
from bluesky_blocker.tid import next_record_key
from bluesky_blocker.worker import LEDGER_FILE, Worker

START = datetime(2026, 12, 28, 12, tzinfo=UTC)
# Later than the keys of the blocks in the unit tests below, which are all made at START.
LATER = START + timedelta(hours=1)
APP_PASSWORD = "synthetic-app-password"
ALICE = "did:plc:alice"
BOB = "did:plc:bob"
CAROL = "did:plc:carol"
MANUAL = "did:plc:manual"
CREATED_AT = "2026-12-28T12:00:00.000Z"
OTHER_CREATED_AT = "2026-01-01T00:00:00.000Z"


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock(START)


@pytest.fixture
def bluesky(clock: FakeClock) -> FakeBluesky:
    return FakeBluesky(clock)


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


def _environment(data_directory: Path) -> dict[str, str]:
    """Return the settings for a ledger that has its account, as after the first sign-in."""
    with closing(open_ledger(data_directory / LEDGER_FILE, START)) as connection:
        bind_owner(connection, FakeBluesky.did)
    return {DATA_DIRECTORY_VARIABLE: str(data_directory)}


def _command(data_directory: Path, bluesky: FakeBluesky, clock: FakeClock, *arguments: str) -> int:
    return run(list(arguments), _environment(data_directory), bluesky.make_client(), clock)


def _run_worker(data_directory: Path, bluesky: FakeBluesky, clock: FakeClock) -> None:
    """Run the real worker until it has nothing left to do."""
    environment = {**_environment(data_directory), APP_PASSWORD_VARIABLE: APP_PASSWORD}
    stopping_clock = _StopWhenIdle(clock)
    worker = Worker(read_settings(environment), bluesky.make_client(), stopping_clock)
    stopping_clock.worker = worker
    worker.run()


def _write_list(tmp_path: Path, dids: tuple[str, ...]) -> Path:
    path = tmp_path / "accounts.txt"
    path.write_text("".join(f"{did}\n" for did in dids), encoding="utf-8")
    return path


def _block_accounts(
    tmp_path: Path, data_directory: Path, bluesky: FakeBluesky, clock: FakeClock, *dids: str
) -> None:
    """Block these accounts as job 1, and run the worker until the job is completed."""
    list_path = _write_list(tmp_path, dids)
    assert _command(data_directory, bluesky, clock, "preview", "--dids", str(list_path)) == 0
    assert _command(data_directory, bluesky, clock, "start", "1", "--expect", str(len(dids))) == 0
    _run_worker(data_directory, bluesky, clock)
    assert _job_status(data_directory, 1) == "completed"


def _created_at_of(bluesky: FakeBluesky, did: str) -> str:
    """Return the creation time of the one block of an account, as the account shows it."""
    (created_at,) = [
        value["createdAt"]
        for value in bluesky.read_records(BLOCK).values()
        if value["subject"] == did
    ]
    return str(created_at)


def _records_on_account(bluesky: FakeBluesky) -> list[Record]:
    return [Record(key=key, value=value) for key, value in bluesky.read_records(BLOCK).items()]


def _record(key: str, did: str, created_at: str) -> Record:
    return Record(key=key, value={"$type": BLOCK, "subject": did, "createdAt": created_at})


def _keys(count: int) -> list[str]:
    """Return keys in the order the worker makes them, all at START."""
    keys: list[str] = []
    for _ in range(count):
        keys.append(next_record_key(START, keys[-1] if keys else None))
    return keys


def _job_status(data_directory: Path, job_id: int) -> str:
    with closing(open_ledger(data_directory / LEDGER_FILE, START)) as connection:
        (status,) = connection.execute("SELECT status FROM jobs WHERE id = ?", (job_id,)).fetchone()
    return str(status)


def _dump(data_directory: Path) -> str:
    with closing(open_ledger(data_directory / LEDGER_FILE, START)) as connection:
        return "\n".join(connection.iterdump())


@pytest.fixture
def ledger(tmp_path: Path) -> Iterator[sqlite3.Connection]:
    """An empty ledger, for the functions that take a connection."""
    with closing(open_ledger(tmp_path / LEDGER_FILE, START)) as connection:
        yield connection


def _count(connection: sqlite3.Connection, table: str) -> int:
    (count,) = connection.execute(f"SELECT count(*) FROM {table}").fetchone()
    return int(count)


def _largest_key(connection: sqlite3.Connection) -> Any:
    (largest,) = connection.execute("SELECT max(rkey) FROM items").fetchone()
    return largest


def _subjects_of_job(connection: sqlite3.Connection, job_id: int) -> list[str]:
    rows = connection.execute(
        "SELECT subject_did FROM items WHERE job_id = ? ORDER BY id", (job_id,)
    )
    return [str(subject) for (subject,) in rows]


def test_rebuilt_job_can_be_reverted(
    tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock
) -> None:
    data_directory = tmp_path / "data"
    data_directory.mkdir()
    bluesky.block(MANUAL)
    clock.sleep(60)
    _block_accounts(tmp_path, data_directory, bluesky, clock, ALICE, BOB, CAROL)
    created_at = _created_at_of(bluesky, ALICE)
    lost_ledger_directory = tmp_path / "lost"
    lost_ledger_directory.mkdir()

    assert (
        _command(lost_ledger_directory, bluesky, clock, "rebuild", "--created-at", created_at) == 0
    )
    assert _command(lost_ledger_directory, bluesky, clock, "revert", "1") == 0
    assert _command(lost_ledger_directory, bluesky, clock, "start", "2", "--expect", "3") == 0
    _run_worker(lost_ledger_directory, bluesky, clock)

    assert _job_status(lost_ledger_directory, 2) == "completed"
    assert list(bluesky.blocks.values()) == [MANUAL]


def test_rebuild_refuses_a_known_job(
    tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock, capsys: pytest.CaptureFixture[str]
) -> None:
    data_directory = tmp_path / "data"
    data_directory.mkdir()
    _block_accounts(tmp_path, data_directory, bluesky, clock, ALICE, BOB)
    created_at = _created_at_of(bluesky, ALICE)
    ledger_before = _dump(data_directory)
    capsys.readouterr()

    assert _command(data_directory, bluesky, clock, "rebuild", "--created-at", created_at) == 1

    assert capsys.readouterr().err == (
        f"bluesky-blocker: job 1 already has the blocks created at {created_at}\n"
    )
    assert _dump(data_directory) == ledger_before


def test_shared_times_are_listed_with_their_jobs(
    tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock
) -> None:
    data_directory = tmp_path / "data"
    data_directory.mkdir()
    bluesky.block(MANUAL)
    clock.sleep(60)
    _block_accounts(tmp_path, data_directory, bluesky, clock, ALICE, BOB)
    job_created_at = _created_at_of(bluesky, ALICE)
    # Blocks with times of their own, which are not shared, so they are not listed.
    clock.sleep(60)
    bluesky.block("did:plc:dave")
    # Two blocks that share a time, which no job has.
    bluesky.add_record(
        BLOCK,
        "unknown1",
        {"$type": BLOCK, "subject": "did:plc:erin", "createdAt": OTHER_CREATED_AT},
    )
    bluesky.add_record(
        BLOCK,
        "unknown2",
        {"$type": BLOCK, "subject": "did:plc:frank", "createdAt": OTHER_CREATED_AT},
    )

    with closing(open_ledger(data_directory / LEDGER_FILE, START)) as connection:
        shared_times = find_shared_times(connection, _records_on_account(bluesky))

    assert shared_times == [
        SharedTime(created_at=job_created_at, block_count=2, lost_count=0, job_id=1),
        SharedTime(created_at=OTHER_CREATED_AT, block_count=2, lost_count=2, job_id=None),
    ]


def test_unknown_time_is_refused(ledger: sqlite3.Connection) -> None:
    alice_key, bob_key = _keys(2)
    records = [_record(alice_key, ALICE, CREATED_AT), _record(bob_key, BOB, CREATED_AT)]

    with pytest.raises(
        RebuildError, match=re.escape(f"no block was created at {OTHER_CREATED_AT}")
    ):
        rebuild_job(ledger, records, OTHER_CREATED_AT, LATER)

    assert _count(ledger, "jobs") == 0


def test_key_that_is_not_a_tid_is_refused(ledger: sqlite3.Connection) -> None:
    valid_key = _keys(1)[0]
    records = [_record("not-a-tid", ALICE, CREATED_AT), _record(valid_key, BOB, CREATED_AT)]

    with pytest.raises(
        RebuildError,
        match=re.escape(
            "the block not-a-tid was not created by this program, "
            "because its key is not a valid record key"
        ),
    ):
        rebuild_job(ledger, records, CREATED_AT, LATER)

    # Nothing was saved, so the worker's next key is not chosen from these blocks.
    assert _count(ledger, "jobs") == 0
    assert _largest_key(ledger) is None


def test_key_from_the_future_is_refused(ledger: sqlite3.Connection) -> None:
    future_key = next_record_key(START + timedelta(hours=2), None)
    records = [_record(future_key, ALICE, CREATED_AT), _record(_keys(1)[0], BOB, CREATED_AT)]

    with pytest.raises(
        RebuildError,
        match=re.escape(
            f"the block {future_key} was not created by this program, "
            "because its key is not a valid record key"
        ),
    ):
        rebuild_job(ledger, records, CREATED_AT, LATER)

    assert _count(ledger, "jobs") == 0
    assert _largest_key(ledger) is None


def test_two_blocks_of_one_account_are_refused(ledger: sqlite3.Connection) -> None:
    first_key, second_key = _keys(2)
    records = [_record(first_key, ALICE, CREATED_AT), _record(second_key, ALICE, CREATED_AT)]

    with pytest.raises(
        RebuildError,
        match=re.escape(f"two blocks created at {CREATED_AT} are for {ALICE}"),
    ):
        rebuild_job(ledger, records, CREATED_AT, LATER)

    assert _count(ledger, "jobs") == 0
    assert _count(ledger, "items") == 0


def _restore_copy_from_before_job_2(
    data_directory: Path, tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock, *dids: str
) -> str:
    """Let job 2 block these accounts, and then restore a copy of the ledger from its start.

    Return the creation time of the blocks of job 2. Job 1 is completed, so the copy is of a
    ledger with a recent listing.
    """
    _block_accounts(tmp_path, data_directory, bluesky, clock, ALICE)
    list_path = _write_list(tmp_path, dids)
    assert _command(data_directory, bluesky, clock, "preview", "--dids", str(list_path)) == 0
    assert _command(data_directory, bluesky, clock, "start", "2", "--expect", str(len(dids))) == 0
    with closing(open_ledger(data_directory / LEDGER_FILE, START)) as connection:
        save_snapshot(connection, data_directory)
    # The worker replaces the snapshot when the job ends.
    old_ledger = (data_directory / SNAPSHOT_DIRECTORY / SNAPSHOT_FILE).read_bytes()
    _run_worker(data_directory, bluesky, clock)
    assert set(dids) <= set(bluesky.blocks.values())

    for path in data_directory.glob(f"{LEDGER_FILE}*"):
        path.unlink()
    (data_directory / LEDGER_FILE).write_bytes(old_ledger)
    return _created_at_of(bluesky, dids[0])


def test_restored_ledger_gets_its_later_blocks_back(
    tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock, capsys: pytest.CaptureFixture[str]
) -> None:
    created_at = _restore_copy_from_before_job_2(tmp_path, tmp_path, bluesky, clock, BOB, CAROL)
    blocks_before = bluesky.blocks

    _run_worker(tmp_path, bluesky, clock)

    # The worker has seen that the accounts are blocked, and has not blocked them again.
    assert bluesky.blocks == blocks_before
    assert _job_status(tmp_path, 2) == "completed"
    capsys.readouterr()
    assert _command(tmp_path, bluesky, clock, "rebuild", "--created-at", created_at) == 0
    assert capsys.readouterr().out.startswith("Job 2 now has the 2 lost blocks")

    assert _command(tmp_path, bluesky, clock, "revert", "2") == 0
    assert _command(tmp_path, bluesky, clock, "start", "3", "--expect", "2") == 0
    _run_worker(tmp_path, bluesky, clock)
    assert list(bluesky.blocks.values()) == [ALICE]


def test_blocks_can_go_back_to_a_job_before_the_worker_runs(
    tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock
) -> None:
    created_at = _restore_copy_from_before_job_2(tmp_path, tmp_path, bluesky, clock, BOB, CAROL)
    blocks_before = bluesky.blocks

    assert _command(tmp_path, bluesky, clock, "rebuild", "--created-at", created_at) == 0
    _run_worker(tmp_path, bluesky, clock)

    assert bluesky.blocks == blocks_before
    with closing(open_ledger(tmp_path / LEDGER_FILE, START)) as connection:
        owned_blocks = dict(
            connection.execute("SELECT rkey, subject_did FROM items WHERE status = 'applied'")
        )
    assert owned_blocks == blocks_before


def test_blocks_go_back_to_a_job_that_was_reverted_without_them(
    tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock
) -> None:
    created_at = _restore_copy_from_before_job_2(tmp_path, tmp_path, bluesky, clock, BOB, CAROL)
    _run_worker(tmp_path, bluesky, clock)
    assert _command(tmp_path, bluesky, clock, "revert", "2") == 0
    assert _command(tmp_path, bluesky, clock, "start", "3", "--expect", "0") == 0
    _run_worker(tmp_path, bluesky, clock)

    assert _command(tmp_path, bluesky, clock, "rebuild", "--created-at", created_at) == 0
    assert _command(tmp_path, bluesky, clock, "revert", "2") == 0
    assert _command(tmp_path, bluesky, clock, "start", "4", "--expect", "2") == 0
    _run_worker(tmp_path, bluesky, clock)

    assert list(bluesky.blocks.values()) == [ALICE]


def test_job_does_not_take_blocks_that_do_not_fit(
    tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock
) -> None:
    _block_accounts(tmp_path, tmp_path, bluesky, clock, ALICE)
    created_at = _created_at_of(bluesky, ALICE)
    new_key = next_record_key(clock.now(), None)
    ledger_before = _dump(tmp_path)

    with closing(open_ledger(tmp_path / LEDGER_FILE, START)) as connection:
        for did, problem in ((BOB, "has no account"), (ALICE, "has another block for")):
            records = [_record(new_key, did, created_at)]
            with pytest.raises(RebuildError, match=f"^job 1 {problem} {did}$"):
                rebuild_job(connection, records, created_at, clock.now())

    assert _dump(tmp_path) == ledger_before


def test_block_that_another_job_owns_is_not_lost(
    tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock
) -> None:
    _block_accounts(tmp_path, tmp_path, bluesky, clock, ALICE)
    (alice_key,) = bluesky.blocks
    # The same block, with a time that no job has.
    records = [_record(alice_key, ALICE, OTHER_CREATED_AT)]

    with closing(open_ledger(tmp_path / LEDGER_FILE, START)) as connection:
        with pytest.raises(RebuildError, match=r"^the ledger already has the blocks"):
            rebuild_job(connection, records, OTHER_CREATED_AT, clock.now())
        assert _count(connection, "jobs") == 1


def test_records_that_the_service_never_writes_are_ignored(ledger: sqlite3.Connection) -> None:
    first_key, second_key, *other_keys = _keys(8)
    records = [
        _record(first_key, ALICE, CREATED_AT),
        _record(second_key, BOB, CREATED_AT),
        # No creation time, for an account that already has a block.
        Record(key=other_keys[0], value={"$type": BLOCK, "subject": ALICE}),
        # A creation time that is a number, shared by two accounts.
        Record(key=other_keys[1], value={"subject": CAROL, "createdAt": 7}),
        Record(key=other_keys[2], value={"subject": "did:plc:dave", "createdAt": 7}),
        # A subject that is not a DID, with a creation time that two blocks share.
        _record(other_keys[3], "bob.example", OTHER_CREATED_AT),
        _record(other_keys[4], "alice.example", OTHER_CREATED_AT),
        # A subject that is a number, with the creation time of the job.
        Record(key=other_keys[5], value={"subject": 5, "createdAt": CREATED_AT}),
    ]

    assert find_shared_times(ledger, records) == [
        SharedTime(created_at=CREATED_AT, block_count=2, lost_count=2, job_id=None)
    ]
    rebuilt = rebuild_job(ledger, records, CREATED_AT, LATER)

    assert rebuilt == RebuiltJob(job_id=1, block_count=2, is_new=True)
    assert _subjects_of_job(ledger, 1) == [ALICE, BOB]


def test_new_blocks_get_later_keys_than_the_rebuilt_ones(
    tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock
) -> None:
    data_directory = tmp_path / "data"
    data_directory.mkdir()
    # Made at START, so the rebuilt job's keys are not earlier than the clock.
    bluesky.block(ALICE)
    created_at = _created_at_of(bluesky, ALICE)
    lost_ledger_directory = tmp_path / "lost"
    lost_ledger_directory.mkdir()
    assert (
        _command(lost_ledger_directory, bluesky, clock, "rebuild", "--created-at", created_at) == 0
    )
    list_path = _write_list(tmp_path, (CAROL,))

    assert _command(lost_ledger_directory, bluesky, clock, "preview", "--dids", str(list_path)) == 0
    assert _command(lost_ledger_directory, bluesky, clock, "start", "2", "--expect", "1") == 0
    _run_worker(lost_ledger_directory, bluesky, clock)

    (rebuilt_key,) = [key for key, did in bluesky.blocks.items() if did == ALICE]
    (new_key,) = [key for key, did in bluesky.blocks.items() if did == CAROL]
    assert new_key > rebuilt_key


def test_other_job_keeps_the_block_when_a_rebuilt_job_is_reverted(
    tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock
) -> None:
    data_directory = tmp_path / "data"
    data_directory.mkdir()
    _block_accounts(tmp_path, data_directory, bluesky, clock, ALICE, BOB, CAROL)
    created_at = _created_at_of(bluesky, ALICE)
    lost_ledger_directory = tmp_path / "lost"
    lost_ledger_directory.mkdir()
    assert (
        _command(lost_ledger_directory, bluesky, clock, "rebuild", "--created-at", created_at) == 0
    )
    # Alice is already blocked, so job 2 has no block of its own, and it keeps Alice's block.
    list_path = _write_list(tmp_path, (ALICE,))
    assert _command(lost_ledger_directory, bluesky, clock, "preview", "--dids", str(list_path)) == 0
    assert _command(lost_ledger_directory, bluesky, clock, "start", "2", "--expect", "0") == 0

    assert _command(lost_ledger_directory, bluesky, clock, "revert", "1") == 0
    assert _command(lost_ledger_directory, bluesky, clock, "start", "3", "--expect", "2") == 0
    _run_worker(lost_ledger_directory, bluesky, clock)

    assert list(bluesky.blocks.values()) == [ALICE]
