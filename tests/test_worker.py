"""Tests for the loop that runs the jobs without attention.

The worker runs in the test's own thread. Whatever happens at the same time, such as a command or
a signal, is an action that the clock runs while the worker sleeps, or that the fake server runs
between two requests.
"""

import logging
import shutil
import signal
import sqlite3
import subprocess
import sys
from collections.abc import Callable, Iterator
from contextlib import closing
from datetime import UTC, datetime, timedelta
from itertools import count, pairwise
from pathlib import Path

import httpx
import pytest
from fake_clock import FakeClock
from fake_pds import FOLLOW, FakeBluesky, FakePds, Fault, ReceivedRequest, give_up

from bluesky_blocker import backup as backup_module
from bluesky_blocker import worker as worker_module
from bluesky_blocker.account_lists import reconcile_ledger
from bluesky_blocker.backup import SNAPSHOT_DIRECTORY, SNAPSHOT_FILE
from bluesky_blocker.batches import Batch, SizeLimits, build_next_batch
from bluesky_blocker.clock import to_microseconds
from bluesky_blocker.config import (
    DEFAULT_DAILY_CAP,
    DEFAULT_HOURLY_CAP,
    POINTS_PER_CREATE,
    Settings,
    SettingsError,
)
from bluesky_blocker.jobs import (
    AccountLists,
    NamedAccount,
    cancel_job,
    list_items,
    preview_accounts,
    resume_job,
    start_job,
)
from bluesky_blocker.ledger import LedgerError, bind_owner, open_ledger
from bluesky_blocker.limits import MAXIMUM_BATCH_SIZE, Caps
from bluesky_blocker.repository import MAXIMUM_PAGE_FAILURES, BlockCreate, Repository
from bluesky_blocker.reverts import preview_revert, start_revert
from bluesky_blocker.worker import (
    HEARTBEAT_FILE,
    LEDGER_FILE,
    Worker,
    WorkerRunningError,
    run_worker,
)

NOW = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
SECOND = timedelta(seconds=1)
MINUTE = timedelta(minutes=1)
HOUR = timedelta(hours=1)
DAY = timedelta(hours=24)

ALICE = "did:plc:alice"
BOB = "did:plc:bob"
CAROL = "did:plc:carol"
DAVE = "did:web:dave.example"

LIST = "com.atproto.repo.listRecords"
READ = "com.atproto.repo.getRecord"
WRITE = "com.atproto.repo.applyWrites"
SIGN_IN = "com.atproto.server.createSession"

NO_LISTS = AccountLists(followed_dids=frozenset(), block_records={})
UNKNOWN_HANDLE = {"error": "InvalidRequest", "message": "Unable to resolve handle"}

LONGEST_SLICE = 5 * SECOND
LONGEST_RETRY_DELAY = 10 * MINUTE

# Later than the end of any test.
LAST_TIME = NOW + 3 * DAY
# Far more looks at the clock than the worker needs for all that it does at one time.
MAXIMUM_LOOKS = 5_000


class ScriptedClock(FakeClock):
    """A clock that runs actions at set times, while something sleeps.

    It fails a test that would never end, because the worker runs without a sleep or does not
    stop.
    """

    def __init__(self, time: datetime) -> None:
        super().__init__(time)
        self.after_sleep: Callable[[], object] = lambda: None
        self._actions: list[tuple[datetime, Callable[[], object]]] = []
        self._looks = 0

    def at(self, time: datetime, action: Callable[[], object]) -> None:
        self._actions.append((time, action))
        self._actions.sort(key=lambda timed_action: timed_action[0])

    def now(self) -> datetime:
        self._looks += 1
        assert self._looks < MAXIMUM_LOOKS, "the worker runs without ever sleeping"
        return super().now()

    def sleep(self, seconds: float) -> None:
        assert seconds > 0
        assert self.time < LAST_TIME, "the worker does not stop"
        self._looks = 0
        time_left = timedelta(seconds=seconds)
        while self._actions and self._actions[0][0] <= self.time + time_left:
            time, action = self._actions.pop(0)
            pause = max(time - self.time, timedelta(0))
            time_left -= pause
            self.time += pause
            action()
        self.time += time_left
        self.after_sleep()

    @property
    def is_script_finished(self) -> bool:
        return not self._actions


@pytest.fixture
def clock() -> ScriptedClock:
    return ScriptedClock(NOW)


@pytest.fixture
def bluesky(clock: ScriptedClock) -> FakeBluesky:
    return FakeBluesky(clock)


@pytest.fixture
def ledger(tmp_path: Path) -> Iterator[sqlite3.Connection]:
    """Return a connection of its own, as a command has."""
    with closing(open_ledger(tmp_path / LEDGER_FILE, NOW)) as connection:
        bind_owner(connection, FakePds.did)
        yield connection


def make_settings(
    directory: Path,
    *,
    hourly_cap: int = DEFAULT_HOURLY_CAP,
    daily_cap: int = DEFAULT_DAILY_CAP,
    app_password: str | None = "synthetic-app-password",
) -> Settings:
    return Settings(
        handle=FakeBluesky.handle,
        app_password=app_password,
        hourly_cap=hourly_cap,
        daily_cap=daily_cap,
        data_directory=directory,
    )


@pytest.fixture
def worker(tmp_path: Path, bluesky: FakeBluesky, clock: ScriptedClock) -> Worker:
    return Worker(make_settings(tmp_path), bluesky.make_client(), clock)


def run_until(worker: Worker, clock: ScriptedClock, time: datetime) -> None:
    """Run a worker, and stop it at this time, when all actions before it must have run."""
    clock.at(time, worker.request_stop)
    worker.run()
    assert clock.is_script_finished


def make_dids(number: int) -> list[str]:
    return [f"did:web:account-{index}.example" for index in range(number)]


def start(ledger: sqlite3.Connection, *dids: str, now: datetime = NOW) -> int:
    """Start a job that blocks these accounts, and return its ID."""
    accounts = [NamedAccount(did=did) for did in dids]
    job_id = preview_accounts(ledger, accounts, NO_LISTS, now).job_id
    start_job(ledger, job_id, NO_LISTS, now, expected_count=len(dids))
    return job_id


def revert(ledger: sqlite3.Connection, target_job: int, now: datetime) -> int:
    """Start a job that deletes the blocks of another job, and return its ID."""
    summary = preview_revert(ledger, target_job, NO_LISTS, now, listing_began_at=now)
    start_revert(
        ledger,
        summary.job_id,
        NO_LISTS,
        now,
        listing_began_at=now,
        expected_count=summary.records_to_delete,
    )
    return summary.job_id


def read_outcomes(ledger: sqlite3.Connection, job_id: int) -> dict[str | None, str]:
    """Return the exclusion of each skipped account, and the status of each other account."""
    return {item.did: item.exclusion or item.status for item in list_items(ledger, job_id)}


def read_job_status(ledger: sqlite3.Connection, job_id: int) -> str:
    (status,) = ledger.execute("SELECT status FROM jobs WHERE id = ?", (job_id,)).fetchone()
    assert isinstance(status, str)
    return status


def read_worker_error(ledger: sqlite3.Connection) -> tuple[str | None, int | None]:
    error, time = ledger.execute("SELECT worker_error, worker_error_at FROM ledger_meta").fetchone()
    return error, time


def watch_worker_error(
    clock: ScriptedClock, ledger: sqlite3.Connection, *times: datetime
) -> list[str | None]:
    """Return a list that gets the error that the worker shows at each of these times."""
    errors: list[str | None] = []
    for time in times:
        clock.at(time, lambda: errors.append(read_worker_error(ledger)[0]))
    return errors


def find_requests(pds: FakePds, method: str) -> list[ReceivedRequest]:
    return [request for request in pds.requests if request.method == method]


def read_write_subjects(pds: FakePds) -> list[list[str]]:
    """Return the accounts in each request to write a batch, in the order sent."""
    return [
        [write["value"]["subject"] for write in request.body["writes"]]
        for request in find_requests(pds, WRITE)
    ]


def find_listing_times(pds: FakePds) -> list[datetime]:
    """Return when each listing began, with the first page of the follows."""
    return [
        request.time
        for request in find_requests(pds, LIST)
        if request.parameters["collection"] == FOLLOW and "cursor" not in request.parameters
    ]


def act_before(pds: FakePds, method: str, number: int, action: Callable[[], object]) -> None:
    """Run an action just before the server handles one of the requests for a method."""
    request_count = 0

    def count_request(request: ReceivedRequest) -> None:
        nonlocal request_count
        if request.method == method:
            request_count += 1
            if request_count == number:
                action()

    pds.before_request = count_request


def answer_writes(pds: FakePds, answers: list[Fault | httpx.Response]) -> None:
    """Let the next writes end with these answers, and carry out the later ones."""

    def answer_write(request: ReceivedRequest) -> None:
        if request.method == WRITE and answers:
            pds.fail_next(answers.pop(0))

    pds.before_request = answer_write


def build_unsent_batch(ledger: sqlite3.Connection, clock: FakeClock) -> Batch:
    """Leave a batch in flight, as a worker does that is killed before it sends one."""
    caps = Caps(hourly=DEFAULT_HOURLY_CAP, daily=DEFAULT_DAILY_CAP)
    batch = build_next_batch(ledger, caps, SizeLimits(), clock)
    assert isinstance(batch, Batch)
    return batch


# One worker at a time


def test_second_worker_is_refused(
    ledger: sqlite3.Connection,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    worker: Worker,
    tmp_path: Path,
) -> None:
    second_worker = Worker(make_settings(tmp_path), bluesky.make_client(), clock)

    def start_second_worker() -> None:
        lookup_count = len(bluesky.lookup_times)
        with pytest.raises(WorkerRunningError, match=str(tmp_path)):
            second_worker.run()
        assert len(bluesky.lookup_times) == lookup_count

    clock.at(NOW + MINUTE, start_second_worker)
    clock.at(NOW + 2 * MINUTE, lambda: start(ledger, ALICE, now=clock.time))

    run_until(worker, clock, NOW + 3 * MINUTE)

    # The first worker still had the ledger to itself, and gives it up when it ends.
    assert list(bluesky.blocks.values()) == [ALICE]
    run_until(second_worker, clock, NOW + 4 * MINUTE)


def test_killed_worker_leaves_no_lock(
    bluesky: FakeBluesky, clock: ScriptedClock, worker: Worker, tmp_path: Path
) -> None:
    program = """
import sys
from pathlib import Path
from bluesky_blocker.worker import hold_worker_lock
with hold_worker_lock(Path(sys.argv[1])):
    print("locked", flush=True)
    sys.stdin.read()
"""
    with subprocess.Popen(
        [sys.executable, "-c", program, str(tmp_path)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
    ) as other_process:
        assert other_process.stdout is not None
        assert other_process.stdout.readline() == b"locked\n"
        with pytest.raises(WorkerRunningError):
            worker.run()
        other_process.kill()

    run_until(worker, clock, NOW + MINUTE)
    assert bluesky.lookup_times


def test_worker_without_a_password_is_refused(tmp_path: Path, bluesky: FakeBluesky) -> None:
    settings = make_settings(tmp_path, app_password=None)

    with pytest.raises(SettingsError, match="BSKY_APP_PASSWORD"):
        Worker(settings, bluesky.make_client(), ScriptedClock(NOW))


# Start


def test_ledger_of_another_account_is_refused_before_a_sign_in(
    ledger: sqlite3.Connection, bluesky: FakeBluesky, worker: Worker
) -> None:
    start(ledger, ALICE)
    bluesky.handle_did = "did:plc:other"

    with pytest.raises(LedgerError, match="belongs to"):
        worker.run()

    assert bluesky.requests == []


@pytest.mark.parametrize(
    "answers",
    [
        pytest.param([httpx.Response(503)] * 3, id="outage"),
        pytest.param([httpx.Response(400, json=UNKNOWN_HANDLE)] * 3, id="unknown-handle"),
        pytest.param(
            [httpx.Response(200, json={"did": FakePds.did}), httpx.Response(404)], id="pds"
        ),
    ],
)
def test_failed_lookup_at_the_start_is_repeated(
    ledger: sqlite3.Connection,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    worker: Worker,
    answers: list[httpx.Response],
) -> None:
    bluesky.lookup_answers.extend(answers)
    errors = watch_worker_error(clock, ledger, NOW + 5 * SECOND, NOW + 2 * MINUTE)
    clock.at(NOW + 3 * MINUTE, lambda: start(ledger, ALICE, now=clock.time))

    run_until(worker, clock, NOW + 5 * MINUTE)

    assert errors[0] is not None
    assert errors[1] is None
    assert list(bluesky.blocks.values()) == [ALICE]
    # Only the wait explains the time between the two attempts.
    assert bluesky.lookup_times[-1] >= NOW + 10 * SECOND


# Waits


def test_new_short_job_starts_during_a_wait(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ScriptedClock
) -> None:
    # The first batch leaves room for one block in this hour, but the next one has four.
    hourly_cap = 4 * POINTS_PER_CREATE
    worker = Worker(make_settings(tmp_path, hourly_cap=hourly_cap), bluesky.make_client(), clock)
    first_job = start(ledger, ALICE, BOB, CAROL)
    long_job = start(ledger, *make_dids(4))
    job_started_at = NOW + 10 * MINUTE
    clock.at(job_started_at, lambda: start(ledger, DAVE, now=clock.time))

    run_until(worker, clock, NOW + 30 * MINUTE)

    writes = find_requests(bluesky, WRITE)
    assert read_write_subjects(bluesky) == [[ALICE, BOB, CAROL], [DAVE]]
    assert job_started_at <= writes[1].time <= job_started_at + LONGEST_SLICE
    assert read_job_status(ledger, first_job) == "completed"
    assert set(read_outcomes(ledger, long_job).values()) == {"pending"}


def watch_heartbeat(clock: ScriptedClock, directory: Path) -> list[timedelta]:
    """Record how old the heartbeat is at the end of each sleep."""
    ages: list[timedelta] = []

    def read_age() -> None:
        modified_at = (directory / HEARTBEAT_FILE).stat().st_mtime
        ages.append(clock.time - datetime.fromtimestamp(modified_at, UTC))

    clock.after_sleep = read_age
    return ages


def test_heartbeat_continues_during_a_daily_wait(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ScriptedClock
) -> None:
    settings = make_settings(tmp_path, hourly_cap=POINTS_PER_CREATE, daily_cap=POINTS_PER_CREATE)
    worker = Worker(settings, bluesky.make_client(), clock)
    job_id = start(ledger, ALICE, BOB)
    ages = watch_heartbeat(clock, tmp_path)

    run_until(worker, clock, NOW + DAY + MINUTE)

    first_write, second_write = find_requests(bluesky, WRITE)
    assert second_write.time - first_write.time >= DAY
    assert max(ages) <= MINUTE
    assert read_job_status(ledger, job_id) == "completed"


def test_heartbeat_continues_while_slow_requests_are_answered(
    tmp_path: Path,
    ledger: sqlite3.Connection,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    worker: Worker,
) -> None:
    dids = make_dids(20)
    job_id = start(ledger, *dids)
    build_unsent_batch(ledger, clock)
    start(ledger, ALICE)
    for index in range(2_000):
        bluesky.block(f"did:web:other-{index}.example")
    bluesky.before_request = lambda _: clock.sleep(20)
    (tmp_path / HEARTBEAT_FILE).touch()
    ages = watch_heartbeat(clock, tmp_path)

    run_until(worker, clock, NOW + 30 * MINUTE)

    assert len(find_requests(bluesky, READ)) == len(dids)
    assert len(find_requests(bluesky, LIST)) > 20
    assert max(ages[1:]) <= MINUTE
    assert read_job_status(ledger, job_id) == "completed"


def test_idle_worker_sends_and_writes_nothing(
    ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ScriptedClock, worker: Worker
) -> None:
    job_id = start(ledger, ALICE)
    cancel_job(ledger, job_id, NOW)

    def read_state() -> tuple[int, object]:
        # The number grows with every change that another connection commits.
        return len(bluesky.lookup_times), ledger.execute("PRAGMA data_version").fetchone()

    states: list[tuple[int, object]] = []
    clock.at(NOW + MINUTE, lambda: states.append(read_state()))

    run_until(worker, clock, NOW + 8 * HOUR)

    assert [read_state()] == states
    assert bluesky.requests == []


@pytest.mark.parametrize("has_job", [False, True])
def test_waiting_worker_does_not_need_the_write_lock(
    tmp_path: Path,
    ledger: sqlite3.Connection,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    has_job: bool,
) -> None:
    settings = make_settings(tmp_path, hourly_cap=POINTS_PER_CREATE)
    worker = Worker(settings, bluesky.make_client(), clock)
    if has_job:
        start(ledger, ALICE, BOB)
    # A worker that needed the lock would fail when its timeout ends.
    clock.at(NOW + MINUTE, lambda: ledger.execute("BEGIN IMMEDIATE"))
    clock.at(NOW + 50 * MINUTE, lambda: ledger.execute("ROLLBACK"))

    run_until(worker, clock, NOW + 2 * HOUR)

    assert len(bluesky.blocks) == (2 if has_job else 0)


def test_clock_set_back_during_a_wait_does_not_make_it_longer(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ScriptedClock
) -> None:
    settings = make_settings(tmp_path, hourly_cap=POINTS_PER_CREATE)
    worker = Worker(settings, bluesky.make_client(), clock)
    start(ledger, ALICE, BOB)
    earlier_time = NOW - 300 * DAY
    errors: list[str | None] = []

    def set_clock_back() -> None:
        nonlocal errors
        clock.time = earlier_time
        # The wait had half an hour left.
        times = [earlier_time + minutes * MINUTE for minutes in (29, 31)]
        errors = watch_worker_error(clock, ledger, *times)
        clock.at(earlier_time + 32 * MINUTE, worker.request_stop)

    clock.at(NOW + 30 * MINUTE, set_clock_back)

    worker.run()

    # After the wait, the worker looks at the clock again, and finds the problem.
    assert errors[0] is None
    assert errors[1] is not None
    assert "clock" in errors[1]


def test_worker_waits_when_the_clock_is_behind_the_ledger(
    ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ScriptedClock, worker: Worker
) -> None:
    job_id = start(ledger, ALICE)
    clock.time = NOW - DAY
    corrected_time = NOW + HOUR
    errors: list[str | None] = []

    def correct_clock() -> None:
        errors.append(read_worker_error(ledger)[0])
        clock.time = corrected_time

    clock.at(NOW - DAY + 10 * MINUTE, correct_clock)

    run_until(worker, clock, corrected_time + MINUTE)

    assert min(bluesky.lookup_times) >= corrected_time
    assert errors[0] is not None
    assert "clock" in errors[0]
    assert read_worker_error(ledger) == (None, None)
    assert read_job_status(ledger, job_id) == "completed"


@pytest.mark.parametrize(
    "column",
    [
        "ledger_meta.created_at",
        "ledger_meta.listed_at",
        "ledger_meta.worker_error_at",
        "jobs.created_at",
        "jobs.started_at",
        "jobs.finished_at",
        "batches.sent_at",
    ],
)
def test_every_time_in_the_ledger_shows_that_the_clock_is_behind(
    ledger: sqlite3.Connection,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    worker: Worker,
    tmp_path: Path,
    column: str,
) -> None:
    start(ledger, ALICE)
    build_unsent_batch(ledger, clock)
    table, name = column.split(".")
    ledger.execute(f"UPDATE {table} SET {name} = ?", (to_microseconds(NOW + HOUR),))

    # The first worker reports the problem at an earlier time, which must not hide the later one.
    run_until(worker, clock, NOW + 30 * MINUTE)
    next_worker = Worker(make_settings(tmp_path), bluesky.make_client(), clock)
    run_until(next_worker, clock, NOW + HOUR + MINUTE)

    assert min(bluesky.lookup_times) >= NOW + HOUR


# Failures


@pytest.mark.parametrize("method", [LIST, SIGN_IN, WRITE])
def test_outage_retries_without_failing_the_job(
    ledger: sqlite3.Connection,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    worker: Worker,
    method: str,
) -> None:
    job_id = start(ledger, ALICE, BOB)
    outage_ends_at = NOW + 3 * HOUR
    is_outage = False

    def break_connection(request: ReceivedRequest) -> None:
        nonlocal is_outage
        is_outage = (is_outage or request.method == method) and clock.time < outage_ends_at
        if is_outage:
            bluesky.fail_next(Fault.DROP_REQUEST)

    bluesky.before_request = break_connection
    states: list[tuple[str, set[str], str | None]] = []
    clock.at(
        NOW + 2 * HOUR,
        lambda: states.append(
            (
                read_job_status(ledger, job_id),
                set(read_outcomes(ledger, job_id).values()),
                read_worker_error(ledger)[0],
            )
        ),
    )

    # The last delay can begin just before the end of the outage.
    run_until(worker, clock, outage_ends_at + LONGEST_RETRY_DELAY + MINUTE)

    [(job_status, item_statuses, error)] = states
    assert job_status in {"queued", "running"}
    assert item_statuses <= {"pending", "in_flight"}
    assert error is not None
    assert "ConnectError" in error
    failed_requests = [request for request in bluesky.requests if request.time < outage_ends_at]
    # Six delays grow to the longest, and one attempt can take two requests.
    assert len(failed_requests) < 2 * (6 + 3 * HOUR / LONGEST_RETRY_DELAY) + 10
    assert read_job_status(ledger, job_id) == "completed"
    assert sorted(bluesky.blocks.values()) == [ALICE, BOB]
    assert read_worker_error(ledger) == (None, None)


@pytest.mark.parametrize("reason", ["password", "account"])
def test_refused_sign_in_does_not_stop_the_worker(
    ledger: sqlite3.Connection,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    worker: Worker,
    reason: str,
) -> None:
    job_id = start(ledger, ALICE)
    solved_at = NOW + 2 * HOUR
    refusals = {
        "password": httpx.Response(401, json={"error": "AuthenticationRequired"}),
        "account": httpx.Response(
            200, json={"did": ALICE, "accessJwt": "access", "refreshJwt": "refresh"}
        ),
    }

    def refuse_sign_in(request: ReceivedRequest) -> None:
        if request.method == SIGN_IN and clock.time < solved_at:
            bluesky.fail_next(refusals[reason])

    bluesky.before_request = refuse_sign_in
    # A command that changes the ledger must not cause a sign-in before its time.
    for minutes in range(1, 60, 6):
        clock.at(NOW + minutes * MINUTE, lambda: start(ledger, BOB, now=clock.time))
    errors = watch_worker_error(clock, ledger, NOW + HOUR)

    run_until(worker, clock, solved_at + LONGEST_RETRY_DELAY + MINUTE)

    times = [request.time for request in find_requests(bluesky, SIGN_IN)]
    delays = [round((later - earlier).total_seconds()) for earlier, later in pairwise(times)]
    assert delays[:8] == [10, 20, 40, 80, 160, 320, 600, 600]
    assert set(delays[8:]) == {600}
    assert errors[0] is not None
    assert "createSession" in errors[0]
    assert "did:" not in errors[0]
    assert read_job_status(ledger, job_id) == "completed"
    assert read_worker_error(ledger) == (None, None)


def test_sign_in_failures_count_until_a_write_gets_past_the_token_check(
    ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ScriptedClock, worker: Worker
) -> None:
    start(ledger, ALICE)
    refusals = iter([True, True, False, True])

    def refuse(request: ReceivedRequest) -> None:
        if request.method == SIGN_IN and next(refusals, False):
            bluesky.fail_next(httpx.Response(401, json={"error": "AuthenticationRequired"}))
        if request.method == WRITE and len(find_requests(bluesky, WRITE)) == 1:
            bluesky.expire_tokens()
            bluesky.expire_refresh_tokens()

    bluesky.before_request = refuse

    run_until(worker, clock, NOW + 5 * MINUTE)

    times = [request.time for request in find_requests(bluesky, SIGN_IN)]
    delays = [round((later - earlier).total_seconds()) for earlier, later in pairwise(times)]
    # The third sign-in works, but the server refuses its token.
    assert delays == [10, 20, 0, 40]
    assert list(bluesky.blocks.values()) == [ALICE]


@pytest.mark.parametrize("method", [LIST, SIGN_IN, READ])
def test_rate_limited_request_waits_for_its_own_reset(
    ledger: sqlite3.Connection,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    worker: Worker,
    method: str,
) -> None:
    job_id = start(ledger, ALICE)
    if method == READ:
        build_unsent_batch(ledger, clock)
    response = httpx.Response(429, headers={"Retry-After": "7200"})
    act_before(bluesky, method, 1, lambda: bluesky.fail_next(response))

    run_until(worker, clock, NOW + 3 * HOUR)

    first_request, second_request = find_requests(bluesky, method)[:2]
    assert second_request.time - first_request.time >= 2 * HOUR
    assert read_job_status(ledger, job_id) == "completed"


def test_failed_reads_wait_longer_until_one_is_complete(
    ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ScriptedClock, worker: Worker
) -> None:
    start(ledger, ALICE, BOB)
    build_unsent_batch(ledger, clock)
    start(ledger, CAROL)
    read_numbers = count(1)
    list_numbers = count(1)

    def fail_reads(request: ReceivedRequest) -> None:
        # The second read of an attempt fails too, because the first one alone proves nothing.
        is_failed_read = request.method == READ and next(read_numbers) in {1, 3, 5}
        is_failed_page = request.method == LIST and next(list_numbers) == 1
        if is_failed_read or is_failed_page:
            bluesky.fail_next(Fault.DROP_REQUEST)

    bluesky.before_request = fail_reads

    run_until(worker, clock, NOW + 5 * MINUTE)

    times = [request.time for request in find_requests(bluesky, READ)]
    waits = [round((later - earlier).total_seconds()) for earlier, later in pairwise(times)]
    assert [wait for wait in waits if wait] == [10, 20, 40]
    first_page, second_page = find_requests(bluesky, LIST)[:2]
    assert round((second_page.time - first_page.time).total_seconds()) == 10
    assert sorted(bluesky.blocks.values()) == [ALICE, BOB, CAROL]


def test_new_failures_start_with_a_short_wait(
    ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ScriptedClock, worker: Worker
) -> None:
    def start_with_failures(did: str) -> None:
        """Start a job, and let its first listing and its first sign-in fail."""
        start(ledger, did, now=clock.time)
        bluesky.expire_refresh_tokens()
        methods = [LIST, SIGN_IN]

        def fail_first(request: ReceivedRequest) -> None:
            if request.method in methods:
                methods.remove(request.method)
                bluesky.fail_next(Fault.DROP_REQUEST)

        bluesky.before_request = fail_first

    # The second job needs a new listing and a new session, because those of the first are old.
    clock.at(NOW + MINUTE, lambda: start_with_failures(ALICE))
    clock.at(NOW + 7 * HOUR, lambda: start_with_failures(BOB))

    run_until(worker, clock, NOW + 7 * HOUR + MINUTE)

    for method in (LIST, SIGN_IN):
        times = [request.time for request in find_requests(bluesky, method)]
        waits = [later - earlier for earlier, later in pairwise(times)]
        assert [round(wait / SECOND) for wait in waits if SECOND < wait < HOUR] == [10, 10]
    assert list(bluesky.blocks.values()) == [ALICE, BOB]


def test_solved_problem_is_not_shown_during_a_wait_for_the_limit(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ScriptedClock
) -> None:
    settings = make_settings(tmp_path, hourly_cap=POINTS_PER_CREATE)
    worker = Worker(settings, bluesky.make_client(), clock)
    start(ledger, ALICE, BOB, CAROL)

    def wake_worker() -> None:
        """Make it look for a job shortly before its token expires, and refuse a new one."""
        preview_accounts(ledger, [NamedAccount(did=DAVE)], NO_LISTS, clock.time)
        bluesky.fail_next(Fault.DROP_REQUEST, Fault.DROP_REQUEST)

    failed_at = NOW + 2 * HOUR - 3 * MINUTE
    clock.at(failed_at, wake_worker)
    errors = watch_worker_error(clock, ledger, failed_at + 6 * SECOND, failed_at + MINUTE)

    run_until(worker, clock, failed_at + 2 * MINUTE)

    # The last block does not fit in the limit yet.
    assert list(bluesky.blocks.values()) == [ALICE, BOB]

    assert errors[0] is not None
    assert errors[1] is None


def test_solved_problem_is_not_shown_after_the_last_batch(
    ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ScriptedClock, worker: Worker
) -> None:
    job_id = start(ledger, ALICE)
    build_unsent_batch(ledger, clock)
    cancel_job(ledger, job_id, NOW)
    bluesky.fail_next(Fault.DROP_REQUEST)
    errors = watch_worker_error(clock, ledger, NOW + 5 * SECOND, NOW + MINUTE)

    run_until(worker, clock, NOW + 2 * MINUTE)

    assert errors[0] is not None
    assert errors[1] is None
    assert read_job_status(ledger, job_id) == "cancelled"


def test_problem_is_not_shown_after_the_only_job_is_cancelled(
    ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ScriptedClock, worker: Worker
) -> None:
    job_id = start(ledger, ALICE)
    bluesky.app_password = "another-password"
    clock.at(NOW + MINUTE, lambda: cancel_job(ledger, job_id, clock.time))
    # The wait that began before the cancellation ends first.
    errors = watch_worker_error(
        clock, ledger, NOW + MINUTE, NOW + MINUTE + LONGEST_RETRY_DELAY, NOW + HOUR
    )

    run_until(worker, clock, NOW + 2 * HOUR)

    assert errors[0] is not None
    assert errors[1:] == [None, None]


def test_failed_write_is_not_shown_after_its_repeat_is_rate_limited(
    ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ScriptedClock, worker: Worker
) -> None:
    job_id = start(ledger, ALICE)
    limited = httpx.Response(429, headers={"Retry-After": "7200"})
    answer_writes(bluesky, [Fault.DROP_REQUEST, limited])
    errors = watch_worker_error(clock, ledger, NOW + 5 * SECOND, NOW + HOUR)

    run_until(worker, clock, NOW + 3 * HOUR)

    assert errors[0] is not None
    assert errors[1] is None
    assert read_job_status(ledger, job_id) == "completed"


@pytest.mark.parametrize("is_restarted", [True, False])
def test_failed_read_is_not_shown_while_a_batch_waits_to_be_sent_again(
    tmp_path: Path,
    ledger: sqlite3.Connection,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    is_restarted: bool,
) -> None:
    # The first request has used the whole hour, whether or not it arrived.
    settings = make_settings(tmp_path, hourly_cap=POINTS_PER_CREATE)
    worker = Worker(settings, bluesky.make_client(), clock)
    job_id = start(ledger, ALICE)
    if is_restarted:
        build_unsent_batch(ledger, clock)
    methods = {READ} if is_restarted else {WRITE, READ}

    def fail_first(request: ReceivedRequest) -> None:
        if request.method in methods:
            methods.remove(request.method)
            bluesky.fail_next(Fault.DROP_REQUEST)

    bluesky.before_request = fail_first
    errors = watch_worker_error(clock, ledger, NOW + 5 * SECOND, NOW + 30 * MINUTE)

    run_until(worker, clock, NOW + 2 * HOUR)

    assert errors[0] is not None
    assert "getRecord" in errors[0]
    if is_restarted:
        assert errors[1] is None
    else:
        # The write has not worked yet, so it is the problem that is left.
        assert errors[1] is not None
        assert "applyWrites" in errors[1]
    assert read_worker_error(ledger) == (None, None)
    assert read_job_status(ledger, job_id) == "completed"


def test_solved_clock_problem_is_not_shown_while_there_is_no_job(
    ledger: sqlite3.Connection, clock: ScriptedClock, worker: Worker
) -> None:
    errors: list[str | None] = []

    def set_clock_back() -> None:
        nonlocal errors
        clock.time = NOW - 5 * MINUTE
        errors = watch_worker_error(clock, ledger, NOW - 4 * MINUTE)
        # Any change wakes the worker, even if it brings no job.
        preview_accounts(ledger, [NamedAccount(did=ALICE)], NO_LISTS, clock.time)

    clock.at(NOW + MINUTE, set_clock_back)
    clock.at(NOW + 2 * MINUTE, worker.request_stop)

    worker.run()

    assert errors[0] is not None
    assert read_worker_error(ledger) == (None, None)


def test_unusable_ledger_ends_the_worker(
    ledger: sqlite3.Connection, bluesky: FakeBluesky, worker: Worker
) -> None:
    start(ledger, ALICE)
    ledger.execute(
        """
        CREATE TRIGGER fail BEFORE UPDATE ON items
        BEGIN SELECT raise(ABORT, 'synthetic failure'); END
        """
    )

    with pytest.raises(sqlite3.IntegrityError, match="synthetic failure"):
        worker.run()

    assert find_requests(bluesky, WRITE) == []


# Batches


def test_unsettled_batch_of_a_cancelled_job_is_settled_first(
    ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ScriptedClock, worker: Worker
) -> None:
    cancelled_job = start(ledger, ALICE, BOB)
    batch = build_unsent_batch(ledger, clock)
    assert cancel_job(ledger, cancelled_job, NOW) == "cancelling"
    next_job = start(ledger, CAROL)

    run_until(worker, clock, NOW + MINUTE)

    # After a restart, nobody knows whether the batch was sent, so its records are read first.
    methods = [request.method for request in bluesky.requests]
    assert methods.index(READ) < methods.index(WRITE)
    assert read_write_subjects(bluesky) == [[ALICE, BOB], [CAROL]]
    assert {
        write.key: write.subject_did for write in batch.writes if isinstance(write, BlockCreate)
    }.items() <= bluesky.blocks.items()
    assert read_job_status(ledger, cancelled_job) == "cancelled"
    assert read_job_status(ledger, next_job) == "completed"


def test_batch_that_only_needs_a_new_token_is_not_looked_up(
    ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ScriptedClock, worker: Worker
) -> None:
    job_id = start(ledger, ALICE)
    act_before(bluesky, WRITE, 1, bluesky.expire_tokens)

    run_until(worker, clock, NOW + MINUTE)

    assert find_requests(bluesky, READ) == []
    assert read_job_status(ledger, job_id) == "completed"


def test_batch_is_not_sent_again_before_the_reset(
    ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ScriptedClock, worker: Worker
) -> None:
    job_id = start(ledger, ALICE)
    reset_at = NOW + 2 * HOUR
    # The first result is unknown, so the rate limit does not settle the batch.
    limited = httpx.Response(429, headers={"RateLimit-Reset": str(int(reset_at.timestamp()))})
    answer_writes(bluesky, [Fault.DROP_REQUEST, limited])
    # The wait then ends too early, because it does not get longer.
    clock.at(NOW + 90 * MINUTE, lambda: setattr(clock, "time", NOW + HOUR))

    run_until(worker, clock, NOW + 3 * HOUR)

    write_times = [request.time for request in find_requests(bluesky, WRITE)]
    assert len(write_times) == 3
    assert write_times[1] < NOW + MINUTE
    assert reset_at <= write_times[2] <= reset_at + LONGEST_SLICE
    assert read_job_status(ledger, job_id) == "completed"


def test_refused_record_does_not_stop_the_rest_of_the_job(
    ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ScriptedClock, worker: Worker
) -> None:
    dids = [ALICE, BOB, CAROL, DAVE]
    job_id = start(ledger, *dids)
    bluesky.refused_subjects = {CAROL}

    run_until(worker, clock, NOW + 5 * MINUTE)

    assert read_job_status(ledger, job_id) == "completed"
    assert read_outcomes(ledger, job_id) == dict.fromkeys(dids, "applied") | {CAROL: "failed"}


def test_batch_that_changes_while_it_is_read_is_read_again(
    ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ScriptedClock, worker: Worker
) -> None:
    job_id = start(ledger, ALICE, BOB)
    build_unsent_batch(ledger, clock)

    def take_out_alice() -> None:
        ledger.execute(
            """
            UPDATE items SET status = 'pending', rkey = NULL, batch_id = NULL
            WHERE subject_did = ?
            """,
            (ALICE,),
        )

    act_before(bluesky, READ, 2, take_out_alice)

    run_until(worker, clock, NOW + MINUTE)

    assert read_write_subjects(bluesky) == [[BOB], [ALICE]]
    assert read_job_status(ledger, job_id) == "completed"


# Reverts


def test_interrupted_revert_continues_after_a_restart(
    ledger: sqlite3.Connection,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    worker: Worker,
    tmp_path: Path,
) -> None:
    target_job = start(ledger, *make_dids(MAXIMUM_BATCH_SIZE + 1))
    run_until(worker, clock, NOW + MINUTE)
    assert len(bluesky.blocks) == MAXIMUM_BATCH_SIZE + 1
    revert_job = revert(ledger, target_job, clock.time)
    interrupted_worker = Worker(make_settings(tmp_path), bluesky.make_client(), clock)

    def lose_reply_and_stop() -> None:
        bluesky.fail_next(Fault.DROP_RESPONSE)
        interrupted_worker.request_stop()

    act_before(bluesky, WRITE, 1, lose_reply_and_stop)
    interrupted_worker.run()
    assert "in_flight" in read_outcomes(ledger, revert_job).values()

    last_worker = Worker(make_settings(tmp_path), bluesky.make_client(), clock)
    run_until(last_worker, clock, clock.time + 5 * MINUTE)

    assert bluesky.blocks == {}
    sizes = [len(request.body["writes"]) for request in find_requests(bluesky, WRITE)]
    assert sizes == [MAXIMUM_BATCH_SIZE, 1] * 2
    assert read_job_status(ledger, revert_job) == "completed"
    assert set(read_outcomes(ledger, target_job).values()) == {"reverted"}


def test_account_followed_during_a_long_revert_receives_no_record(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ScriptedClock
) -> None:
    dids = [ALICE, BOB, CAROL]
    # The blocks use up the cap, so the deletes must wait for a day.
    cap = len(dids) * POINTS_PER_CREATE
    settings = make_settings(tmp_path, hourly_cap=cap, daily_cap=cap)
    worker = Worker(settings, bluesky.make_client(), clock)
    target_job = start(ledger, *dids)
    clock.at(NOW + MINUTE, lambda: revert(ledger, target_job, clock.time))
    other_jobs = []

    def start_other_job_and_follow() -> None:
        accounts = [NamedAccount(did=did) for did in (ALICE, BOB)]
        job_id = preview_accounts(ledger, accounts, NO_LISTS, clock.time).job_id
        start_job(ledger, job_id, NO_LISTS, clock.time, expected_count=0)
        other_jobs.append(job_id)
        bluesky.follow(ALICE)

    clock.at(NOW + 7 * HOUR, start_other_job_and_follow)

    run_until(worker, clock, NOW + DAY + 5 * MINUTE)

    assert read_outcomes(ledger, other_jobs[0]) == {ALICE: "following", BOB: "applied"}
    assert list(bluesky.blocks.values()) == [BOB]


# Follows and blocks


def test_resumed_job_skips_an_account_followed_while_it_was_cancelled(
    ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ScriptedClock, worker: Worker
) -> None:
    refused_dids = make_dids(5)
    followed_did = refused_dids[2]
    failed_job = start(ledger, *refused_dids, CAROL)
    cancelled_job = start(ledger, ALICE, BOB)
    cancel_job(ledger, cancelled_job, NOW)
    bluesky.refused_subjects = set(refused_dids)
    resumed_at = NOW + 10 * MINUTE

    def follow_and_resume() -> None:
        assert read_job_status(ledger, failed_job) == "failed"
        assert read_outcomes(ledger, failed_job)[followed_did] == "failed"
        bluesky.refused_subjects = set()
        for did in (followed_did, ALICE):
            bluesky.follow(did)
        # The command lists, and does not depend on the worker to do so.
        repository = Repository(bluesky.make_client(), bluesky.origin, bluesky.did)
        lists = reconcile_ledger(ledger, repository, give_up)
        for job_id in (failed_job, cancelled_job):
            resume_job(ledger, job_id, lists)

    clock.at(resumed_at, follow_and_resume)

    run_until(worker, clock, NOW + 20 * MINUTE)

    # The worker's own listing was only minutes old, so it did not list again.
    assert len(find_listing_times(bluesky)) == 2
    assert read_outcomes(ledger, cancelled_job) == {ALICE: "following", BOB: "applied"}
    assert read_outcomes(ledger, failed_job) == {
        **dict.fromkeys([*refused_dids, CAROL], "applied"),
        followed_did: "following",
    }
    later_subjects = {
        write["value"]["subject"]
        for request in find_requests(bluesky, WRITE)
        if request.time >= resumed_at
        for write in request.body["writes"]
    }
    assert BOB in later_subjects
    assert later_subjects.isdisjoint({ALICE, followed_did})


def test_failed_pages_wait_longer_until_one_is_read(
    ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ScriptedClock, worker: Worker
) -> None:
    for index in range(150):
        bluesky.block(f"did:web:other-{index}.example")
    job_id = start(ledger, ALICE)
    # A listing has one page of follows and three of blocks.
    results = [
        *["read"] * 2,
        # The third page ends this listing, and the next one fails at its start.
        *["failed"] * MAXIMUM_PAGE_FAILURES,
        "failed",
        *["read"] * 2,
        "failed",
    ]
    page_results = iter(results)

    def fail_page(request: ReceivedRequest) -> None:
        if request.method == LIST and next(page_results, "read") == "failed":
            bluesky.fail_next(Fault.DROP_REQUEST)

    bluesky.before_request = fail_page

    run_until(worker, clock, NOW + HOUR)

    pages = find_requests(bluesky, LIST)
    waits = [
        round((later.time - earlier.time).total_seconds()) for earlier, later in pairwise(pages)
    ]
    assert [wait for wait in waits if wait] == [10, 20, 40, 80, 160, 320, 10]
    # Every failure but the one that ends a listing leads to the same page again.
    assert len(pages) == 2 + MAXIMUM_PAGE_FAILURES + 4 + 2
    assert read_job_status(ledger, job_id) == "completed"


def test_job_without_accounts_to_block_needs_no_listing(
    ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ScriptedClock, worker: Worker
) -> None:
    lists = AccountLists(followed_dids={ALICE}, block_records={})
    job_id = preview_accounts(ledger, [NamedAccount(did=ALICE)], lists, NOW).job_id
    start_job(ledger, job_id, lists, NOW, expected_count=0)

    run_until(worker, clock, NOW + MINUTE)

    assert read_job_status(ledger, job_id) == "completed"
    assert find_listing_times(bluesky) == []


def test_lists_are_read_again_before_a_batch_after_six_hours(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ScriptedClock
) -> None:
    settings = make_settings(tmp_path, hourly_cap=POINTS_PER_CREATE)
    worker = Worker(settings, bluesky.make_client(), clock)
    dids = make_dids(8)
    job_id = start(ledger, *dids)
    clock.at(NOW + HOUR, lambda: bluesky.follow(dids[-1]))

    run_until(worker, clock, NOW + 9 * HOUR)

    first_listing, second_listing = find_listing_times(bluesky)
    assert 6 * HOUR < second_listing - first_listing <= 7 * HOUR
    assert read_outcomes(ledger, job_id) == dict.fromkeys(dids, "applied") | {dids[-1]: "following"}


# Stop


@pytest.mark.parametrize(
    ("method", "number"),
    [
        pytest.param(LIST, 2, id="during-a-listing"),
        pytest.param(READ, 2, id="during-record-reads"),
        pytest.param(SIGN_IN, 1, id="during-a-sign-in"),
        pytest.param(WRITE, 1, id="during-a-write"),
    ],
)
def test_worker_stops_after_the_current_request(
    ledger: sqlite3.Connection,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    worker: Worker,
    method: str,
    number: int,
) -> None:
    start(ledger, ALICE, BOB, CAROL)
    if method == READ:
        build_unsent_batch(ledger, clock)
    for index in range(200):
        bluesky.block(f"did:web:other-{index}.example")
    # Another job, which must not start any more.
    start(ledger, *make_dids(4))
    act_before(bluesky, method, number, worker.request_stop)

    worker.run()

    assert len(find_requests(bluesky, method)) == number
    assert bluesky.requests[-1].method == method
    # A batch is sent as soon as it is built, and its result is recorded before the end.
    batches = ledger.execute("SELECT outcome FROM batches").fetchall()
    assert batches == {WRITE: [("applied",)], READ: [(None,)]}.get(method, [])


@pytest.mark.parametrize("has_job", [False, True])
def test_worker_stops_promptly_during_a_wait(
    tmp_path: Path,
    ledger: sqlite3.Connection,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    has_job: bool,
) -> None:
    settings = make_settings(tmp_path, hourly_cap=POINTS_PER_CREATE)
    worker = Worker(settings, bluesky.make_client(), clock)
    if has_job:
        start(ledger, ALICE, BOB)

    run_until(worker, clock, NOW + 10 * MINUTE)

    assert clock.time <= NOW + 10 * MINUTE + LONGEST_SLICE


def test_termination_signal_stops_the_worker(
    ledger: sqlite3.Connection,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    job_id = start(ledger, ALICE)
    monkeypatch.setattr(worker_module, "SystemClock", lambda: clock)
    monkeypatch.setattr(worker_module, "XrpcClient", lambda _: bluesky.make_client())
    previous_handler = signal.getsignal(signal.SIGTERM)
    clock.at(NOW + 10 * MINUTE, lambda: signal.raise_signal(signal.SIGTERM))

    run_worker(make_settings(tmp_path))

    assert read_job_status(ledger, job_id) == "completed"
    assert clock.time <= NOW + 10 * MINUTE + LONGEST_SLICE
    assert signal.getsignal(signal.SIGTERM) == previous_handler


# Messages


def test_messages_name_jobs_but_no_accounts_or_tokens(
    ledger: sqlite3.Connection,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    worker: Worker,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO, logger="bluesky_blocker")
    job_id = start(ledger, ALICE, BOB)
    # The address of the second lookup has the DID of the account.
    bluesky.lookup_answers.extend(
        [httpx.Response(200, json={"did": bluesky.did}), httpx.Response(503)]
    )
    errors = watch_worker_error(clock, ledger, NOW + 5 * SECOND)
    act_before(bluesky, WRITE, 1, lambda: bluesky.fail_next(httpx.Response(502)))

    run_until(worker, clock, NOW + 5 * MINUTE)

    assert errors[0] is not None
    assert "plc.directory" in errors[0]
    text = "\n".join([caplog.text, errors[0]])
    tokens = {request.token for request in find_requests(bluesky, WRITE) if request.token}
    assert tokens
    for secret in ("did:", bluesky.app_password, *tokens):
        assert secret not in text
    for words in (
        "HTTP 502",
        f"Job {job_id}: batch of 2 uncertain",
        f"Job {job_id}: batch of 2 applied",
    ):
        assert caplog.text.count(words) == 1
    assert f"Job {job_id}: completed" in caplog.text


# Snapshots

SNAPSHOT_WARNING = "Could not save a snapshot of the ledger"


def record_snapshots(monkeypatch: pytest.MonkeyPatch, clock: ScriptedClock) -> list[datetime]:
    """Return a list that gets the time of each attempt to save a snapshot."""
    attempts: list[datetime] = []
    real_save_snapshot = backup_module.save_snapshot

    def save_and_record(connection: sqlite3.Connection, directory: Path) -> None:
        attempts.append(clock.time)
        real_save_snapshot(connection, directory)

    monkeypatch.setattr(backup_module, "save_snapshot", save_and_record)
    return attempts


def read_snapshot_status(directory: Path, job_id: int) -> str:
    """Read a job in the snapshot, opened read-only so that it stays one file."""
    path = directory / SNAPSHOT_DIRECTORY / SNAPSHOT_FILE
    with closing(sqlite3.connect(f"file:{path}?mode=ro", uri=True)) as copy:
        (status,) = copy.execute("SELECT status FROM jobs WHERE id = ?", (job_id,)).fetchone()
    assert isinstance(status, str)
    return status


def test_snapshot_is_saved_every_hour_while_a_job_runs(
    tmp_path: Path,
    ledger: sqlite3.Connection,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = make_settings(tmp_path, hourly_cap=POINTS_PER_CREATE)
    worker = Worker(settings, bluesky.make_client(), clock)
    attempts = record_snapshots(monkeypatch, clock)
    job_id = start(ledger, *make_dids(5))

    run_until(worker, clock, NOW + 6 * HOUR)

    assert read_job_status(ledger, job_id) == "completed"
    # The last attempt is the one after the job ended, and the others are an hour apart.
    *hourly_attempts, _ = attempts
    assert len(hourly_attempts) >= 3
    for earlier, later in pairwise(hourly_attempts):
        assert HOUR <= later - earlier <= 2 * HOUR


def test_snapshot_is_saved_after_a_job_ends(
    tmp_path: Path,
    ledger: sqlite3.Connection,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    worker: Worker,
) -> None:
    job_id = start(ledger, ALICE, BOB)

    run_until(worker, clock, NOW + MINUTE)

    assert read_job_status(ledger, job_id) == "completed"
    assert read_snapshot_status(tmp_path, job_id) == "completed"


def test_restart_saves_a_job_that_ended_before_it(
    tmp_path: Path,
    ledger: sqlite3.Connection,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    worker: Worker,
) -> None:
    job_id = start(ledger, ALICE)
    run_until(worker, clock, NOW + MINUTE)
    shutil.rmtree(tmp_path / SNAPSHOT_DIRECTORY)
    restarted = Worker(make_settings(tmp_path), bluesky.make_client(), clock)

    run_until(restarted, clock, NOW + 2 * MINUTE)

    assert read_snapshot_status(tmp_path, job_id) == "completed"


def test_idle_worker_saves_no_snapshots(
    tmp_path: Path, bluesky: FakeBluesky, clock: ScriptedClock, worker: Worker
) -> None:
    run_until(worker, clock, NOW + HOUR)

    assert not (tmp_path / SNAPSHOT_DIRECTORY).exists()


def test_failed_snapshot_does_not_stop_the_jobs(
    tmp_path: Path,
    ledger: sqlite3.Connection,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING, logger="bluesky_blocker")
    settings = make_settings(tmp_path, hourly_cap=POINTS_PER_CREATE)
    worker = Worker(settings, bluesky.make_client(), clock)
    attempts: list[datetime] = []

    def fail_to_save(connection: sqlite3.Connection, directory: Path) -> None:
        attempts.append(clock.time)
        raise OSError("disk is full")

    monkeypatch.setattr(backup_module, "save_snapshot", fail_to_save)
    job_id = start(ledger, *make_dids(5))

    run_until(worker, clock, NOW + 6 * HOUR)

    assert read_job_status(ledger, job_id) == "completed"
    warnings = [record for record in caplog.records if SNAPSHOT_WARNING in record.getMessage()]
    # The last attempt is the one after the job ended, and the others are an hour apart.
    *hourly_attempts, _ = attempts
    assert len(hourly_attempts) >= 3
    assert len(warnings) == len(attempts)
    for earlier, later in pairwise(hourly_attempts):
        assert later - earlier >= HOUR
    assert "did:" not in caplog.text
