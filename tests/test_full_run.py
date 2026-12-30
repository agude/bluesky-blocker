"""A run of the size that the program is for, with the real worker and commands.

It simulates about three days, and checks what the user cares about: no limit is ever exceeded,
the job ends when expected, and a revert leaves nothing behind.
"""

from collections import deque
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from fake_clock import FakeClock
from fake_oauth import sign_in_earlier
from fake_pds import FakeBluesky

from bluesky_blocker.cli import run
from bluesky_blocker.config import (
    DATA_DIRECTORY_VARIABLE,
    DEFAULT_DAILY_CAP,
    DEFAULT_HOURLY_CAP,
    MAXIMUM_JOB_SIZE_VARIABLE,
    POINTS_PER_CREATE,
    POINTS_PER_DELETE,
    read_settings,
)
from bluesky_blocker.ledger import bind_owner, open_ledger
from bluesky_blocker.limits import MAXIMUM_BATCH_SIZE
from bluesky_blocker.worker import LEDGER_FILE, Worker

START = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
HOUR = timedelta(hours=1)
DAY = timedelta(hours=24)
ACCOUNT_COUNT = 27_600
WRITE = "com.atproto.repo.applyWrites"
# The worker waits in slices of a few seconds. Longer slices make the test fast, and still show
# to within a few minutes when the jobs end.
SHORTEST_SLEEP = timedelta(minutes=1)


class _ClockOfOneRun(FakeClock):
    """The clock of one worker run, which ends when the run has done its work."""

    def __init__(self, clock: FakeClock, bluesky: FakeBluesky, final_block_count: int) -> None:
        super().__init__(clock.time)
        self._clock = clock
        self._bluesky = bluesky
        self._final_block_count = final_block_count
        self.worker: Worker | None = None

    def now(self) -> datetime:
        return self._clock.now()

    def sleep(self, seconds: float) -> None:
        self._clock.sleep(max(seconds, SHORTEST_SLEEP.total_seconds()))
        if len(self._bluesky.blocks) == self._final_block_count:
            assert self.worker is not None
            self.worker.request_stop()


def _sum_points(bluesky: FakeBluesky) -> list[tuple[datetime, int]]:
    """Return the time and the cost of each write request."""
    return [
        (
            request.time,
            sum(
                POINTS_PER_CREATE if "value" in write else POINTS_PER_DELETE
                for write in request.body["writes"]
            ),
        )
        for request in bluesky.requests
        if request.method == WRITE
    ]


def _find_highest_use(points: list[tuple[datetime, int]], window: timedelta) -> int:
    """Return the most points used in any rolling window of this length."""
    recent: deque[tuple[datetime, int]] = deque()
    used = highest = 0
    for time, cost in points:
        recent.append((time, cost))
        used += cost
        while recent[0][0] <= time - window:
            used -= recent.popleft()[1]
        highest = max(highest, used)
    return highest


def test_full_run_stays_within_the_limits_and_can_be_undone(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    clock = FakeClock(START)
    bluesky = FakeBluesky(clock)
    client = bluesky.make_client()
    environment = {
        DATA_DIRECTORY_VARIABLE: str(tmp_path),
        MAXIMUM_JOB_SIZE_VARIABLE: str(ACCOUNT_COUNT),
    }
    accounts_path = tmp_path / "accounts.txt"
    accounts_path.write_text(
        "".join(f"did:web:account-{number}.example\n" for number in range(ACCOUNT_COUNT)),
        encoding="utf-8",
    )
    bluesky.block("did:plc:manual")
    with closing(open_ledger(tmp_path / LEDGER_FILE, START)) as connection:
        bind_owner(connection, bluesky.did)
    sign_in_earlier(bluesky, clock, tmp_path)

    def command(*arguments: str) -> None:
        assert run(arguments, environment, client, clock) == 0, capsys.readouterr().err

    def run_worker(*, final_block_count: int) -> timedelta:
        """Run the worker until the account has this many blocks, and return how long it took."""
        began_at = clock.time
        worker_clock = _ClockOfOneRun(clock, bluesky, final_block_count)
        worker_clock.worker = Worker(read_settings(environment), client, worker_clock)
        worker_clock.worker.run()
        return clock.time - began_at

    command("preview", "--dids", str(accounts_path))
    command("start", "1", "--expect", str(ACCOUNT_COUNT))
    duration = run_worker(final_block_count=ACCOUNT_COUNT + 1)
    assert 50 * HOUR <= duration <= 56 * HOUR
    assert len(set(bluesky.blocks.values())) == ACCOUNT_COUNT + 1

    command("revert", "1")
    command("start", "2", "--expect", str(ACCOUNT_COUNT))
    run_worker(final_block_count=1)
    assert list(bluesky.blocks.values()) == ["did:plc:manual"]

    points = _sum_points(bluesky)
    assert sum(cost for _, cost in points) == ACCOUNT_COUNT * (
        POINTS_PER_CREATE + POINTS_PER_DELETE
    )
    # Less than a batch of room is left in the fullest hour and day, so no time is wasted.
    largest_batch = MAXIMUM_BATCH_SIZE * POINTS_PER_CREATE
    for window, cap in ((HOUR, DEFAULT_HOURLY_CAP), (DAY, DEFAULT_DAILY_CAP)):
        assert cap - largest_batch < _find_highest_use(points, window) <= cap
