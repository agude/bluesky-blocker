"""Run the jobs in the ledger, one request at a time, until the process is told to stop.

The worker runs for days without attention, so what it does about a problem depends on who can
solve it:

- An outage or a wrong clock can end by itself. The worker shows the problem in
  `ledger_meta.worker_error`, waits, and tries again without a limit.
- Without a sign-in, or after it has ended, only the user can help. The worker shows this and
  waits for a new sign-in. The jobs keep their place.
- With another worker, it refuses to start.
- Any other error is a mistake in the program or a ledger that cannot be used. It ends the
  process with a traceback. The next start finds an unsettled batch in the ledger.

Log lines and `worker_error` never contain a DID or a token.
"""

import fcntl
import logging
import os
import signal
import sqlite3
from collections.abc import Callable, Iterator, Sequence
from collections.abc import Set as AbstractSet
from contextlib import closing, contextmanager, nullcontext
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TypeVar

from bluesky_blocker.access import SignInNeededError, WriteAccess
from bluesky_blocker.account_lists import check_accounts, check_started_jobs, reconcile_started_jobs
from bluesky_blocker.backup import SnapshotSchedule
from bluesky_blocker.batches import (
    Batch,
    JobCompleted,
    NothingToDo,
    SizeLimits,
    Wait,
    build_next_batch,
    complete_finished_job,
)
from bluesky_blocker.candidates import CandidatesError, SourceKind
from bluesky_blocker.clock import Clock, SystemClock, from_microseconds, to_microseconds
from bluesky_blocker.collection import (
    CollectedPage,
    CollectionError,
    Page,
    collect_accounts,
)
from bluesky_blocker.config import Settings, WebSettings
from bluesky_blocker.connections import ConnectionService
from bluesky_blocker.did import DID_PATTERN
from bluesky_blocker.health import HEARTBEAT_FILE
from bluesky_blocker.identity import IdentityError, find_pds, resolve_handles
from bluesky_blocker.job_posts import read_missing_posts
from bluesky_blocker.jobs import AccountLists, JobError
from bluesky_blocker.ledger import BatchOutcome, open_ledger, read_owner
from bluesky_blocker.limits import Caps
from bluesky_blocker.oauth import SignInError
from bluesky_blocker.operations import (
    CollectPostsRequest,
    CollectRequest,
    CurrentLists,
    NewAccounts,
    RerunRequest,
    find_accounts_to_check,
    only_saves_preview,
    resolve_accounts,
)
from bluesky_blocker.repository import Record, Repository
from bluesky_blocker.retry import choose_retry_delay
from bluesky_blocker.session_file import SessionFile
from bluesky_blocker.settlement import (
    LateRequestPossible,
    ResendNeeded,
    Settled,
    Settlement,
    StaleBatchError,
    build_resend,
    find_existing_records,
    load_unsettled_batch,
    send_batch,
    settle_batch,
    settle_from_records,
)
from bluesky_blocker.shown_sign_in import show_sign_in
from bluesky_blocker.tasks import (
    PendingTask,
    TaskProgress,
    TaskStep,
    carry_out_task,
    fail_task,
    has_pending_tasks,
    read_pending_tasks,
    save_progress,
)
from bluesky_blocker.ties import TieReader
from bluesky_blocker.xrpc import AccessToken, RateLimitedError, XrpcClient, XrpcError

_LOGGER = logging.getLogger(__name__)

_T = TypeVar("_T")

# The files in the data directory.
LEDGER_FILE = "state.db"
LOCK_FILE = "worker.lock"

# Somebody waits in front of the website for the worker to notice a task.
_LONGEST_SLEEP = timedelta(seconds=1)
_LONGEST_LISTING_AGE = timedelta(hours=6)
# How long a failure to read what the posts of the jobs say keeps the worker from another try.
_POSTS_PAUSE = timedelta(hours=1)
# The same for a failure to read whom the user may know.
_TIES_PAUSE = timedelta(minutes=10)
# How often a task shows its progress.
_PROGRESS_INTERVAL = timedelta(seconds=2)
# A wait until this time ends only when a command changes the ledger, or when the worker stops.
_NEVER = datetime.max.replace(tzinfo=UTC)

# The server checks the token before anything that leads to one of these.
_TOKEN_ACCEPTED = frozenset(
    {BatchOutcome.APPLIED, BatchOutcome.RATE_LIMITED, BatchOutcome.REJECTED}
)


class WorkerRunningError(Exception):
    """Another worker already uses this data directory."""


class _StopRequested(Exception):
    """The worker must end. No request is under way."""


class _TaskWaits(Exception):
    """A task is there, so what no job needs has to wait. No request is under way."""


def run_worker(settings: Settings, web_settings: WebSettings | None) -> None:
    """Run jobs until the process receives SIGTERM.

    With `web_settings`, the website can connect the account.

    Raises WorkerRunningError if another worker runs, or LedgerError if the ledger cannot be
    used.
    """
    clock = SystemClock()
    connections = None
    if web_settings is not None and web_settings.can_connect:
        directory = settings.data_directory
        connections = ConnectionService(
            directory / LEDGER_FILE,
            SessionFile(directory),
            web_settings,
            XrpcClient(clock),
            clock,
        )
    worker = Worker(settings, XrpcClient(clock), clock, connections)
    previous_handler = signal.signal(signal.SIGTERM, lambda *_: worker.request_stop())
    try:
        worker.run()
    finally:
        signal.signal(signal.SIGTERM, previous_handler)


@contextmanager
def hold_worker_lock(directory: Path) -> Iterator[None]:
    """Keep every other worker out of a data directory.

    The operating system releases the lock when the process ends, even if it is killed. The
    file stays, because deleting it would let two workers lock two different files.

    Raises WorkerRunningError if another worker has the lock.
    """
    with (directory / LOCK_FILE).open("a") as lock_file:
        try:
            fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise WorkerRunningError(f"another worker is already using {directory}") from error
        yield


class Worker:
    """The one process that renews the sign-in and writes blocks for a ledger."""

    def __init__(
        self,
        settings: Settings,
        client: XrpcClient,
        clock: Clock,
        connections: ConnectionService | None = None,
    ) -> None:
        self._connections = connections
        self._settings = settings
        self._client = client
        self._clock = clock
        self._lifecycle = _Lifecycle(settings.data_directory / HEARTBEAT_FILE, clock)

    def request_stop(self) -> None:
        """Make `run` return after the current request. A signal handler can call this."""
        self._lifecycle.request_stop()

    def run(self) -> None:
        """Run jobs, and wait for more, until `request_stop` is called.

        Raises the same errors as `run_worker`.
        """
        directory = self._settings.data_directory
        with (
            hold_worker_lock(directory),
            closing(open_ledger(directory / LEDGER_FILE, self._clock.now())) as connection,
            nullcontext() if self._connections is None else self._connections.running(),
        ):
            _LOGGER.info("The worker has started")
            try:
                loop = self._prepare(connection)
                while True:
                    loop.run_round()
            except _StopRequested:
                _LOGGER.info("The worker has stopped")

    def _prepare(self, connection: sqlite3.Connection) -> "_JobLoop":
        """Find the ledger's account, however long that takes."""
        waits = _Waits(connection, self._clock, self._lifecycle)
        waits.wait_for_clock()
        did = self._wait_for_owner(connection, waits)
        pds = self._find_pds(did, waits)
        session_file = SessionFile(self._settings.data_directory)
        return _JobLoop(
            connection=connection,
            repository=_WatchedRepository(self._client, pds, did, self._lifecycle),
            access=WriteAccess(session_file, self._client, self._clock, did),
            session_file=session_file,
            caps=Caps(hourly=self._settings.hourly_cap, daily=self._settings.daily_cap),
            clock=self._clock,
            lifecycle=self._lifecycle,
            waits=waits,
            client=self._client,
            maximum_job_size=self._settings.maximum_job_size,
            maximum_search_size=self._settings.maximum_search_size,
            snapshots=SnapshotSchedule(connection, self._settings.data_directory, self._clock),
            ties=TieReader(
                connection, self._client, Repository(self._client, pds, did), self._clock
            ),
        )

    def _wait_for_owner(self, connection: sqlite3.Connection, waits: "_Waits") -> str:
        """Return the DID of the ledger's account, which the first sign-in sets."""
        while (did := read_owner(connection)) is None:
            problem = "The ledger has no account. Run `bluesky-blocker sign-in HANDLE`"
            _LOGGER.warning("%s", problem)
            waits.wait(_NEVER, problem=problem, is_over=lambda: read_owner(connection) is not None)
        return did

    def _find_pds(self, did: str, waits: "_Waits") -> str:
        failure_count = 0
        while True:
            self._lifecycle.check_in()
            try:
                return find_pds(self._client, did)
            except (XrpcError, IdentityError) as error:
                failure_count += 1
                waits.wait_to_retry(error, failure_count)


class _Lifecycle:
    """Shows that the worker is alive, and ends it when it is told to stop.

    `check_in` runs before each request and during each wait. A worker that hangs therefore
    stops updating the heartbeat.
    """

    def __init__(self, heartbeat: Path, clock: Clock) -> None:
        self._heartbeat = heartbeat
        self._clock = clock
        self._is_stopping = False

    def request_stop(self) -> None:
        self._is_stopping = True

    def check_in(self) -> None:
        """Set the time of the heartbeat file to now. Raise _StopRequested if it is time to end."""
        self._heartbeat.touch()
        nanoseconds = to_microseconds(self._clock.now()) * 1000
        os.utime(self._heartbeat, ns=(nanoseconds, nanoseconds))
        if self._is_stopping:
            raise _StopRequested


class _Waits:
    """Every wait of the worker, with the problem that causes it.

    `ledger_meta.worker_error` always describes the latest wait. A wait for any other reason,
    such as a rate limit or a new job, removes the problem of the wait before it.
    """

    def __init__(self, connection: sqlite3.Connection, clock: Clock, lifecycle: _Lifecycle) -> None:
        self._connection = connection
        self._clock = clock
        self._lifecycle = lifecycle

    def wait(
        self,
        until: datetime,
        *,
        problem: str | None = None,
        is_over: Callable[[], bool] = lambda: False,
        meanwhile: Callable[[], bool] = lambda: False,
    ) -> None:
        """Sleep until a time, or until `is_over` returns True.

        `meanwhile` can use the time for one request. It returns False if it has nothing to do.
        """
        self._show_problem(problem)
        time_left = until - self._clock.now()
        while time_left > timedelta(0) and not is_over():
            self._lifecycle.check_in()
            began_at = self._clock.now()
            sleep = timedelta(0)
            if not meanwhile():
                sleep = min(time_left, _LONGEST_SLEEP)
                self._clock.sleep(sleep.total_seconds())
            # If the clock is set back during the wait, count only the time spent here. Otherwise,
            # the wait would grow by the same amount, which can be years.
            time_spent = max(sleep, self._clock.now() - began_at)
            time_left = min(time_left - time_spent, until - self._clock.now())
        self._lifecycle.check_in()

    def wait_to_retry(self, error: Exception, failure_count: int) -> None:
        """Wait after a failure, before the next attempt.

        New jobs do not end the wait, because they would fail in the same way, and each attempt
        can use one of the few sign-ins that Bluesky allows.
        """
        retry_at = self._clock.now() + choose_retry_delay(failure_count)
        if isinstance(error, RateLimitedError) and error.limit is not None:
            retry_at = max(retry_at, error.limit.reset_at)
        problem = DID_PATTERN.sub("[DID]", f"{error}. Trying again at {_format_time(retry_at)}")
        _LOGGER.warning("%s", problem)
        self.wait(retry_at, problem=problem)

    def wait_for_clock(self) -> None:
        """Wait while the system clock is earlier than a time in the ledger.

        The computer may have no clock that runs while it is off. If the clock was once far
        ahead, this wait is as long.
        """
        while (now := self._clock.now()) < (newest_time := self._read_newest_time()):
            problem = (
                f"The system clock shows {_format_time(now)}, which is before the newest time "
                f"in the ledger. Waiting until {_format_time(newest_time)}"
            )
            _LOGGER.warning("%s", problem)
            self.wait(newest_time, problem=problem)

    def _show_problem(self, problem: str | None) -> None:
        if problem is None:
            self._connection.execute(
                """
                UPDATE ledger_meta SET worker_error = NULL, worker_error_at = NULL
                WHERE worker_error IS NOT NULL
                """
            )
            return
        # The time never goes back, because a later one shows that the clock is behind.
        self._connection.execute(
            """
            UPDATE ledger_meta
            SET worker_error = ?, worker_error_at = max(ifnull(worker_error_at, 0), ?)
            """,
            (problem, to_microseconds(self._clock.now())),
        )

    def _read_newest_time(self) -> datetime:
        (newest_time,) = self._connection.execute(
            """
            SELECT max(time) FROM (
                SELECT max(sent_at) AS time FROM batches
                UNION ALL SELECT created_at FROM ledger_meta
                UNION ALL SELECT listed_at FROM ledger_meta
                UNION ALL SELECT worker_error_at FROM ledger_meta
                UNION ALL SELECT created_at FROM jobs
                UNION ALL SELECT started_at FROM jobs
                UNION ALL SELECT finished_at FROM jobs
            )
            """
        ).fetchone()
        return from_microseconds(newest_time)


class _WatchedRepository(Repository):
    """A repository that checks in before it reads each record.

    Reading all records of a large batch takes at least 40 seconds.
    """

    def __init__(self, client: XrpcClient, pds: str, did: str, lifecycle: _Lifecycle) -> None:
        super().__init__(client, pds, did)
        self._lifecycle = lifecycle

    def get_record(self, collection: str, key: str) -> Record | None:
        self._lifecycle.check_in()
        return super().get_record(collection, key)


@dataclass(kw_only=True)
class _JobLoop:
    """Runs the jobs in rounds. Each round does the first thing that is due, or waits for it.

    After any result, a new round decides again from the ledger. The only state in memory is
    what the ledger does not need after a restart.
    """

    connection: sqlite3.Connection
    repository: Repository
    access: WriteAccess
    session_file: SessionFile
    caps: Caps
    clock: Clock
    lifecycle: _Lifecycle
    waits: _Waits
    client: XrpcClient
    maximum_job_size: int
    maximum_search_size: int
    snapshots: SnapshotSchedule
    ties: TieReader

    size_limits: SizeLimits = field(default_factory=SizeLimits, init=False)
    renewal_failures: int = field(default=0, init=False)
    read_failures: int = field(default=0, init=False)
    # An unsettled batch that can be sent again without a look at its records.
    batch_to_resend: Batch | None = field(default=None, init=False)
    # When to try again to read the posts of the jobs, after a failure.
    next_posts_time: datetime | None = field(default=None, init=False)
    # The same for whom the user may know.
    next_ties_time: datetime | None = field(default=None, init=False)
    # Why the last write has to be sent again, unless it is only because of the rate limit.
    write_problem: str | None = field(default=None, init=False)

    def run_round(self) -> None:
        """Carry out the tasks. Then settle the last batch, list the accounts, or send a batch.

        A round with tasks still does one of the others. Otherwise, a caller that adds one task
        after another would stop every job.
        """
        self.lifecycle.check_in()
        self.waits.wait_for_clock()
        # Read this first, so that a wait also notices a change from earlier in the round.
        ledger_version = self._read_ledger_version()
        # `sign-in` and `sign-out` do so too, but not if Bluesky has ended the sign-in, or if the
        # ledger was upgraded or restored.
        show_sign_in(self.connection, self.session_file)
        self.snapshots.save_if_due()
        if has_pending_tasks(self.connection):
            self._carry_out_tasks()

        batch = load_unsettled_batch(self.connection)
        if batch is not None:
            if batch == self.batch_to_resend and not self._is_listing_due():
                self._resend(batch)
            else:
                self._recover(batch)
            return

        finished_job_id = complete_finished_job(self.connection, self.clock)
        if finished_job_id is not None:
            _LOGGER.info("Job %d: completed", finished_job_id)
        elif not self._has_active_job():
            self._wait_for_job(ledger_version)
        elif not self._is_signed_in(ledger_version):
            return
        elif self._is_listing_due():
            self._list_accounts()
        else:
            self._send_next_batch(ledger_version)

    def _read_ledger_version(self) -> int:
        """Return a number that changes when another process changes the ledger."""
        (version,) = self.connection.execute("PRAGMA data_version").fetchone()
        assert isinstance(version, int)
        return version

    def _has_active_job(self) -> bool:
        row = self.connection.execute(
            "SELECT 1 FROM jobs WHERE status IN ('queued', 'running') LIMIT 1"
        ).fetchone()
        return row is not None

    def _wait_for_job(self, ledger_version: int) -> None:
        """Wait for a job, and renew the sign-in now and then, because it would end otherwise."""
        renewal_time = self.access.find_renewal_time()
        if renewal_time is not None and renewal_time <= self.clock.now():
            if self._get_access_token() is not None:
                _LOGGER.info("Renewed the sign-in")
            return
        _LOGGER.info("Waiting for a job")
        self._wait_for_change(renewal_time or _NEVER, ledger_version)

    def _wait_for_change(self, until: datetime, ledger_version: int) -> None:
        """Wait until a time, or until a command changes the ledger, because a job may be new.

        The wait is also the time to read what the website shows with the jobs.

        Do not wait for a task that is still there, because no command will change the ledger.
        """
        self.waits.wait(
            until,
            meanwhile=self._read_for_people,
            is_over=lambda: (
                self._read_ledger_version() != ledger_version or has_pending_tasks(self.connection)
            ),
        )

    # What people see with the jobs

    def _read_for_people(self) -> bool:
        """Read a little of what no job needs. Return False if there is nothing to read now.

        This runs only during a wait, so it holds up no job and no task, and neither does a failure.
        """
        return self._read_posts() or self._read_ties()

    def _read_posts(self) -> bool:
        """Read what some posts of a candidates file or of an older version say."""
        if self.next_posts_time is not None and self.clock.now() < self.next_posts_time:
            return False
        self.next_posts_time = None
        try:
            count = read_missing_posts(self.connection, self.client, self._check_for_tasks)
        except _TaskWaits:
            return False
        except (XrpcError, IdentityError, sqlite3.OperationalError) as error:
            # Another program can hold the ledger for a while.
            self.next_posts_time = self.clock.now() + _POSTS_PAUSE
            _LOGGER.warning("Could not read the posts of the jobs (%s)", type(error).__name__)
            return False
        if count > 0:
            _LOGGER.info("Read %d posts of the jobs", count)
        return count > 0

    def _check_for_tasks(self) -> None:
        """Raise _TaskWaits if somebody waits for a task. Many posts can take many requests."""
        self.lifecycle.check_in()
        if has_pending_tasks(self.connection):
            raise _TaskWaits

    def _read_ties(self) -> bool:
        """Send one request to find out whom the user may know."""
        now = self.clock.now()
        if now < self.ties.find_next_time():
            return False
        if self.next_ties_time is not None and now < self.next_ties_time:
            return False
        self.next_ties_time = None
        try:
            self.ties.step()
        except (XrpcError, sqlite3.OperationalError) as error:
            self.next_ties_time = self.clock.now() + _TIES_PAUSE
            _LOGGER.warning("Could not read whom the user may know (%s)", type(error).__name__)
            return False
        return True

    # Tasks

    def _carry_out_tasks(self) -> None:
        """Check the accounts of all waiting tasks at once, and then carry out the tasks.

        Unless all of them only save a preview, this also checks the accounts that the active jobs
        have yet to block. A job that one of the tasks starts then needs no listing of its own.

        Collecting can take minutes, so the tasks from the second collection on wait for the
        next round, and a batch can go first. All tasks still wait after a check that failed.
        """
        ready_tasks = []
        has_collected = False
        for task in read_pending_tasks(self.connection):
            if isinstance(task.request, (CollectRequest, CollectPostsRequest, RerunRequest)):
                if has_collected:
                    break
                has_collected = True
            try:
                accounts = resolve_accounts(
                    task.request,
                    self._find_dids,
                    self._make_collector(task.task_id),
                    connection=self.connection,
                    maximum_search_size=self.maximum_search_size,
                )
                ready_tasks.append((task, accounts))
            except (CandidatesError, CollectionError, IdentityError, JobError, XrpcError) as error:
                name = fail_task(self.connection, task.task_id, error, self.clock.now())
                _LOGGER.info("Task %d: failed (%s)", task.task_id, name)
        if not ready_tasks:
            return
        current = self._check_accounts(ready_tasks)
        if current is None:
            return
        for task, accounts in ready_tasks:
            error_name = carry_out_task(
                self.connection,
                task,
                current,
                self.clock.now(),
                accounts=accounts,
                maximum_job_size=self.maximum_job_size,
            )
            result = "done" if error_name is None else f"failed ({error_name})"
            _LOGGER.info("Task %d: %s", task.task_id, result)

    def _check_accounts(
        self, ready_tasks: Sequence[tuple[PendingTask, NewAccounts]]
    ) -> CurrentLists | None:
        """Return what these tasks need to know, or None after a wait if a request failed."""
        dids = frozenset[str]().union(
            *(
                find_accounts_to_check(self.connection, task.request, accounts)
                for task, accounts in ready_tasks
            )
        )
        changes_a_job = not all(only_saves_preview(task.request) for task, _ in ready_tasks)
        began_at = self.clock.now()

        def check(
            wait_to_retry: Callable[[XrpcError, int], None], on_read: Callable[[int], None]
        ) -> AccountLists:
            reader = (self.connection, self.client, self.repository, dids)
            if changes_a_job:
                return check_started_jobs(*reader, began_at, wait_to_retry, on_read)
            return check_accounts(*reader, wait_to_retry, on_read)

        lists = self._list(
            check, "accounts of the tasks", [task.task_id for task, _ in ready_tasks]
        )
        return None if lists is None else CurrentLists(lists=lists, began_at=began_at)

    def _find_dids(self, handles: Sequence[str]) -> dict[str, str | None]:
        """Return the DID of each handle, or None if nobody has it.

        Raises the last error after several failures. One handle that Bluesky never answers for
        must not stop every job.
        """
        self.lifecycle.check_in()
        return resolve_handles(
            self.client, handles, self.waits.wait_to_retry, self.lifecycle.check_in
        )

    def _make_collector(
        self, task_id: int
    ) -> Callable[[Page, AbstractSet[SourceKind]], CollectedPage]:
        """Return a collector for one task that checks in and counts unique DIDs across pages."""
        show_count = self._make_progress([task_id], TaskStep.COLLECTING)
        seen_dids: set[str] = set()

        def collect_one(page: Page, kinds: AbstractSet[SourceKind]) -> CollectedPage:
            # Author-only posts never invoke `on_read`, so check in and report progress here too.
            self.lifecycle.check_in()
            show_count(len(seen_dids))

            def count_accounts(count: int) -> None:
                show_count(len(seen_dids) + count)
                self.lifecycle.check_in()

            collected = collect_accounts(
                self.client,
                page,
                kinds,
                maximum_count=self.maximum_search_size,
                wait_to_retry=self.waits.wait_to_retry,
                on_read=count_accounts,
            )
            seen_dids.update(account.did for account in collected.accounts)
            return collected

        return collect_one

    def _make_progress(self, task_ids: Sequence[int], step: TaskStep) -> Callable[[int], None]:
        """Return a function that shows a count for tasks, but not each one, to spare the disk."""
        shown_at: datetime | None = None

        def show_count(count: int) -> None:
            nonlocal shown_at
            now = self.clock.now()
            # The clock can be set back.
            if shown_at is None or abs(now - shown_at) >= _PROGRESS_INTERVAL:
                shown_at = now
                save_progress(self.connection, task_ids, TaskProgress(step=step, count=count))

        return show_count

    # Listings

    def _is_listing_due(self) -> bool:
        (listed_at,) = self.connection.execute("SELECT listed_at FROM ledger_meta").fetchone()
        if listed_at is None:
            return True
        return self.clock.now() - from_microseconds(listed_at) > _LONGEST_LISTING_AGE

    def _list_accounts(self) -> None:
        """Leave out accounts that the user has followed or blocked since the last listing."""
        began_at = self.clock.now()
        self._list(
            lambda wait_to_retry, on_page: reconcile_started_jobs(
                self.connection, self.repository, began_at, wait_to_retry, on_page
            ),
            "follows and blocks",
        )

    def _list(
        self,
        read: Callable[[Callable[[XrpcError, int], None], Callable[[int], None]], _T],
        description: str,
        task_ids: Sequence[int] = (),
    ) -> _T | None:
        """Run a listing, which takes `wait_to_retry` and `on_page`. Return None if it failed."""
        page_count = 0
        # The count of `on_page` starts again with the blocks, after the follows.
        last_count = earlier_count = 0
        show_count = self._make_progress(task_ids, TaskStep.LISTING)

        def wait_to_retry(error: XrpcError, _: int) -> None:
            self._wait_after_failed_read(error)

        def count_page(count: int) -> None:
            nonlocal page_count, last_count, earlier_count
            page_count += 1
            if count <= last_count:
                earlier_count += last_count
            last_count = count
            if task_ids:
                show_count(earlier_count + count)
            self.read_failures = 0
            self.lifecycle.check_in()

        try:
            result = read(wait_to_retry, count_page)
        except XrpcError as error:
            self._wait_after_failed_read(error)
            return None
        self.read_failures = 0
        _LOGGER.info("Read the %s, in %d parts", description, page_count)
        return result

    # Batches

    def _send_next_batch(self, ledger_version: int) -> None:
        token = self._get_access_token()
        if token is None:
            return
        self.lifecycle.check_in()

        match build_next_batch(self.connection, self.caps, self.size_limits, self.clock):
            case Batch() as batch:
                self._send(batch, token)
            case Wait(until=until):
                _LOGGER.info("Waiting for the rate limit until %s", _format_time(until))
                self._wait_for_change(until, ledger_version)
            case JobCompleted(job_id=job_id):
                _LOGGER.info("Job %d: completed", job_id)
            case NothingToDo():
                # The last job was cancelled just now.
                self._wait_for_job(ledger_version)

    def _resend(self, batch: Batch) -> None:
        token = self._get_access_token()
        if token is None:
            return
        self.lifecycle.check_in()
        match build_resend(self.connection, batch, self.caps, self.clock):
            case Batch() as resend:
                self._send(resend, token)
            case Wait(until=until):
                self._wait_to_resend(batch, until)

    def _send(self, batch: Batch, token: AccessToken) -> None:
        """Send a batch that was built just now, and record its result."""
        reply = send_batch(self.repository, self.access, batch, token)
        settlement = settle_batch(self.connection, batch, reply, self.caps, self.clock)
        description = f"Job {batch.job_id}: batch of {len(batch.writes)} {reply.outcome}"
        if reply.problem is not None:
            description += f" ({reply.problem})"
        _LOGGER.info("%s", description)
        if reply.outcome in _TOKEN_ACCEPTED:
            self.renewal_failures = 0
            self.write_problem = None
        else:
            self.write_problem = description
        self._follow_up(batch, settlement)

    def _recover(self, batch: Batch) -> None:
        """Settle a batch from its records on the server, because its result is unknown."""
        try:
            existing_keys = find_existing_records(self.repository, batch)
        except XrpcError as error:
            self._wait_after_failed_read(error)
            return
        self.read_failures = 0
        try:
            settlement = settle_from_records(
                self.connection,
                batch,
                existing_keys,
                self.caps,
                self.clock,
                may_resend=not self._is_listing_due(),
            )
        except StaleBatchError as error:
            _LOGGER.warning("Job %d: %s", batch.job_id, error)
            return
        _LOGGER.info(
            "Job %d: found %d records of a batch of %d",
            batch.job_id,
            len(existing_keys),
            len(batch.writes),
        )
        self._follow_up(batch, settlement)

    def _follow_up(self, batch: Batch, settlement: Settlement) -> None:
        """Do what the result of a batch asks for. The next round reads records if necessary."""
        match settlement:
            case Settled(outcome=outcome):
                self.size_limits.record(batch, outcome)
            case ResendNeeded(wait_until=until):
                self._wait_to_resend(batch, until)
            case LateRequestPossible(wait_until=until):
                self._wait_for_late_request(batch, until)

    def _wait_for_late_request(self, batch: Batch, until: datetime) -> None:
        _LOGGER.info(
            "Job %d: waiting until %s, because a batch of %d can still arrive",
            batch.job_id,
            _format_time(until),
            len(batch.writes),
        )
        file_version = self.session_file.read_version()
        problem = self.write_problem
        try:
            self.access.require_sign_in()
        except SignInNeededError as error:
            problem = str(error)
        self.waits.wait(
            until,
            problem=problem,
            is_over=lambda: (
                self.session_file.read_version() != file_version
                or has_pending_tasks(self.connection)
            ),
        )

    def _wait_to_resend(self, batch: Batch, until: datetime) -> None:
        """Wait even if a job is new, because no other batch can be sent before this one.

        A task ends the wait, because its caller waits for it. The next round then waits again.
        """
        self.batch_to_resend = batch
        _LOGGER.info(
            "Job %d: waiting to send a batch of %d again until %s",
            batch.job_id,
            len(batch.writes),
            _format_time(until),
        )
        self.waits.wait(
            until,
            problem=self.write_problem,
            is_over=lambda: has_pending_tasks(self.connection),
        )

    # Sign-in

    def _is_signed_in(self, ledger_version: int) -> bool:
        """Return whether a batch can be sent. If only the user can help, wait first."""
        file_version = self.session_file.read_version()
        try:
            self.access.require_sign_in()
        except SignInNeededError as error:
            self._require_listing()
            _LOGGER.warning("%s", error)
            self.waits.wait(
                _NEVER,
                problem=str(error),
                meanwhile=self._read_for_people,
                is_over=lambda: (
                    self.session_file.read_version() != file_version
                    or self._read_ledger_version() != ledger_version
                    or has_pending_tasks(self.connection)
                ),
            )
            return False
        return True

    def _require_listing(self) -> None:
        """List the account again before the next batch, also after a restart.

        The user can follow accounts during a pause of days.
        """
        self.connection.execute(
            "UPDATE ledger_meta SET listed_at = NULL WHERE listed_at IS NOT NULL"
        )

    # Failures

    def _get_access_token(self) -> AccessToken | None:
        """Return a token for one write, or None if there is none now.

        This waits after a failure that can end by itself. If only the user can help, the next
        round gives up any batch in flight, and then waits.
        """
        try:
            return self.access.get_access_token()
        except SignInNeededError:
            self._require_listing()
            return None
        except (XrpcError, SignInError) as error:
            # Only a write that gets past the token check ends this count, because a server that
            # refuses its own tokens would otherwise cause one renewal after another.
            self.renewal_failures += 1
            self.waits.wait_to_retry(error, self.renewal_failures)
            return None

    def _wait_after_failed_read(self, error: XrpcError) -> None:
        self.read_failures += 1
        self.waits.wait_to_retry(error, self.read_failures)


def _format_time(moment: datetime) -> str:
    return moment.isoformat(timespec="seconds")
