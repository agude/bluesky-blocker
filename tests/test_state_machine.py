"""A search for sequences of events that break the block jobs or their reverts.

Hypothesis chooses what the user, the commands, the worker, and the server do, and in which
order. The worker and the commands are the real ones. Each runs in a thread of its own, but
only one runs at a time, and it stops before each request, each access to the ledger, and each
sleep. Anything can therefore happen at every point where two processes can meet.

What must be true is worked out from the fake server and from what the user did. The ledger
is what the machine checks. It is a source only for how far the service has come, such as
whether a batch is settled.

One thing cannot happen here, because the service assumes that it does not: a copy of a request
to create records arrives after the worker has seen that another copy was written.

There are two machines. `BlockJobs` has only block jobs, so that it reaches more of what can
happen to them. `Reverts` can do the same and also revert the jobs. The checks are the same.

To search for longer, set the number of examples. Runs with different seeds can be parallel:

    STATE_MACHINE_EXAMPLES=20000 just test tests/test_state_machine.py --no-cov \\
        --hypothesis-seed=1 --hypothesis-show-statistics
"""

import os
import sqlite3
import sys
import threading
from collections.abc import Callable, Iterable, Mapping, Sequence
from collections.abc import Set as AbstractSet
from contextlib import ExitStack, closing
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from enum import Enum, auto
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, TypeVar
from unittest import mock

import httpx
import pytest
from fake_clock import FakeClock
from fake_oauth import FakeOAuthServer
from fake_pds import BLOCK, FOLLOW, REFRESH, FakeBluesky, Fault, ReceivedRequest, give_up
from hypothesis import HealthCheck, event, settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, initialize, precondition, rule

from bluesky_blocker import backup as backup_module
from bluesky_blocker import repository as repository_module
from bluesky_blocker import worker as worker_module
from bluesky_blocker.account_lists import reconcile_ledger
from bluesky_blocker.batches import SizeLimits, UnsettledBatchError, build_next_batch
from bluesky_blocker.candidates import Account, Candidates, Post, Source, SourceKind
from bluesky_blocker.config import (
    DEFAULT_DAILY_CAP,
    DEFAULT_HOURLY_CAP,
    POINTS_PER_CREATE,
    POINTS_PER_DELETE,
    Settings,
)
from bluesky_blocker.exclusions import Choice, Exclusion
from bluesky_blocker.jobs import (
    AccountLists,
    JobError,
    JobStateError,
    UnexpectedCountError,
    cancel_job,
    preview_candidates,
    resume_job,
    set_choices,
    start_job,
)
from bluesky_blocker.ledger import ItemStatus, JobStatus, Operation, bind_owner, open_ledger
from bluesky_blocker.limits import Caps
from bluesky_blocker.repository import MAXIMUM_PAGE_FAILURES, Repository
from bluesky_blocker.retry import choose_retry_delay
from bluesky_blocker.reverts import preview_revert, resume_revert, start_revert
from bluesky_blocker.session_file import SessionFile
from bluesky_blocker.worker import LEDGER_FILE, Worker
from bluesky_blocker.xrpc import RateLimitedError, XrpcError

# What a rule can pick from the machine: a job, a command, a request, or a set of accounts.
Pickable = TypeVar("Pickable", int, tuple[str, ...])

# The machines tell a listing of the worker by its requests.
pytestmark = pytest.mark.usefixtures("without_ties")

NOW = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
SECOND = timedelta(seconds=1)
MINUTE = timedelta(minutes=1)
HOUR = timedelta(hours=1)
DAY = timedelta(hours=24)

LIST = "com.atproto.repo.listRecords"
READ = "com.atproto.repo.getRecord"
WRITE = "com.atproto.repo.applyWrites"

# So few that jobs share most of them, but enough for a job to fail.
REJECTIONS_THAT_FAIL_A_JOB = 5
ACCOUNTS = tuple(f"did:plc:{name}" for name in ("alice", "bob", "carol", "dave", "erin"))
OWNER = FakeBluesky.did
# The accounts whose records the server refuses.
REFUSALS = {(), ACCOUNTS, ACCOUNTS[:1], ACCOUNTS[2:3]}
MAXIMUM_JOBS = 4
MAXIMUM_REVERTS = 4
MAXIMUM_COMMANDS = 2

# Every job has both posts. Its accounts take turns with these sources, and each job begins with
# another one, so the same account can have another source in another job.
POSTS = tuple(f"https://bsky.app/profile/did:plc:author/post/{name}" for name in ("one", "two"))
SOURCES = (
    (Source(kind=SourceKind.REPLY, post_url=POSTS[0]),),
    (
        Source(kind=SourceKind.REPLY, post_url=POSTS[0]),
        Source(kind=SourceKind.REPLY, post_url=POSTS[1]),
    ),
    (
        Source(kind=SourceKind.REPLY, post_url=POSTS[1]),
        Source(kind=SourceKind.QUOTE, post_url=POSTS[1]),
    ),
    (),
)

CAPS = (
    Caps(hourly=DEFAULT_HOURLY_CAP, daily=DEFAULT_DAILY_CAP),
    Caps(hourly=15, daily=30),
    Caps(hourly=6, daily=15),
    Caps(hourly=3, daily=9),
)
# The six hours of the plan, and time for other processes between the check and the batch.
LONGEST_LISTING_AGE = 7 * HOUR

# Far more than any sequence needs. A worker that takes longer never ends its work.
MAXIMUM_STOPS = 3_000
LAST_TIME = NOW + 365 * DAY


# Processes that stop


class StopKind(Enum):
    """What a process is about to do, or that it has ended."""

    STATEMENT = auto()
    TRANSACTION = auto()
    REQUEST = auto()
    SLEEP = auto()
    END = auto()


@dataclass(frozen=True, kw_only=True)
class Stop:
    kind: StopKind
    request: ReceivedRequest | None = None

    def is_request(self, method: str, collection: str | None = None) -> bool:
        return (
            self.request is not None
            and self.request.method == method
            and collection in (None, self.request.parameters.get("collection"))
        )

    @property
    def is_first_page(self) -> bool:
        return self.request is not None and "cursor" not in self.request.parameters


class Killed(BaseException):
    """The process ends at once, as after SIGKILL. SQLite rolls back what is not committed."""


class Process:
    """A function in a thread that runs only during `resume` and `kill`."""

    _current = threading.local()

    def __init__(self, function: Callable[[], None]) -> None:
        self.stop = Stop(kind=StopKind.STATEMENT)
        self._function = function
        self._error: BaseException | None = None
        self._stops_at_statements = False
        self._is_killed = False
        self._may_run = threading.Semaphore(0)
        self._has_stopped = threading.Semaphore(0)
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    @classmethod
    def pause(cls, stop: Stop) -> None:
        """Stop the process that calls this until it may go on. Do nothing outside of one."""
        process: Process | None = getattr(cls._current, "process", None)
        if process is not None:
            process._pause(stop)

    @property
    def has_ended(self) -> bool:
        return self.stop.kind is StopKind.END

    def resume(self, *, stops_at_statements: bool) -> None:
        """Run until the next stop. Raise the error that ends the process, if there is one."""
        self._stops_at_statements = stops_at_statements
        self._may_run.release()
        self._has_stopped.acquire()
        if self._error is not None:
            raise self._error

    def kill(self) -> None:
        """End the process at its stop. Raise the error if it cannot end cleanly."""
        self._is_killed = True
        self._may_run.release()
        self._thread.join()
        if self._error is not None:
            raise self._error

    def _run(self) -> None:
        type(self)._current.process = self
        self._may_run.acquire()
        try:
            if not self._is_killed:
                self._function()
        except Killed:
            pass
        except BaseException as error:
            self._error = error
        self.stop = Stop(kind=StopKind.END)
        self._has_stopped.release()

    def _pause(self, stop: Stop) -> None:
        if stop.kind is StopKind.STATEMENT and not self._stops_at_statements:
            return
        if not self._is_killed:
            self.stop = stop
            self._has_stopped.release()
            self._may_run.acquire()
        if self._is_killed:
            raise Killed


class SteppedConnection(sqlite3.Connection):
    """A connection to the ledger that stops its process before it waits for other processes.

    It does not stop inside a transaction, because no other process can act then.
    """

    def execute(self, sql: str, parameters: Any = (), /) -> sqlite3.Cursor:
        if not self.in_transaction:
            is_transaction = sql.startswith("BEGIN")
            Process.pause(Stop(kind=StopKind.TRANSACTION if is_transaction else StopKind.STATEMENT))
        return super().execute(sql, parameters)


class SteppedClock(FakeClock):
    """A process's view of the time that all processes share. A sleep can last too long."""

    def __init__(self, shared_clock: FakeClock) -> None:
        self._shared_clock = shared_clock

    def now(self) -> datetime:
        return self._shared_clock.now()

    def sleep(self, seconds: float) -> None:
        wake_time = self.now() + timedelta(seconds=seconds)
        Process.pause(Stop(kind=StopKind.SLEEP))
        self._shared_clock.time = max(self.now(), wake_time)


def connect(path: Path, _: datetime) -> SteppedConnection:
    """Open a ledger that exists, in place of `open_ledger`."""
    connection = sqlite3.connect(path, isolation_level=None, factory=SteppedConnection)
    connection.execute("PRAGMA foreign_keys = ON")
    # Only a power failure would make a difference, and the search is much faster without it.
    connection.execute("PRAGMA synchronous = OFF")
    return connection


# The server


class Answer(Enum):
    """How one request ends for the process that sent it."""

    NORMAL = auto()
    REQUEST_LOST = auto()
    REPLY_LOST = auto()
    REQUEST_HELD = auto()
    SERVER_ERROR = auto()
    NAMELESS_ERROR = auto()
    RATE_LIMIT = auto()
    TOKEN_REFUSED = auto()
    REJECTION = auto()


# A method, and the answer to the next request with it.
Trouble = tuple[str, Answer]


@dataclass(frozen=True, kw_only=True)
class Write:
    """One write in a request for a batch. Only a new record has a time."""

    key: str
    did: str
    created_at: str | None


class ObservedBluesky(FakeBluesky):
    """The server, which also remembers what the service wrote, and the last reply to a client."""

    def __init__(self, clock: FakeClock) -> None:
        super().__init__(clock)
        self.last_reply: httpx.Response | None = None
        # Every record that the service has created, and the keys of those that it has deleted.
        self.written_dids: dict[str, str] = {}
        self.deleted_keys: set[str] = set()
        # The accounts whose block records the server refuses to delete.
        self.kept_subjects: set[str] = set()

    def read_writes(self, request: ReceivedRequest) -> tuple[Write, ...]:
        return tuple(
            Write(
                key=write["rkey"],
                did=write["value"]["subject"]
                if "value" in write
                else self.written_dids[write["rkey"]],
                created_at=write["value"]["createdAt"] if "value" in write else None,
            )
            for write in request.body["writes"]
        )

    def can_still_be_carried_out(self, request: ReceivedRequest) -> bool:
        """Return whether a late copy of a batch could succeed, if the server accepts it.

        A copy that deletes a record fails once the record is gone.
        """
        return all(
            write.created_at is not None or write.key in self.blocks
            for write in self.read_writes(request)
        )

    def _handle(self, request: httpx.Request) -> httpx.Response:
        # Another process can send a request while this one is stopped, so set this at the end.
        try:
            reply = super()._handle(request)
        except httpx.TransportError:
            self.last_reply = None
            raise
        self.last_reply = reply
        return reply

    def _find_problem(self, repo: str, writes: list[dict[str, Any]]) -> str | None:
        blocks = self.blocks
        if any(
            "value" not in write and blocks.get(write["rkey"]) in self.kept_subjects
            for write in writes
        ):
            return "Invalid delete"
        return super()._find_problem(repo, writes)

    def _write_all_or_nothing(self, writes: list[dict[str, Any]]) -> bool:
        is_written = super()._write_all_or_nothing(writes)
        if is_written:
            for write in writes:
                if "value" in write:
                    self.written_dids[write["rkey"]] = write["value"]["subject"]
                else:
                    self.deleted_keys.add(write["rkey"])
        return is_written


def take_answer(troubles_left: list[Trouble], request: ReceivedRequest) -> Answer:
    """Remove the first trouble for a request with this method, and return its answer."""
    for index, (method, answer) in enumerate(troubles_left):
        if method == request.method:
            del troubles_left[index]
            return answer
    return Answer.NORMAL


def read_error_name(reply: httpx.Response) -> str | None:
    if reply.is_success or not reply.content:
        return None
    name: str | None = reply.json().get("error")
    return name


# What is true, apart from the ledger


@dataclass(frozen=True, kw_only=True)
class Scene:
    """The account at one moment: whom it follows, and the live block records by key."""

    followed: frozenset[str]
    blocks: Mapping[str, str]


@dataclass(kw_only=True)
class Listing:
    """What a process can know from the listing that it is reading, or has read last.

    A moment is an index into the list of scenes.
    """

    began: int
    began_at: datetime
    # The applied records at the time when the process saved them, and those of them that
    # were gone before their page was read.
    applied_keys: frozenset[str] | None = None
    gone_keys: frozenset[str] = frozenset()
    # The accounts of the batch that was not settled then.
    unsettled_dids: frozenset[str] = frozenset()


@dataclass(kw_only=True)
class AnyJob:
    """What the user did with a job of either kind, and what happened to its requests."""

    # The number of blocks to create or delete that the user saw last.
    expected_count: int = 0
    started_at: datetime | None = None
    is_cancelled: bool = False
    # Accounts that the server refused in a request of their own, and those of them since it
    # last accepted a request or the user resumed the job.
    refused_dids: set[str] = field(default_factory=set)
    refused_in_a_row: set[str] = field(default_factory=set)
    # When the last command that listed the account for this job ended, or when the worker
    # began a later listing that covers it.
    listed_at: datetime | None = None


@dataclass(kw_only=True)
class Job(AnyJob):
    """What the user asked for in one block job."""

    accounts: tuple[str, ...]
    sources: Mapping[str, Sequence[Source]]
    target_authors: frozenset[str]
    choices: dict[str, Choice] = field(default_factory=dict)
    # The accounts that the job left out at its start, for a reason that no revert changes.
    unwanted_dids: frozenset[str] = frozenset()
    # The listing that decided which accounts to block, and the one that all of its pending
    # accounts have passed since.
    start_listing: Listing | None = None
    last_listing: Listing | None = None
    # Records that must have kept the job from blocking their accounts, because they existed
    # during a whole listing, and the time when the job last heard of a listing.
    obstacles: dict[str, str] = field(default_factory=dict)
    classified_at: datetime | None = None
    # The accounts that a finished delete returned to the job although the user blocks them too.
    # The next listing for the job leaves them out again, unless their blocks are in flight.
    returned_dids: set[str] = field(default_factory=set)
    # The accounts that a revert has certainly taken from the job, and those that it can have
    # taken. The difference is in the accounts that the target may have left out.
    undone_dids: set[str] = field(default_factory=set)
    maybe_undone_dids: set[str] = field(default_factory=set)

    def use_worker_listing(self, listing: Listing, listed_at: datetime) -> None:
        """Remember a listing, which began before that of a command if both listed at once."""
        if self.last_listing is None or listing.began_at > self.last_listing.began_at:
            self.last_listing = listing
        self.listed_at = listed_at if self.listed_at is None else max(self.listed_at, listed_at)

    def use_command_listing(self, listing: Listing, listed_at: datetime) -> None:
        """Remember a listing, which can be the only one that a failed account has passed."""
        self.last_listing = listing
        self.listed_at = listed_at

    def find_revertible_accounts(self, post_url: str | None) -> frozenset[str]:
        """Return the accounts that a revert of this job, or of one of its posts, can cover."""
        return frozenset(
            did
            for did, sources in self.sources.items()
            if post_url is None or {source.post_url for source in sources} == {post_url}
            if did not in self.unwanted_dids
        )


@dataclass(kw_only=True)
class Revert(AnyJob):
    """What the user asked for in one revert."""

    target_job_id: int
    post_url: str | None
    includes_shared: bool
    # The accounts that it certainly covers.
    covered_dids: frozenset[str] = frozenset()
    # Records that the server refused to delete in a request of their own.
    refused_keys: set[str] = field(default_factory=set)


@dataclass(kw_only=True)
class SentWrite:
    """A request to write a batch, the job that sent it, and the time when it was built."""

    time: datetime
    job_id: int
    writes: tuple[Write, ...]
    # It used no points, because the worker saw that its token was refused.
    is_refused: bool = False

    @property
    def is_delete(self) -> bool:
        return self.writes[0].created_at is None

    @property
    def points(self) -> int:
        return len(self.writes) * (POINTS_PER_DELETE if self.is_delete else POINTS_PER_CREATE)

    @property
    def keys(self) -> frozenset[str]:
        return frozenset(write.key for write in self.writes)


# The ledger, which the machine checks


@dataclass(frozen=True, kw_only=True)
class Item:
    job_id: int
    operation: Operation
    did: str
    status: ItemStatus
    exclusion: str | None
    key: str | None
    batch_id: int | None


@dataclass(frozen=True, kw_only=True)
class LedgerView:
    """Everything in the ledger that the machine checks, at one moment."""

    job_statuses: Mapping[int, JobStatus]
    items: Sequence[Item]
    listed_at: int | None
    request_count: int

    def find_items(self, *statuses: ItemStatus, job_id: int | None = None) -> list[Item]:
        return [
            item for item in self.items if item.status in statuses and job_id in (None, item.job_id)
        ]

    def find_blocks(self, *statuses: ItemStatus) -> list[Item]:
        return [item for item in self.find_items(*statuses) if item.operation is Operation.CREATE]

    def find_deletes(self, *statuses: ItemStatus) -> list[Item]:
        return [item for item in self.find_items(*statuses) if item.operation is Operation.DELETE]

    def find_keys(self, *statuses: ItemStatus) -> frozenset[str]:
        """Return the keys of the items that block accounts, and not those of deletes."""
        return frozenset(item.key for item in self.find_blocks(*statuses) if item.key is not None)

    def find_shortest_job(self) -> int:
        """Return the job whose turn it is."""
        return min(
            (len(self.find_items(ItemStatus.PENDING, job_id=job_id)), job_id)
            for job_id, status in self.job_statuses.items()
            if status in (JobStatus.QUEUED, JobStatus.RUNNING)
        )[1]

    @property
    def has_work(self) -> bool:
        """Whether the worker has something to do, now or after a wait."""
        active = {JobStatus.QUEUED, JobStatus.RUNNING, JobStatus.CANCELLING}
        return not active.isdisjoint(self.job_statuses.values())


def read_ledger(connection: sqlite3.Connection) -> LedgerView:
    jobs = connection.execute("SELECT id, status FROM jobs").fetchall()
    items = connection.execute(
        """
        SELECT job_id, operation, subject_did, status, exclusion, rkey, batch_id
        FROM items ORDER BY id
        """
    ).fetchall()
    (listed_at,) = connection.execute("SELECT listed_at FROM ledger_meta").fetchone()
    (request_count,) = connection.execute("SELECT count(*) FROM batches").fetchone()
    return LedgerView(
        job_statuses={job_id: JobStatus(status) for job_id, status in jobs},
        items=[
            Item(
                job_id=job_id,
                operation=Operation(operation),
                did=did,
                status=ItemStatus(status),
                exclusion=exclusion,
                key=key,
                batch_id=batch_id,
            )
            for job_id, operation, did, status, exclusion, key, batch_id in items
        ],
        listed_at=listed_at,
        request_count=request_count,
    )


# The commands


# What a command does with its listing, and with the time when it began.
Change = Callable[[SteppedConnection, AccountLists, datetime], None]


class Command:
    """A command that lists the account, and then changes one job in one transaction."""

    def __init__(
        self,
        name: str,
        job_id: int | None,
        change: Change,
        path: Path,
        pds: FakeBluesky,
        clock: FakeClock,
    ) -> None:
        self.name = name
        self.job_id = job_id
        # The revert that it previews, starts, or resumes.
        self.revert: Revert | None = None
        # Of a start: the number of blocks to create or delete that the user confirmed.
        self.expected_count: int | None = None
        self.error: Exception | None = None
        self.listing: Listing | None = None
        self.began_at = clock.now()
        self._change = change
        self._path = path
        self._pds = pds
        self._clock = clock
        self.process = Process(self._run)

    def _run(self) -> None:
        self.began_at = self._clock.now()
        with closing(connect(self._path, self.began_at)) as connection:
            repository = Repository(self._pds.make_client(), self._pds.origin, self._pds.did)
            try:
                lists = reconcile_ledger(connection, repository, self._wait_to_retry)
                self._change(connection, lists, self.began_at)
            except (XrpcError, JobError) as error:
                self.error = error

    def _wait_to_retry(self, error: XrpcError, failure_count: int) -> None:
        """Wait as the worker does, but do not wait for a rate limit, which can take an hour."""
        if isinstance(error, RateLimitedError):
            raise error
        SteppedClock(self._clock).sleep(choose_retry_delay(failure_count).total_seconds())


# The search


class Until(Enum):
    """Where to interrupt a process that runs."""

    STOP = auto()
    LEDGER = auto()
    REQUEST = auto()
    WRITE = auto()
    WAIT = auto()
    END = auto()

    def is_reached(self, stop: Stop) -> bool:
        match self:
            case Until.STOP:
                return True
            case Until.LEDGER:
                return stop.kind is StopKind.TRANSACTION
            case Until.REQUEST:
                return stop.kind is StopKind.REQUEST
            case Until.WRITE:
                return stop.is_request(WRITE)
            case Until.WAIT:
                return stop.kind is StopKind.SLEEP
            case Until.END:
                return False


def pick(find: Callable[[Any], Iterable[Pickable]]) -> st.SearchStrategy[Pickable]:
    """Choose one of the things that the machine has at that moment."""

    def choose(machine: "BlockJobs") -> st.SearchStrategy[Pickable]:
        return st.sampled_from(sorted(find(machine)))

    return st.runner().flatmap(choose)


def when(find: Callable[[Any], Iterable[object]]) -> Callable[..., Any]:
    """Enable a rule only while there is something to pick."""
    return precondition(lambda machine: any(True for _ in find(machine)))


some_accounts = st.lists(
    st.sampled_from((*ACCOUNTS, OWNER)), min_size=1, unique=True
) | st.permutations(ACCOUNTS)
some_changes = st.sets(st.sampled_from(ACCOUNTS), min_size=1)
some_answers = st.sampled_from(Answer)
some_troubles = st.one_of(
    st.lists(st.tuples(st.sampled_from([LIST, READ, WRITE, REFRESH]), some_answers), max_size=3),
    st.lists(some_answers, min_size=1, max_size=4).map(
        lambda answers: [(WRITE, answer) for answer in answers]
    ),
    # Enough failures in a row to end a listing.
    st.tuples(st.sampled_from([LIST, READ, WRITE, REFRESH]), some_answers).map(
        lambda trouble: [trouble] * MAXIMUM_PAGE_FAILURES
    ),
)


some_posts = st.none() | st.sampled_from(POSTS)

# A command stops during its listing, or between its listing and its first transaction.
some_command_stops = st.sampled_from([Until.REQUEST, Until.LEDGER])


class BlockJobs(RuleBasedStateMachine):
    """One account with its server, its ledger, its worker, and a user who gives commands."""

    def __init__(self) -> None:
        super().__init__()
        self.clock = FakeClock(NOW)
        self.pds = ObservedBluesky(self.clock)
        self.pds.before_request = lambda request: Process.pause(
            Stop(kind=StopKind.REQUEST, request=request)
        )

        self.resources = ExitStack()
        self.path = Path(self.resources.enter_context(TemporaryDirectory())) / LEDGER_FILE
        with closing(open_ledger(self.path, NOW)) as connection:
            bind_owner(connection, OWNER)
        self.oauth_server = FakeOAuthServer(self.pds, self.clock)
        self.oauth_server.save_session(self.path.parent)
        self.connection = self.resources.enter_context(closing(connect(self.path, NOW)))
        self.resources.enter_context(mock.patch.object(worker_module, "open_ledger", connect))
        # A snapshot every simulated hour makes the machine too slow, and the snapshots are
        # tested in test_backup.py and test_worker.py.
        self.resources.enter_context(
            mock.patch.object(backup_module, "save_snapshot", lambda _connection, _directory: None)
        )
        # With small pages, a listing of a few records has several of them.
        self.resources.enter_context(mock.patch.object(repository_module, "_PAGE_SIZE", 2))

        self.worker: Process | None = None
        self.caps = CAPS[0]
        self.worker_listing: Listing | None = None
        # When the worker last did more than read the ledger, and that time just before it began
        # the listing that it is reading. Its own time for the listing is not earlier.
        self.worker_resumed_at = NOW
        self.worker_listing_began_at: datetime | None = None
        self.worker_page_failures = 0
        self.commands: dict[int, Command] = {}
        self.command_count = 0

        self.jobs: dict[int, Job] = {}
        self.reverts: dict[int, Revert] = {}
        self.job_ids_by_created_at: dict[str, int] = {}
        self.scenes = [self.look_at_server()]
        self.keys_removed_by_hand: set[str] = set()
        # The records of the unsettled batch that the worker's latest look did not find.
        self.keys_not_found: set[str] = set()
        self.sent_writes: list[SentWrite] = []
        # When the latest batch was sent for the first time.
        self.batch_built_at = NOW
        self.limit_ends: set[datetime] = set()
        # The points left and the reset time in the newest reply to a write. The worker can
        # stop before it saves what a reply said.
        self.unsaved_limit: tuple[int, datetime] | None = None
        self.saved_limit: tuple[int, datetime] | None = None
        self.requests_at_expiry = 0
        self.has_built_too_early = False
        self.refused_dids: tuple[str, ...] = ()
        self.ledger = read_ledger(self.connection)
        self.ledger_version = self.read_ledger_version()

    def teardown(self) -> None:
        try:
            # Not after a failure, or when Hypothesis gives up on an example.
            if sys.exception() is None and self.worker is not None:
                self.finish_all_work()
                self.check_the_end()
        finally:
            for process in self.find_processes():
                if not process.has_ended:
                    process.kill()
            self.resources.close()

    # What the rules can choose from

    def find_processes(self) -> list[Process]:
        processes = [command.process for command in self.commands.values()]
        return processes if self.worker is None else [self.worker, *processes]

    def find_jobs(self, *statuses: JobStatus) -> list[int]:
        return [job_id for job_id, status in self.ledger.job_statuses.items() if status in statuses]

    def find_any_job(self, job_id: int) -> AnyJob:
        return self.reverts.get(job_id) or self.jobs[job_id]

    def find_previews(self) -> list[int]:
        return self.find_jobs(JobStatus.PREVIEW)

    def find_previews_of_blocks(self) -> list[int]:
        return [job_id for job_id in self.find_previews() if job_id in self.jobs]

    def find_cancellable_jobs(self) -> list[int]:
        return self.find_jobs(JobStatus.PREVIEW, JobStatus.QUEUED, JobStatus.RUNNING)

    def find_resumable_jobs(self) -> list[int]:
        stopped_jobs = self.find_jobs(JobStatus.CANCELLED, JobStatus.FAILED)
        return [job_id for job_id in stopped_jobs if self.find_any_job(job_id).started_at]

    @property
    def has_room_for_a_job(self) -> bool:
        previews = [
            command
            for command in self.commands.values()
            if command.name == "preview" and command.revert is None
        ]
        return len(self.jobs) + len(previews) < MAXIMUM_JOBS

    @property
    def can_begin_a_command(self) -> bool:
        return len(self.commands) < MAXIMUM_COMMANDS

    @property
    def has_new_token(self) -> bool:
        requests = self.pds.requests[self.requests_at_expiry :]
        return any(request.method == REFRESH for request in requests)

    @property
    def needs_sign_in(self) -> bool:
        session = SessionFile(self.path.parent).read()
        return session is None or session.ends_at <= self.clock.time

    @property
    def scene(self) -> Scene:
        return self.scenes[-1]

    @initialize(
        caps=st.sampled_from(CAPS),
        jobs=st.lists(some_accounts, min_size=1, max_size=2),
        refused_dids=st.sampled_from(sorted(REFUSALS)),
    )
    def begin(self, caps: Caps, jobs: list[list[str]], refused_dids: tuple[str, ...]) -> None:
        self.refuse_records(refused_dids)
        self.start_worker(caps)
        for accounts in jobs:
            self.add_job(accounts, set(), is_started=True)

    # The user and the commands

    @precondition(lambda self: self.has_room_for_a_job)
    @rule(
        accounts=some_accounts,
        target_authors=st.sets(st.sampled_from(ACCOUNTS), max_size=1),
        is_started=st.booleans(),
    )
    def add_job(self, accounts: list[str], target_authors: set[str], is_started: bool) -> None:
        """Preview a job, and start it if the user wants so, while nothing else happens."""
        known_jobs = set(self.jobs)
        change = self.make_preview(accounts, target_authors)
        self.run_command(self.begin_command("preview", None, change), Until.END, [])
        [job_id] = set(self.jobs) - known_jobs
        if is_started:
            self.run_command(self.start_job(job_id), Until.END, [])
            assert self.jobs[job_id].start_listing is not None

    @precondition(lambda self: self.has_room_for_a_job and self.can_begin_a_command)
    @rule(accounts=some_accounts, until=some_command_stops)
    def begin_preview(self, accounts: list[str], until: Until) -> None:
        number = self.begin_command("preview", None, self.make_preview(accounts, set()))
        self.run_command(number, until, [])

    @precondition(lambda self: self.can_begin_a_command)
    @when(find_previews)
    @rule(job_id=pick(find_previews), until=some_command_stops)
    def begin_start(self, job_id: int, until: Until) -> None:
        self.run_command(self.start_job(job_id), until, [])

    @precondition(lambda self: self.can_begin_a_command)
    @when(find_resumable_jobs)
    @rule(job_id=pick(find_resumable_jobs), until=some_command_stops)
    def begin_resume(self, job_id: int, until: Until) -> None:
        self.run_command(self.resume_job(job_id), until, [])

    @when(lambda self: self.commands)
    @rule(
        number=pick(lambda self: self.commands),
        until=st.sampled_from([Until.END, Until.LEDGER, Until.REQUEST]),
        troubles=some_troubles,
    )
    def continue_command(self, number: int, until: Until, troubles: list[Trouble]) -> None:
        self.run_command(number, until, troubles)

    @when(lambda self: self.commands)
    @rule(
        number=pick(lambda self: self.commands),
        turns=st.lists(st.sampled_from(["command", "worker"]), min_size=2, max_size=20),
    )
    def take_turns(self, number: int, turns: list[str]) -> None:
        """Let a command and the worker run at the same time."""
        for turn in turns:
            if turn == "worker":
                self.continue_worker([])
            elif number in self.commands:
                self.run_command(number, Until.STOP, [])

    @when(find_cancellable_jobs)
    @rule(job_id=pick(find_cancellable_jobs))
    def cancel(self, job_id: int) -> None:
        cancel_job(self.connection, job_id, self.clock.now())
        self.find_any_job(job_id).is_cancelled = True
        self.observe()

    @when(find_previews_of_blocks)
    @rule(
        job_id=pick(find_previews_of_blocks),
        index=st.integers(0, len(ACCOUNTS)),
        choice=st.sampled_from(Choice),
    )
    def choose(self, job_id: int, index: int, choice: Choice) -> None:
        job = self.jobs[job_id]
        did = job.accounts[index % len(job.accounts)]
        set_choices(self.connection, job_id, {did}, choice)
        job.choices[did] = choice
        self.observe()
        job.expected_count = self.count_pending(job_id)

    @rule(dids=some_changes)
    def change_follows(self, dids: set[str]) -> None:
        """Unfollow those of these accounts that the user follows, and follow the others."""
        follow_keys = {
            record["subject"]: key for key, record in self.pds.read_records(FOLLOW).items()
        }
        for did in sorted(dids):
            if did in follow_keys:
                self.pds.delete_record(FOLLOW, follow_keys[did])
            else:
                self.pds.follow(did)
        self.observe()

    @rule(dids=some_changes)
    def change_blocks(self, dids: set[str]) -> None:
        """Unblock by hand those of these accounts that are blocked, and block the others."""
        for did in sorted(dids):
            keys = {key for key, subject in self.pds.blocks.items() if subject == did}
            for key in sorted(keys):
                self.pds.delete_record(BLOCK, key)
            if keys & self.ledger.find_keys(ItemStatus.IN_FLIGHT):
                event("unblocked by hand before the batch was settled")
            if keys & {item.key for item in self.ledger.find_deletes(ItemStatus.IN_FLIGHT)}:
                event("unblocked by hand before the delete batch was settled")
            self.keys_removed_by_hand |= keys
            if not keys:
                self.pds.block(did)
        self.observe()

    # The worker

    def start_worker(self, caps: Caps) -> None:
        self.caps = caps
        settings = Settings(
            hourly_cap=caps.hourly,
            daily_cap=caps.daily,
            data_directory=self.path.parent,
        )
        worker = Worker(settings, self.pds.make_client(), SteppedClock(self.clock))
        self.worker = Process(worker.run)
        self.worker_listing = None
        self.worker_resumed_at = self.clock.time
        self.worker_listing_began_at = None
        self.worker_page_failures = 0
        self.unsaved_limit = None

    @rule(
        caps=st.sampled_from(CAPS),
        downtime=st.sampled_from([timedelta(0), MINUTE, HOUR, DAY]),
    )
    def restart_worker(self, caps: Caps, downtime: timedelta) -> None:
        """Kill the worker at its stop, and start another that can have other caps."""
        assert self.worker is not None
        if self.ledger.find_blocks(ItemStatus.IN_FLIGHT):
            event("worker killed with an unsettled batch")
        if self.ledger.find_deletes(ItemStatus.IN_FLIGHT):
            event("worker killed with an unsettled delete batch")
        if self.worker_listing is not None and self.worker.stop.is_request(LIST):
            event("worker killed during a listing")
        # The reply to this batch, if there was one, is lost with the worker, which had not saved it.
        for item in self.ledger.find_items(ItemStatus.IN_FLIGHT):
            self.find_any_job(item.job_id).refused_in_a_row.discard(item.did)
        self.worker.kill()
        self.clock.time += downtime
        self.start_worker(caps)

    @rule(count=st.integers(1, 8), troubles=some_troubles)
    def step_worker(self, count: int, troubles: list[Trouble]) -> None:
        """Let the worker run past a few stops of any kind."""
        troubles_left = list(troubles)
        for _ in range(count):
            self.continue_worker(troubles_left, stops_at_statements=True)

    @rule(
        until=st.sampled_from([Until.LEDGER, Until.REQUEST, Until.WRITE, Until.WAIT]),
        troubles=some_troubles,
    )
    def run_worker(self, until: Until, troubles: list[Trouble]) -> None:
        self.run_worker_until(until, list(troubles))

    @rule()
    def run_worker_to_its_next_batch(self) -> None:
        self.run_worker_until(Until.WRITE, [])

    @precondition(lambda self: self.worker.stop.is_request(WRITE))
    @rule(
        # Only a lost reply makes the worker read which of the records still exist.
        answer=some_answers | st.just(Answer.REPLY_LOST),
        unblocked_dids=st.sets(st.sampled_from(ACCOUNTS)),
    )
    def send_batch(self, answer: Answer, unblocked_dids: set[str]) -> None:
        """Let the user unblock some accounts after the worker sent them, but before it knows."""
        self.continue_worker([(WRITE, answer)])
        self.change_blocks(unblocked_dids & set(self.pds.blocks.values()))

    @precondition(lambda self: self.worker.stop.is_request(WRITE))
    @rule(
        until=st.sampled_from([Until.LEDGER, Until.REQUEST]),
        count=st.integers(0, 8),
        troubles=some_troubles,
    )
    def send_batch_that_arrives_late(
        self, until: Until, count: int, troubles: list[Trouble]
    ) -> None:
        """Let a batch arrive only after the worker has given up on it and done other things."""
        self.continue_worker([(WRITE, Answer.REQUEST_HELD)])
        troubles_left = list(troubles)
        for _ in range(count):
            self.run_worker_until(until, troubles_left)
        if self.pds.held_requests:
            self.let_held_request_arrive(0)

    @precondition(
        lambda self: self.ledger.find_items(ItemStatus.IN_FLIGHT) and not self.has_built_too_early
    )
    @rule()
    def build_too_early(self) -> None:
        """Ask for a batch while one is unsettled, which the loop of the worker never does."""
        with pytest.raises(UnsettledBatchError):
            build_next_batch(self.connection, self.caps, SizeLimits(), self.clock)
        self.has_built_too_early = True
        before = self.ledger
        self.observe()
        assert self.ledger == before

    # The server and the time

    @when(lambda self: self.pds.held_requests)
    @rule(index=pick(lambda self: range(len(self.pds.held_requests))))
    def let_held_request_arrive(self, index: int) -> None:
        writes = self.pds.read_writes(self.pds.held_requests[index])
        reply = self.pds.carry_out_held_request(index)
        assert self.worker is not None
        kind = "request" if writes[0].created_at else "delete request"
        if reply.is_success:
            is_reading = self.worker.stop.is_request(READ)
            event(f"held {kind} written {'between two reads' if is_reading else 'later'}")
            self.find_any_job(self.find_sender(writes)).refused_in_a_row.clear()
        else:
            event(f"held {kind} arrived too late")
        self.observe()

    @property
    def awaits_held_request(self) -> bool:
        """Whether a copy of a batch can still succeed.

        The server must answer every copy of a request in the same way, so what it refuses must
        not change now.
        """
        return any(map(self.pds.can_still_be_carried_out, self.pds.held_requests))

    @precondition(lambda self: not self.awaits_held_request)
    @rule(dids=pick(lambda self: REFUSALS - {self.refused_dids}))
    def refuse_records(self, dids: tuple[str, ...]) -> None:
        self.refused_dids = dids
        self.pds.refused_subjects = set(dids)

    @precondition(lambda self: self.has_new_token)
    @rule(is_session_ended=st.booleans())
    def expire_tokens(self, is_session_ended: bool) -> None:
        """Refuse the token of the worker, and with an ended session, every later one too."""
        self.requests_at_expiry = len(self.pds.requests)
        # A request that is under way already has a token of the PDS.
        self.pds.expire_tokens()
        self.oauth_server.expire_access()
        if is_session_ended:
            self.oauth_server.end_all_sessions()

    @precondition(lambda self: self.worker.stop.kind is StopKind.SLEEP and self.needs_sign_in)
    @rule()
    def sign_in_again(self) -> None:
        event("signed in again")
        self.oauth_server.save_session(self.path.parent)

    @precondition(lambda self: self.worker.stop.kind is StopKind.SLEEP)
    @rule(duration=st.sampled_from([MINUTE, HOUR, 6 * HOUR + SECOND, DAY]))
    def let_time_pass(self, duration: timedelta) -> None:
        """Let a sleeping worker sleep for longer than it asked."""
        self.clock.time += duration

    # How commands run

    def make_preview(self, accounts: Sequence[str], target_authors: set[str]) -> Change:
        sources = {
            did: SOURCES[(index + len(self.jobs)) % len(SOURCES)]
            for index, did in enumerate(accounts)
        }
        candidates = Candidates(
            rule="synthetic",
            target_author_dids=frozenset(target_authors),
            posts=tuple(Post(url=url, reason="synthetic") for url in POSTS),
            accounts=tuple(Account(did=did, handle=None, sources=sources[did]) for did in accounts),
        )

        def preview(connection: SteppedConnection, lists: AccountLists, _: datetime) -> None:
            summary = preview_candidates(connection, candidates, lists, self.clock.now())
            self.jobs[summary.job_id] = Job(
                accounts=tuple(accounts),
                sources=sources,
                target_authors=frozenset(target_authors),
                expected_count=summary.accounts_to_block,
            )

        return preview

    def start_job(self, job_id: int) -> int:
        """Begin to start a job with the number of blocks that the user has seen by now."""
        expected_count = self.find_any_job(job_id).expected_count
        revert = self.reverts.get(job_id)

        def start(connection: SteppedConnection, lists: AccountLists, began_at: datetime) -> None:
            now = self.clock.now()
            if revert is None:
                start_job(connection, job_id, lists, now, expected_count=expected_count)
            else:
                start_revert(
                    connection,
                    job_id,
                    lists,
                    now,
                    listing_began_at=began_at,
                    expected_count=expected_count,
                )
                self.note_revert(revert)

        number = self.begin_command("start", job_id, start, revert)
        self.commands[number].expected_count = expected_count
        return number

    def note_revert(self, revert: Revert) -> None:
        """Remember which accounts a revert has taken from which jobs."""
        revert.started_at = revert.listed_at = self.clock.time
        target = self.jobs[revert.target_job_id]
        assert target.start_listing is not None
        may_be_covered = target.find_revertible_accounts(revert.post_url)
        revert.covered_dids = frozenset(
            did
            for did in may_be_covered
            if not self.may_be_unwanted(target, did, target.start_listing.began)
        )
        target.undone_dids |= may_be_covered
        target.maybe_undone_dids |= may_be_covered
        for job in self.jobs.values():
            if revert.includes_shared and job.started_at is not None:
                job.undone_dids |= revert.covered_dids
                job.maybe_undone_dids |= may_be_covered

    def resume_job(self, job_id: int) -> int:
        revert = self.reverts.get(job_id)

        def resume(connection: SteppedConnection, lists: AccountLists, began_at: datetime) -> None:
            if revert is None:
                resume_job(connection, job_id, lists)
            else:
                resume_revert(connection, job_id, lists, listing_began_at=began_at)

        return self.begin_command("resume", job_id, resume, revert)

    def begin_command(
        self, name: str, job_id: int | None, change: Change, revert: Revert | None = None
    ) -> int:
        """Prepare a command that stops before it does anything, and return its number."""
        self.command_count += 1
        command = Command(name, job_id, change, self.path, self.pds, self.clock)
        command.revert = revert
        self.commands[self.command_count] = command
        return self.command_count

    def run_command(self, number: int, until: Until, troubles: Iterable[Trouble]) -> None:
        command = self.commands[number]
        troubles_left = list(troubles)
        while True:
            before = self.ledger
            command.listing = self.resume(command.process, troubles_left, command.listing)
            if command.process.has_ended:
                del self.commands[number]
                self.check_command(command, before)
                # The user takes a moment to read the result.
                self.clock.time += SECOND
                return
            if until.is_reached(command.process.stop):
                return

    # How the worker runs

    def run_worker_until(self, until: Until, troubles_left: list[Trouble]) -> None:
        """Run the worker to a stop of one kind, or until it has nothing to do."""
        assert self.worker is not None
        # Each sleep in a row takes longer, so that a wait of a day has few of them.
        sleep = 5 * SECOND
        for _ in range(MAXIMUM_STOPS):
            if self.worker.stop.kind is StopKind.SLEEP and self.ledger.has_work:
                if self.needs_sign_in:
                    self.sign_in_again()
                self.sleep_longer(sleep)
                sleep *= 2
            elif self.worker.stop.kind in (StopKind.REQUEST, StopKind.TRANSACTION):
                sleep = 5 * SECOND
            self.continue_worker(troubles_left)
            is_idle = self.worker.stop.kind is StopKind.SLEEP and not self.ledger.has_work
            if is_idle or until.is_reached(self.worker.stop):
                return
        pytest.fail("the worker is always busy, but never ends its work")

    def sleep_longer(self, duration: timedelta) -> None:
        """Let time pass, but not past the next moment when a rate limit can end."""
        assert self.clock.time < LAST_TIME, "the worker sleeps, although it has work"
        limit_ends = self.limit_ends | {
            write.time + window for write in self.sent_writes for window in (HOUR, DAY)
        }
        later_ends = [end for end in limit_ends if end > self.clock.time]
        self.clock.time = min([self.clock.time + duration, *later_ends])

    def continue_worker(
        self, troubles_left: list[Trouble], *, stops_at_statements: bool = False
    ) -> None:
        assert self.worker is not None
        before, stop = self.ledger, self.worker.stop
        if stop.kind is not StopKind.STATEMENT:
            self.worker_resumed_at = self.clock.time
        # The worker saves a reply before it does anything else.
        self.saved_limit = self.unsaved_limit or self.saved_limit
        self.unsaved_limit = None
        self.worker_listing = self.resume(
            self.worker, troubles_left, self.worker_listing, stops_at_statements=stops_at_statements
        )
        assert not self.worker.has_ended

        if stop.is_request(LIST):
            reply = self.pds.last_reply
            is_failure = reply is None or not reply.is_success
            self.worker_page_failures = self.worker_page_failures + 1 if is_failure else 0
            if self.worker_page_failures == MAXIMUM_PAGE_FAILURES:
                event("worker gave up a listing")
                self.worker_listing_began_at = None
                self.worker_page_failures = 0
        # Without a sign-in, the worker forgets when it listed the account, so that it does so again.
        if self.ledger.listed_at not in (None, before.listed_at):
            event("worker finished a listing")
            self.check_worker_listing(before)
            self.worker_listing_began_at = None
        if self.worker.stop.is_request(LIST, FOLLOW) and self.worker_listing_began_at is None:
            self.worker_listing_began_at = self.worker_resumed_at
        if self.worker.stop.is_request(WRITE):
            assert self.worker.stop.request is not None
            self.check_write(self.worker.stop.request, before)

    # One step of any process

    def resume(
        self,
        process: Process,
        troubles_left: list[Trouble],
        listing: Listing | None,
        *,
        stops_at_statements: bool = False,
    ) -> Listing | None:
        """Run a process to its next stop. Return what it can know from its latest listing."""
        stop = process.stop
        if stop.request is not None:
            fault = self.make_fault(take_answer(troubles_left, stop.request), stop.request)
            if fault is not None:
                self.pds.fail_next(fault)
        if stop.is_request(LIST, FOLLOW) and stop.is_first_page:
            listing = Listing(began=len(self.scenes) - 1, began_at=self.clock.time)
        if stop.is_request(LIST, BLOCK) and stop.is_first_page:
            assert listing is not None
            assert listing.applied_keys is not None
            listing.gone_keys = listing.applied_keys - self.scene.blocks.keys()

        process.resume(stops_at_statements=stops_at_statements)
        if stop.is_request(WRITE):
            assert stop.request is not None
            self.keys_not_found.clear()
            self.note_reply(self.pds.read_writes(stop.request), self.pds.last_reply)
        if stop.is_request(READ) and self.pds.last_reply is not None:
            assert stop.request is not None
            self.note_look(stop.request.parameters["rkey"], self.pds.last_reply)
        self.observe()

        if process.stop.is_request(LIST, BLOCK):
            assert listing is not None
            if listing.applied_keys is None:
                # The process has saved the keys just now.
                listing.applied_keys = self.ledger.find_keys(ItemStatus.APPLIED)
                listing.unsettled_dids = frozenset(
                    item.did for item in self.ledger.find_blocks(ItemStatus.IN_FLIGHT)
                )
        return listing

    def make_fault(self, answer: Answer, request: ReceivedRequest) -> Fault | httpx.Response | None:
        is_write = request.method == WRITE
        if answer is Answer.REQUEST_HELD and not is_write:
            answer = Answer.REPLY_LOST
        # The server answers every copy of a request in the same way.
        if answer is Answer.REJECTION and is_write and self.awaits_held_request:
            answer = Answer.NORMAL
        if answer is not Answer.NORMAL:
            is_delete = is_write and self.pds.read_writes(request)[0].created_at is None
            kind = " with deletes" if is_delete else ""
            event(f"{answer.name} for {request.method.rpartition('.')[2]}{kind}")
        match answer:
            case Answer.NORMAL:
                return None
            case Answer.REQUEST_LOST:
                return Fault.DROP_REQUEST
            case Answer.REPLY_LOST:
                return Fault.DROP_RESPONSE
            case Answer.REQUEST_HELD:
                return Fault.HOLD_REQUEST
            case Answer.SERVER_ERROR:
                return httpx.Response(500, json={"error": "InternalServerError"})
            case Answer.NAMELESS_ERROR:
                return httpx.Response(403)
            case Answer.RATE_LIMIT:
                limit_end = self.clock.time.replace(microsecond=0) + HOUR / 2
                self.limit_ends.add(limit_end)
                headers = {
                    "RateLimit-Remaining": "0",
                    "RateLimit-Reset": str(int(limit_end.timestamp())),
                }
                return httpx.Response(429, headers=headers, json={"error": "RateLimitExceeded"})
            case Answer.TOKEN_REFUSED:
                return httpx.Response(400, json={"error": "ExpiredToken"})
            case Answer.REJECTION:
                return httpx.Response(400, json={"error": "InvalidRequest"})

    def note_reply(self, writes: tuple[Write, ...], reply: httpx.Response | None) -> None:
        """Remember what the reply to a write told the worker, and what it did on the server."""
        job_id = self.find_sender(writes)
        job = self.find_any_job(job_id)
        is_create = job_id in self.jobs
        is_written = is_create and not self.pds.blocks.keys().isdisjoint(
            write.key for write in writes
        )
        if is_written:
            job.refused_in_a_row.clear()
        if reply is None:
            return
        if read_error_name(reply) in ("ExpiredToken", "InvalidToken"):
            self.sent_writes[-1].is_refused = True
        elif reply.status_code == httpx.codes.BAD_REQUEST and len(writes) == 1:
            job.refused_dids.add(writes[0].did)
            # A late copy of the request can have written the record before this one was refused.
            if not is_written:
                job.refused_in_a_row.add(writes[0].did)
            if not is_create:
                self.reverts[job_id].refused_keys.add(writes[0].key)
        if "RateLimit-Reset" in reply.headers:
            self.unsaved_limit = (
                int(reply.headers["RateLimit-Remaining"]),
                datetime.fromtimestamp(int(reply.headers["RateLimit-Reset"]), UTC),
            )

    def find_sender(self, writes: tuple[Write, ...]) -> int:
        """Return the job that sent a batch."""
        created_at = writes[0].created_at
        if created_at is not None:
            return self.job_ids_by_created_at[created_at]
        return next(sent.job_id for sent in reversed(self.sent_writes) if sent.writes == writes)

    def note_look(self, key: str, reply: httpx.Response) -> None:
        if reply.is_success:
            self.keys_not_found.discard(key)
            self.forget_held_requests({key})
        elif read_error_name(reply) == "RecordNotFound":
            self.keys_not_found.add(key)

    # What must hold after every step

    def look_at_server(self) -> Scene:
        follows = self.pds.read_records(FOLLOW).values()
        return Scene(
            followed=frozenset(record["subject"] for record in follows), blocks=self.pds.blocks
        )

    def observe(self) -> None:
        """Look at the server and the ledger again, and check that they agree."""
        scene = self.look_at_server()
        version = self.read_ledger_version()
        if scene == self.scene and version == self.ledger_version:
            return
        if scene != self.scene:
            self.scenes.append(scene)
        self.ledger_version = version
        before, self.ledger = self.ledger, read_ledger(self.connection)
        self.note_changes(before)
        self.forget_held_requests(self.ledger.find_keys(ItemStatus.APPLIED, ItemStatus.REVERTED))
        self.note_finished_deletes()
        self.check_records()
        self.check_jobs()
        self.check_growth(before)
        self.check_deleted_blocks()

    def read_ledger_version(self) -> tuple[int, int]:
        """Return numbers that change with the ledger, whether this connection writes or not."""
        (version,) = self.connection.execute("PRAGMA data_version").fetchone()
        return version, self.connection.total_changes

    def note_changes(self, before: LedgerView) -> None:
        """Count the changes in the statistics of Hypothesis, to show what the search reaches."""
        for job_id, status in self.ledger.job_statuses.items():
            old_status = before.job_statuses.get(job_id, "new")
            if status != old_status:
                kind = "revert" if job_id in self.reverts else "job"
                event(f"{kind}: {old_status} to {status}")
        for old_item, item in zip(before.items, self.ledger.items, strict=False):
            if item.status is not old_item.status:
                reason = f" ({item.exclusion})" if item.exclusion else ""
                kind = "delete" if item.operation is Operation.DELETE else "item"
                event(f"{kind}: {old_item.status} to {item.status}{reason}")

    def forget_held_requests(self, known_keys: AbstractSet[str]) -> None:
        """Drop the copies of a request that cannot arrive once one of its new records is known."""
        self.pds.held_requests = [
            request
            for request in self.pds.held_requests
            if known_keys.isdisjoint(
                write.key for write in self.pds.read_writes(request) if write.created_at is not None
            )
        ]

    def note_finished_deletes(self) -> None:
        """Count a delete batch as accepted once its records are gone, whoever deleted them."""
        deletes = self.ledger.find_deletes(ItemStatus.IN_FLIGHT)
        if deletes and self.scene.blocks.keys().isdisjoint(item.key for item in deletes):
            self.reverts[deletes[0].job_id].refused_in_a_row.clear()

    def check_records(self) -> None:
        """Compare the live records with the items that own them."""
        live_blocks = self.find_service_blocks()
        assert len(set(live_blocks.values())) == len(live_blocks), "an account is blocked twice"

        owners = self.ledger.find_blocks(ItemStatus.APPLIED, ItemStatus.IN_FLIGHT)
        for key, did in live_blocks.items():
            assert [item.did for item in owners if item.key == key] == [did], "wrong owner"

        applied_keys = self.ledger.find_keys(ItemStatus.APPLIED)
        # The owners of these records lose them only when the result of the batch is known.
        keys_in_doubt = {item.key for item in self.ledger.find_deletes(ItemStatus.IN_FLIGHT)}
        assert applied_keys <= (
            live_blocks.keys() | self.keys_removed_by_hand | (self.pds.deleted_keys & keys_in_doubt)
        )
        assert (applied_keys - keys_in_doubt).isdisjoint(self.keys_not_found)
        for item in self.ledger.find_blocks(ItemStatus.REVERTED):
            assert item.key not in live_blocks
            if item.key not in self.pds.written_dids:
                assert item.did in self.jobs[item.job_id].maybe_undone_dids
        for item in self.ledger.find_deletes(ItemStatus.APPLIED):
            assert item.key not in live_blocks

    def find_service_blocks(self) -> dict[str, str]:
        """Return the live records that the service created."""
        return {key: did for key, did in self.scene.blocks.items() if key in self.pds.written_dids}

    def check_jobs(self) -> None:
        in_flight = self.ledger.find_items(ItemStatus.IN_FLIGHT)
        assert len({item.batch_id for item in in_flight}) <= 1, "two batches are unsettled"
        unsettled_jobs = {item.job_id for item in in_flight}

        for job_id, status in self.ledger.job_statuses.items():
            match status:
                case JobStatus.CANCELLING:
                    assert job_id in unsettled_jobs
                case JobStatus.RUNNING:
                    pass
                case _:
                    assert job_id not in unsettled_jobs
            job = self.find_any_job(job_id)
            if status is JobStatus.COMPLETED:
                assert self.count_pending(job_id) == 0
                assert len(job.refused_in_a_row) < REJECTIONS_THAT_FAIL_A_JOB
                if isinstance(job, Revert):
                    self.check_completed_revert(job)
            if status is JobStatus.FAILED:
                failed_dids = {
                    item.did for item in self.ledger.find_items(ItemStatus.FAILED, job_id=job_id)
                }
                assert len(failed_dids | self.find_lost_dids(job_id)) >= REJECTIONS_THAT_FAIL_A_JOB

    def find_lost_dids(self, job_id: int) -> AbstractSet[str]:
        """Return the accounts that a revert can have taken from a job since it stopped."""
        if job_id in self.jobs:
            return self.jobs[job_id].maybe_undone_dids
        return {item.did for item in self.ledger.find_items(ItemStatus.SKIPPED, job_id=job_id)}

    def check_completed_revert(self, revert: Revert) -> None:
        """Check that a block of a covered account is still there only because it is wanted."""
        assert revert.started_at is not None
        for key, did in self.find_service_blocks().items():
            if did not in revert.covered_dids or key in revert.refused_keys:
                continue
            assert any(
                did in job.accounts
                and job.started_at is not None
                and (job.started_at > revert.started_at or not revert.includes_shared)
                for job_id, job in self.jobs.items()
                if job_id != revert.target_job_id
            ), "a revert left a block that no other job wants"

    def check_growth(self, before: LedgerView) -> None:
        """Check that no started job writes or deletes more blocks than the user confirmed.

        An account returns to a job only if the block that kept it out has been deleted.
        """
        for old_item, item in zip(before.items, self.ledger.items, strict=False):
            final_statuses = {ItemStatus.REVERTED}
            if item.operation is Operation.DELETE:
                final_statuses = {ItemStatus.APPLIED, ItemStatus.SKIPPED}
            if old_item.status in final_statuses:
                assert item == old_item
            is_back = old_item.status is ItemStatus.SKIPPED and item.status is ItemStatus.PENDING
            if is_back and before.job_statuses[item.job_id] is not JobStatus.PREVIEW:
                self.check_returned_account(old_item, before)

    def check_returned_account(self, item: Item, before: LedgerView) -> None:
        """Check that a delete batch has just removed the block for which a job left this out.

        Accepted: if the user has removed every record of the batch, that looks the same. If the
        user has also blocked the account, the job blocks it a second time.
        """
        event("account returned to a job")
        assert item.exclusion == Exclusion.ALREADY_BLOCKED
        assert not self.ledger.find_items(ItemStatus.IN_FLIGHT)
        deletes = before.find_deletes(ItemStatus.IN_FLIGHT)
        [key] = [delete.key for delete in deletes if delete.did == item.did]
        assert key is not None
        batch_keys = {delete.key for delete in deletes}
        if not batch_keys <= self.pds.deleted_keys:
            event("account returned to a job although the user removed the block")
            assert batch_keys <= self.keys_removed_by_hand
        job = self.jobs[item.job_id]
        assert job.classified_at is not None
        assert job.classified_at >= self.batch_built_at, "the job should have received the block"
        job.obstacles.pop(key, None)
        other_keys = {key for key, did in job.obstacles.items() if did == item.did}
        if other_keys:
            event("account returned to a job although the user blocks it too")
            assert other_keys.isdisjoint(self.find_service_blocks())
            job.returned_dids.add(item.did)
            for other_key in other_keys:
                del job.obstacles[other_key]

    def check_deleted_blocks(self) -> None:
        """Check that each job that still wants an account has it back once its block is gone."""
        if self.ledger.find_deletes(ItemStatus.IN_FLIGHT):
            return
        for job in self.jobs.values():
            for key in job.obstacles.keys() & self.pds.deleted_keys:
                did = job.obstacles[key]
                if did not in job.maybe_undone_dids:
                    assert job.start_listing is not None
                    assert self.may_be_excluded(
                        job, did, job.start_listing, self.pds.deleted_keys
                    ), "a revert took a block that another job wants"

    def count_pending(self, job_id: int) -> int:
        return len(self.ledger.find_items(ItemStatus.PENDING, job_id=job_id))

    # What must hold for each request to write a batch

    def check_write(self, request: ReceivedRequest, before: LedgerView) -> None:
        """Check a batch that has just been built, before the server receives it."""
        [job_id] = {item.job_id for item in self.ledger.find_items(ItemStatus.IN_FLIGHT)}
        sent = SentWrite(time=request.time, job_id=job_id, writes=self.pds.read_writes(request))
        is_resend = bool(self.sent_writes) and self.is_resend(sent, before)
        self.check_limits(sent, is_resend=is_resend)
        if is_resend:
            event("delete batch sent again" if sent.is_delete else "batch sent again")
        else:
            self.check_new_batch(sent, before)
            self.batch_built_at = sent.time
        self.sent_writes.append(sent)
        assert self.ledger.request_count == len(self.sent_writes)

    def is_resend(self, sent: SentWrite, before: LedgerView) -> bool:
        """Return whether this is the batch that was not settled yet.

        A block has a new key in each batch, but a new batch can delete the same records again.
        """
        last = self.sent_writes[-1]
        return sent.writes == last.writes and bool(before.find_items(ItemStatus.IN_FLIGHT))

    def check_limits(self, sent: SentWrite, *, is_resend: bool) -> None:
        for window, cap in ((HOUR, self.caps.hourly), (DAY, self.caps.daily)):
            other_points = sum(
                write.points
                for write in self.sent_writes
                if write.time > sent.time - window and not write.is_refused
            )
            if is_resend and sent.points > cap:
                event("batch sent again that is larger than a cap")
                assert other_points == 0
            else:
                assert other_points + sent.points <= cap, "a rolling window exceeds a cap"
        if self.saved_limit is not None:
            points_left, reset_time = self.saved_limit
            assert sent.points <= points_left or sent.time >= reset_time

    def check_new_batch(self, sent: SentWrite, before: LedgerView) -> None:
        job = self.find_any_job(sent.job_id)
        assert sent.job_id == before.find_shortest_job()
        assert not job.is_cancelled
        assert len(job.refused_in_a_row) < REJECTIONS_THAT_FAIL_A_JOB
        assert len(sent.keys) == len(sent.writes)
        if isinstance(job, Revert):
            self.check_deletes(sent, job, before)
        else:
            self.check_creates(sent, self.jobs[sent.job_id])

    def check_creates(self, sent: SentWrite, job: Job) -> None:
        old_keys = {key for old in self.sent_writes for key in old.keys}
        keys = [write.key for write in sent.writes]
        assert keys == sorted(keys)
        assert not old_keys or min(keys) > max(old_keys)

        [created_at] = {write.created_at for write in sent.writes}
        assert created_at is not None
        assert self.job_ids_by_created_at[created_at] == sent.job_id
        assert job.last_listing is not None
        assert job.listed_at is not None
        assert sent.time - job.listed_at < LONGEST_LISTING_AGE
        for write in sent.writes:
            assert write.did in job.accounts
            assert write.did not in job.undone_dids, "a reverted job blocks an account"
            assert write.did not in job.obstacles.values(), (
                "a job blocks an account that it had left out"
            )
            assert not self.is_excluded(job, write.did, job.last_listing.began)

    def check_deletes(self, sent: SentWrite, revert: Revert, before: LedgerView) -> None:
        assert revert.listed_at is not None
        assert sent.time - revert.listed_at < LONGEST_LISTING_AGE
        assert sent.keys.isdisjoint(before.find_keys(ItemStatus.REVERTED)), "known to be gone"
        covered_dids = self.jobs[revert.target_job_id].find_revertible_accounts(revert.post_url)
        for write in sent.writes:
            assert write.did in covered_dids
            for job in self.jobs.values():
                if write.key in job.obstacles and write.did not in job.maybe_undone_dids:
                    assert job.start_listing is not None
                    assert self.may_be_unwanted(job, write.did, job.start_listing.began), (
                        "another job still wants this block"
                    )

    # What must hold after a listing

    def is_excluded(self, job: Job, did: str, began: int) -> bool:
        """Return whether a listing since that moment must have left an account out."""
        return self.is_unwanted(job, did, began) or (
            did not in job.returned_dids and did in self.find_lasting_blocks(began).values()
        )

    def find_lasting_blocks(self, began: int) -> dict[str, str]:
        """Return the records that existed all the time since a moment, whoever made them."""
        return {
            key: did
            for key, did in self.scenes[began].blocks.items()
            if all(key in scene.blocks for scene in self.scenes[began:])
        }

    def is_unwanted(self, job: Job, did: str, began: int) -> bool:
        """Return whether there is a reason to leave an account out, other than a block."""
        choice = job.choices.get(did)
        if choice is Choice.DESELECTED or did == OWNER:
            return True
        return choice is not Choice.SELECTED and (
            did in job.target_authors or all(did in scene.followed for scene in self.scenes[began:])
        )

    def may_be_unwanted(self, job: Job, did: str, began: int) -> bool:
        """Return whether there can have been a reason to leave an account out, except a block."""
        choice = job.choices.get(did)
        if choice is Choice.DESELECTED or did == OWNER:
            return True
        return choice is not Choice.SELECTED and (
            did in job.target_authors or any(did in scene.followed for scene in self.scenes[began:])
        )

    def may_be_excluded(
        self, job: Job, did: str, listing: Listing, removed_keys: AbstractSet[str]
    ) -> bool:
        """Return whether a listing can have left an account out.

        The records with the removed keys do not count, even if the listing has them.
        """
        return (
            self.may_be_unwanted(job, did, listing.began)
            or any(
                subject == did and key not in removed_keys
                for scene in self.scenes[listing.began :]
                for key, subject in scene.blocks.items()
            )
            # The user removed the record before its batch was settled, so no listing showed
            # that it is gone.
            or did in listing.unsettled_dids
        )

    def check_classification(
        self, job_id: int, listing: Listing, reconsidered_dids: Iterable[str]
    ) -> None:
        """Check whom a job leaves out, after a listing of which it has just heard."""
        job = self.jobs[job_id]
        applied_dids = {item.did for item in self.ledger.find_blocks(ItemStatus.APPLIED)}
        reverted_keys = self.ledger.find_keys(ItemStatus.REVERTED)
        for item in self.ledger.items:
            if item.job_id != job_id:
                continue
            if item.status is ItemStatus.PENDING:
                assert not self.is_excluded(job, item.did, listing.began)
                assert item.did not in applied_dids
            if item.exclusion == Exclusion.ALREADY_BLOCKED:
                assert not self.is_unwanted(job, item.did, listing.began)
            if item.did in reconsidered_dids and item.status is ItemStatus.SKIPPED:
                assert self.may_be_excluded(job, item.did, listing, reverted_keys)

    def check_removed_blocks(self, listing: Listing) -> None:
        """Check that a complete listing has shown which records the user had removed."""
        assert listing.gone_keys.isdisjoint(self.ledger.find_keys(ItemStatus.APPLIED))

    def check_worker_listing(self, before: LedgerView) -> None:
        listing, began_at = self.worker_listing, self.worker_listing_began_at
        assert listing is not None
        assert began_at is not None
        self.check_removed_blocks(listing)
        for revert in self.reverts.values():
            if revert.listed_at is not None:
                revert.listed_at = max(revert.listed_at, began_at)
        covered_jobs = self.check_exclusions(listing, began_at, before)
        for job_id, job in self.jobs.items():
            if job_id in covered_jobs:
                job.use_worker_listing(listing, began_at)
            elif job.start_listing is not None:
                self.check_classification(job_id, job.start_listing, ())

    def check_exclusions(
        self, listing: Listing, began_at: datetime, before: LedgerView
    ) -> list[int]:
        """Check whom the started block jobs leave out now, and return those that it covers."""
        covered_jobs = []
        for job_id, job in self.jobs.items():
            if job.started_at is None:
                continue
            pending_dids = {
                item.did for item in before.find_items(ItemStatus.PENDING, job_id=job_id)
            }
            if job.started_at < began_at:
                job.returned_dids -= pending_dids
                self.check_classification(job_id, listing, pending_dids)
                self.note_obstacles(job_id, listing, before)
                covered_jobs.append(job_id)
            else:
                event("a job started during a listing for all jobs")
                assert job.start_listing is not None
                # The job has a newer listing of its own, which the user has confirmed.
                for item in self.ledger.find_items(ItemStatus.SKIPPED, job_id=job_id):
                    assert item.did not in pending_dids or self.may_be_excluded(
                        job, item.did, job.start_listing, self.ledger.find_keys(ItemStatus.REVERTED)
                    ), "an old listing changed a new job"
        return covered_jobs

    def note_obstacles(self, job_id: int, listing: Listing, before: LedgerView) -> None:
        """Remember which records a listing must have shown for the open accounts of a job.

        An account that the server refused stays failed, even if the user has blocked it.
        """
        open_dids = {
            item.did
            for item in before.find_items(ItemStatus.PENDING, ItemStatus.SKIPPED, job_id=job_id)
            if item.exclusion in (None, Exclusion.ALREADY_BLOCKED)
        }
        job = self.jobs[job_id]
        for key, did in self.find_lasting_blocks(listing.began).items():
            if did in open_dids:
                job.obstacles[key] = did
        job.classified_at = self.clock.time

    # What must hold after a command

    def check_command(self, command: Command, before: LedgerView) -> None:
        if isinstance(command.error, XrpcError):
            event("command gave up a listing")
            return
        assert command.listing is not None
        self.check_removed_blocks(command.listing)
        if command.revert is not None:
            self.check_revert_command(command, command.revert, before)
            return
        match command.name:
            case "preview":
                self.check_preview(command.listing)
            case "start":
                self.check_start(command, command.listing, before)
            case "resume":
                self.check_resume(command, command.listing, before)

    def check_preview(self, listing: Listing) -> None:
        job_id = max(self.jobs)
        assert self.ledger.job_statuses[job_id] is JobStatus.PREVIEW
        assert self.count_pending(job_id) == self.jobs[job_id].expected_count
        self.check_classification(job_id, listing, self.jobs[job_id].accounts)

    def check_start(self, command: Command, listing: Listing, before: LedgerView) -> None:
        assert command.job_id is not None
        job_id, job = command.job_id, self.jobs[command.job_id]
        if before.job_statuses[job_id] is not JobStatus.PREVIEW:
            event("start refused")
            assert isinstance(command.error, JobStateError)
            return
        self.check_classification(job_id, listing, job.accounts)
        if isinstance(command.error, UnexpectedCountError):
            event("start with an unexpected count")
            job.expected_count = self.count_pending(job_id)
            assert job.expected_count != command.expected_count
            assert self.ledger.job_statuses[job_id] is JobStatus.PREVIEW
            return
        assert command.error is None
        assert self.ledger.job_statuses[job_id] is JobStatus.QUEUED
        assert self.count_pending(job_id) == command.expected_count
        job.start_listing = listing
        job.started_at = self.clock.time
        job.unwanted_dids = frozenset(
            did for did in job.accounts if self.is_unwanted(job, did, listing.began)
        )
        job.use_command_listing(listing, self.clock.time)
        self.note_obstacles(job_id, listing, before)
        (created_at,) = self.connection.execute(
            "SELECT record_created_at FROM jobs WHERE id = ?", (job_id,)
        ).fetchone()
        assert created_at not in self.job_ids_by_created_at
        self.job_ids_by_created_at[created_at] = job_id

    def check_resume(self, command: Command, listing: Listing, before: LedgerView) -> None:
        assert command.job_id is not None
        job_id, job = command.job_id, self.jobs[command.job_id]
        old_status = before.job_statuses[job_id]
        is_stopped = old_status in (JobStatus.CANCELLED, JobStatus.FAILED)
        if not is_stopped or self.has_active_revert(job_id, before):
            event("resume refused" + (" because of a revert" if is_stopped else ""))
            assert isinstance(command.error, JobStateError)
            return
        event(f"resumed a {old_status} job")
        assert command.error is None
        assert self.ledger.job_statuses[job_id] is JobStatus.QUEUED
        items_left = before.find_items(ItemStatus.PENDING, ItemStatus.FAILED, job_id=job_id)
        reconsidered_dids = {item.did for item in items_left}
        job.returned_dids -= reconsidered_dids
        self.check_classification(job_id, listing, reconsidered_dids)
        assert not self.ledger.find_items(ItemStatus.FAILED, job_id=job_id)
        job.use_command_listing(listing, self.clock.time)
        self.note_obstacles(job_id, listing, before)
        job.is_cancelled = False
        job.refused_in_a_row.clear()

    def has_active_revert(self, job_id: int, ledger: LedgerView) -> bool:
        active = (JobStatus.QUEUED, JobStatus.RUNNING, JobStatus.CANCELLING)
        return any(
            revert.target_job_id == job_id and ledger.job_statuses[revert_id] in active
            for revert_id, revert in self.reverts.items()
            # The revert that a command has just previewed is not in the older ledger.
            if revert_id in ledger.job_statuses
        )

    def check_revert_command(self, command: Command, revert: Revert, before: LedgerView) -> None:
        allowed = {
            "start": (JobStatus.PREVIEW,),
            "resume": (JobStatus.CANCELLED, JobStatus.FAILED),
        }
        if command.name != "preview":
            assert command.job_id is not None
            if before.job_statuses[command.job_id] not in allowed[command.name]:
                event(f"{command.name} of a revert refused")
                assert isinstance(command.error, JobStateError)
                return

        target_status = before.job_statuses[revert.target_job_id]
        is_stopped = target_status in (JobStatus.COMPLETED, JobStatus.CANCELLED, JobStatus.FAILED)
        if not is_stopped or self.has_active_revert(revert.target_job_id, before):
            event(f"{command.name} of a revert refused because of its target")
            assert isinstance(command.error, JobStateError)
            return
        if isinstance(command.error, JobStateError):
            event(f"{command.name} of a revert refused because of a block in flight")
            assert revert.includes_shared
            assert command.name != "resume"
            covered_dids = self.jobs[revert.target_job_id].find_revertible_accounts(revert.post_url)
            in_flight = before.find_blocks(ItemStatus.IN_FLIGHT)
            assert not covered_dids.isdisjoint(item.did for item in in_flight)
            return

        match command.name:
            case "preview":
                assert command.error is None
                assert self.ledger.items == before.items
            case "start":
                self.check_revert_start(command, revert, before)
            case "resume":
                self.check_revert_resume(command, revert, before)

    def check_revert_start(self, command: Command, revert: Revert, before: LedgerView) -> None:
        assert command.job_id is not None
        assert command.listing is not None
        self.check_exclusions(command.listing, command.began_at, before)
        status = self.ledger.job_statuses[command.job_id]
        if isinstance(command.error, UnexpectedCountError):
            event("start of a revert with an unexpected count")
            assert status is JobStatus.PREVIEW
            assert len(self.ledger.items) == len(before.items)
            self.check_touched_items(frozenset(), before)
            return

        assert command.error is None
        assert status is JobStatus.QUEUED
        event(
            f"reverted {'one post' if revert.post_url else 'a job'}"
            f"{' with shared blocks' if revert.includes_shared else ''}"
        )
        assert len(self.ledger.items) - len(before.items) == command.expected_count
        assert not revert.includes_shared or revert.covered_dids.isdisjoint(
            item.did for item in before.find_blocks(ItemStatus.IN_FLIGHT)
        )
        may_be_covered = self.jobs[revert.target_job_id].find_revertible_accounts(revert.post_url)
        self.check_touched_items(may_be_covered, before)

    def check_touched_items(self, may_be_covered: AbstractSet[str], before: LedgerView) -> None:
        """Check that a revert changed only its accounts, apart from what its listing showed."""
        for old_item, item in zip(before.items, self.ledger.items, strict=False):
            is_exclusion = item.operation is Operation.CREATE and item.status is ItemStatus.SKIPPED
            assert item == old_item or is_exclusion or item.did in may_be_covered
        for item in self.ledger.items[len(before.items) :]:
            assert item.operation is Operation.DELETE
            assert item.did in may_be_covered

    def check_revert_resume(self, command: Command, revert: Revert, before: LedgerView) -> None:
        assert command.job_id is not None
        assert command.error is None
        event(f"resumed a {before.job_statuses[command.job_id]} revert")
        assert command.listing is not None
        self.check_exclusions(command.listing, command.began_at, before)
        assert self.ledger.job_statuses[command.job_id] is JobStatus.QUEUED
        assert not self.ledger.find_items(ItemStatus.FAILED, job_id=command.job_id)
        revert.listed_at = self.clock.time
        revert.is_cancelled = False
        revert.refused_in_a_row.clear()
        # It tries these deletes again.
        revert.refused_keys.clear()

    # What must hold at the end

    def finish_all_work(self) -> None:
        """Let every process finish without another problem."""
        for number in sorted(self.commands):
            self.run_command(number, Until.END, [])
        self.run_worker_until(Until.END, [])

    def check_the_end(self) -> None:
        assert not self.ledger.find_items(ItemStatus.IN_FLIGHT)
        for job_id, status in self.ledger.job_statuses.items():
            if status is JobStatus.COMPLETED and job_id in self.jobs:
                for did in self.jobs[job_id].accounts:
                    self.check_result(job_id, did)

        repository = Repository(self.pds.make_client(), self.pds.origin, self.pds.did)
        reconcile_ledger(self.connection, repository, give_up)
        self.observe()
        assert self.ledger.find_keys(ItemStatus.APPLIED) == self.find_service_blocks().keys()

    def check_result(self, job_id: int, did: str) -> None:
        """Check that a completed job has blocked an account, or had a reason not to."""
        job = self.jobs[job_id]
        if did in self.scene.blocks.values() or did in job.maybe_undone_dids:
            return
        [item] = [item for item in self.ledger.items if (item.job_id, item.did) == (job_id, did)]
        if item.status is ItemStatus.FAILED:
            assert did in job.refused_dids
            return
        # Another block at any time since the start means that the user has removed it.
        assert job.start_listing is not None
        assert self.may_be_excluded(job, did, job.start_listing, self.pds.deleted_keys)


class Reverts(BlockJobs):
    """The same, with a user who also reverts jobs, and who reverts every job in the end."""

    def __init__(self) -> None:
        super().__init__()
        self.kept_dids: tuple[str, ...] = ()
        self.reverts_newest_first = False
        self.reverts_at_once = False

    def find_revertible_jobs(self) -> list[int]:
        stopped_jobs = self.find_jobs(JobStatus.COMPLETED, JobStatus.CANCELLED, JobStatus.FAILED)
        return [
            job_id
            for job_id in stopped_jobs
            if job_id in self.jobs
            and self.jobs[job_id].started_at is not None
            and not self.has_active_revert(job_id, self.ledger)
        ]

    def find_started_jobs(self) -> list[int]:
        return [job_id for job_id, job in self.jobs.items() if job.started_at is not None]

    @property
    def has_room_for_a_revert(self) -> bool:
        previews = [
            command
            for command in self.commands.values()
            if command.name == "preview" and command.revert is not None
        ]
        reverts = [
            revert
            for job_id, revert in self.reverts.items()
            if revert.started_at or self.ledger.job_statuses[job_id] is JobStatus.PREVIEW
        ]
        return len(reverts) + len(previews) < MAXIMUM_REVERTS

    @initialize(
        caps=st.sampled_from(CAPS),
        jobs=st.lists(some_accounts, min_size=1, max_size=2),
        kept_dids=st.sampled_from(sorted(REFUSALS)),
        are_finished=st.booleans(),
        reverts_newest_first=st.booleans(),
        reverts_at_once=st.booleans(),
    )
    def begin(
        self,
        caps: Caps,
        jobs: list[list[str]],
        kept_dids: tuple[str, ...],
        are_finished: bool,
        reverts_newest_first: bool,
        reverts_at_once: bool,
    ) -> None:
        self.reverts_newest_first = reverts_newest_first
        self.reverts_at_once = reverts_at_once
        self.keep_records(kept_dids)
        self.start_worker(caps)
        for accounts in jobs:
            self.add_job(accounts, set(), is_started=True)
        if are_finished:
            self.run_worker_until(Until.END, [])

    @precondition(lambda self: self.has_room_for_a_revert)
    @when(find_revertible_jobs)
    @rule(
        job_id=pick(find_revertible_jobs),
        post_url=some_posts,
        includes_shared=st.booleans(),
        is_started=st.booleans() | st.just(True),
    )
    def revert_job(
        self, job_id: int, post_url: str | None, includes_shared: bool, is_started: bool
    ) -> None:
        """Preview a revert, and start it if the user wants so, while nothing else happens."""
        revert_id = self.add_revert(job_id, post_url, includes_shared=includes_shared)
        if is_started and revert_id is not None:
            self.run_command(self.start_job(revert_id), Until.END, [])

    @precondition(lambda self: self.has_room_for_a_revert and self.has_room_for_a_job)
    @when(find_revertible_jobs)
    @rule(job_id=pick(find_revertible_jobs), accounts=some_accounts)
    def revert_job_with_old_listing(self, job_id: int, accounts: list[str]) -> None:
        """Let the user unfollow everyone and start a job after a revert has listed the account."""
        revert_id = self.add_revert(job_id, None, includes_shared=False)
        if revert_id is not None:
            number = self.start_job(revert_id)
            self.run_command(number, Until.LEDGER, [])
            self.change_follows(set(self.scene.followed))
            self.add_job(accounts, set(), is_started=True)
            self.run_command(number, Until.END, [])

    @precondition(lambda self: self.has_room_for_a_revert)
    @when(find_revertible_jobs)
    @rule(
        job_id=pick(find_revertible_jobs),
        post_url=some_posts,
        includes_shared=st.booleans(),
        answer=some_answers,
        unblocked_dids=st.sets(st.sampled_from(ACCOUNTS)),
        accounts=st.none() | some_accounts,
        is_reverted=st.booleans(),
    )
    def revert_job_with_trouble(
        self,
        job_id: int,
        post_url: str | None,
        includes_shared: bool,
        answer: Answer,
        unblocked_dids: set[str],
        accounts: list[str] | None,
        is_reverted: bool,
    ) -> None:
        """Revert a job, and let something go wrong with the next batch if it has deletes."""
        self.revert_job(job_id, post_url, includes_shared=includes_shared, is_started=True)
        self.run_worker_until(Until.WRITE, [])
        if self.is_sending_deletes:
            self.send_deletes(answer, unblocked_dids, accounts, is_reverted)

    @precondition(lambda self: self.has_room_for_a_revert)
    @when(find_revertible_jobs)
    @rule(
        job_id=pick(find_revertible_jobs),
        includes_shared=st.booleans(),
        until=st.sampled_from([Until.LEDGER, Until.REQUEST]),
        count=st.integers(1, 8),
        later_answer=some_answers,
    )
    def revert_job_late(
        self, job_id: int, includes_shared: bool, until: Until, count: int, later_answer: Answer
    ) -> None:
        """Revert a job, and let its first batch arrive only after the worker did other things."""
        self.revert_job(job_id, None, includes_shared=includes_shared, is_started=True)
        self.run_worker_until(Until.WRITE, [])
        if self.is_sending_deletes:
            self.send_batch_that_arrives_late(until, count, [(WRITE, later_answer)])

    @precondition(lambda self: self.has_room_for_a_revert and self.can_begin_a_command)
    @when(find_started_jobs)
    @rule(
        job_id=pick(find_started_jobs),
        post_url=some_posts,
        includes_shared=st.booleans(),
        until=some_command_stops,
    )
    def begin_revert_preview(
        self, job_id: int, post_url: str | None, includes_shared: bool, until: Until
    ) -> None:
        number = self.begin_revert(job_id, post_url, includes_shared=includes_shared)
        self.run_command(number, until, [])

    @property
    def is_sending_deletes(self) -> bool:
        assert self.worker is not None
        return self.worker.stop.is_request(WRITE) and bool(
            self.ledger.find_deletes(ItemStatus.IN_FLIGHT)
        )

    @precondition(lambda self: self.is_sending_deletes)
    @rule(
        answer=some_answers | st.just(Answer.REPLY_LOST),
        unblocked_dids=st.sets(st.sampled_from(ACCOUNTS)),
        accounts=st.none() | some_accounts,
        is_reverted=st.booleans(),
    )
    def send_deletes(
        self,
        answer: Answer,
        unblocked_dids: set[str],
        accounts: list[str] | None,
        is_reverted: bool,
    ) -> None:
        """Let the user act after the worker sent the deletes, but before it knows the result.

        The user can unblock accounts, start a job, and revert another one.
        """
        self.send_batch(answer, unblocked_dids)
        if accounts is not None and self.has_room_for_a_job:
            self.add_job(accounts, set(), is_started=True)
        revertible_jobs = self.find_revertible_jobs()
        if is_reverted and revertible_jobs and self.has_room_for_a_revert:
            self.revert_job(revertible_jobs[0], None, includes_shared=False, is_started=True)

    @precondition(lambda self: not self.awaits_held_request)
    @rule(dids=pick(lambda self: REFUSALS - {self.kept_dids}))
    def keep_records(self, dids: tuple[str, ...]) -> None:
        """Let the server refuse to delete the blocks of these accounts, and only of these."""
        self.kept_dids = dids
        self.pds.kept_subjects = set(dids)

    def add_revert(self, job_id: int, post_url: str | None, *, includes_shared: bool) -> int | None:
        """Return the ID of a new revert, or None if a shared block is in flight."""
        known_reverts = set(self.reverts)
        number = self.begin_revert(job_id, post_url, includes_shared=includes_shared)
        self.run_command(number, Until.END, [])
        return max(set(self.reverts) - known_reverts, default=None)

    def begin_revert(self, job_id: int, post_url: str | None, *, includes_shared: bool) -> int:
        revert = Revert(target_job_id=job_id, post_url=post_url, includes_shared=includes_shared)

        def preview(connection: SteppedConnection, lists: AccountLists, began_at: datetime) -> None:
            summary = preview_revert(
                connection,
                job_id,
                lists,
                self.clock.now(),
                listing_began_at=began_at,
                post_url=post_url,
                include_overlapping=includes_shared,
            )
            revert.expected_count = summary.records_to_delete
            self.reverts[summary.job_id] = revert

        return self.begin_command("preview", job_id, preview, revert)

    def check_the_end(self) -> None:
        super().check_the_end()
        self.revert_every_job()
        self.check_that_nothing_is_blocked()
        # A reverted job has nothing left to do.
        for job_id in self.find_resumable_jobs():
            if job_id in self.jobs:
                self.run_command(self.resume_job(job_id), Until.END, [])
        self.run_worker_until(Until.END, [])
        self.check_that_nothing_is_blocked()

    def check_that_nothing_is_blocked(self) -> None:
        """Check that the service has left only records that the server refuses to delete."""
        refused_keys = {key for revert in self.reverts.values() for key in revert.refused_keys}
        assert self.find_service_blocks().keys() <= refused_keys, "a reverted job left a block"

    def revert_every_job(self) -> None:
        """Finish the reverts that stopped, and revert the jobs that were never fully reverted.

        Reverting a job again would hide a block that it has received since the first time.
        """
        reverted_jobs = set()
        for revert_id, revert in list(self.reverts.items()):
            if revert.started_at is None or revert.post_url is not None:
                continue
            reverted_jobs.add(revert.target_job_id)
            if revert_id in self.find_resumable_jobs():
                self.run_command(self.resume_job(revert_id), Until.END, [])
                self.run_worker_until(Until.END, [])

        jobs_left = [job_id for job_id in self.find_started_jobs() if job_id not in reverted_jobs]
        for job_id in sorted(jobs_left, reverse=self.reverts_newest_first):
            self.revert_job(job_id, None, includes_shared=False, is_started=True)
            if not self.reverts_at_once:
                self.run_worker_until(Until.END, [])
        self.run_worker_until(Until.END, [])


for machine in (BlockJobs, Reverts):
    machine.TestCase.settings = settings(
        max_examples=int(os.environ.get("STATE_MACHINE_EXAMPLES", "300")),
        stateful_step_count=50,
        deadline=None,
        suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large],
    )
TestBlockJobs = BlockJobs.TestCase
TestReverts = Reverts.TestCase
