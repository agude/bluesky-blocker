"""Tests for sending batches and recording their results."""

import sqlite3
from collections.abc import Callable, Iterator, Mapping
from contextlib import closing
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from itertools import pairwise
from pathlib import Path
from typing import Any

import httpx
import pytest
from fake_clock import FakeClock
from fake_pds import BLOCK, FakePds, Fault, ReceivedRequest, give_up

from bluesky_blocker.account_lists import reconcile_ledger
from bluesky_blocker.batches import (
    Batch,
    JobCompleted,
    NothingToDo,
    SizeLimits,
    UnsettledBatchError,
    Wait,
    build_next_batch,
)
from bluesky_blocker.clock import to_microseconds
from bluesky_blocker.config import (
    DEFAULT_DAILY_CAP,
    DEFAULT_HOURLY_CAP,
    POINTS_PER_CREATE,
    POINTS_PER_DELETE,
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
from bluesky_blocker.ledger import BatchOutcome, bind_owner, open_ledger
from bluesky_blocker.limits import Caps
from bluesky_blocker.repository import BlockCreate, BlockDelete, Repository
from bluesky_blocker.reverts import preview_revert, resume_revert, start_revert
from bluesky_blocker.session import Session
from bluesky_blocker.settlement import (
    Action,
    LateRequestPossible,
    ResendNeeded,
    Settled,
    Settlement,
    StaleBatchError,
    Unsettled,
    build_resend,
    choose_action,
    find_existing_records,
    load_unsettled_batch,
    send_batch,
    settle_batch,
    settle_from_records,
)
from bluesky_blocker.xrpc import XrpcError

NOW = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
SECOND = timedelta(seconds=1)
MINUTE = timedelta(minutes=1)
HOUR = timedelta(hours=1)
DAY = timedelta(hours=24)

ALICE = "did:plc:alice"
BOB = "did:plc:bob"
CAROL = "did:plc:carol"
DAVE = "did:web:dave.example"

READ = "com.atproto.repo.getRecord"
WRITE = "com.atproto.repo.applyWrites"
SIGN_IN = "com.atproto.server.createSession"

DEFAULT_CAPS = Caps(hourly=DEFAULT_HOURLY_CAP, daily=DEFAULT_DAILY_CAP)
TWO_BLOCKS = 2 * POINTS_PER_CREATE

# How a settled batch ended.
APPLIED = Settled(outcome=BatchOutcome.APPLIED)
RATE_LIMITED = Settled(outcome=BatchOutcome.RATE_LIMITED)
REJECTED = Settled(outcome=BatchOutcome.REJECTED)
# The user removed some of the records of a delete batch, so the server did not carry it out.
NOT_CARRIED_OUT = Settled(outcome=None)

NO_LISTS = AccountLists(followed_dids=frozenset(), block_records={})

# More steps than any batch or job in these tests needs.
MAXIMUM_STEPS = 50


class Worker:
    """A worker that has just started and signed in. It sleeps as long as each result asks."""

    def __init__(self, ledger: sqlite3.Connection, pds: FakePds, clock: FakeClock) -> None:
        client = pds.make_client()
        self.ledger = ledger
        self.clock = clock
        self.repository = Repository(client, pds.origin, pds.did)
        self.session = Session(
            client, clock, pds=pds.origin, did=pds.did, app_password=pds.app_password
        )
        self.size_limits = SizeLimits()
        self.session.get_access_token()

    def run(self) -> None:
        """Send batches until there is nothing left to do."""
        for _ in range(MAXIMUM_STEPS):
            match build_next_batch(self.ledger, DEFAULT_CAPS, self.size_limits, self.clock):
                case Batch() as batch:
                    self.finish(batch)
                case Wait(until=until):
                    self.clock.time = until
                case NothingToDo():
                    return
        pytest.fail("the jobs never ended")

    def build(self) -> Batch:
        batch = build_next_batch(self.ledger, DEFAULT_CAPS, self.size_limits, self.clock)
        assert isinstance(batch, Batch)
        return batch

    def attempt(self, batch: Batch, caps: Caps = DEFAULT_CAPS) -> Settlement:
        """Send a batch once, and record the result."""
        reply = send_batch(self.repository, self.session, batch, self.session.get_access_token())
        return settle_batch(self.ledger, batch, reply, caps, self.clock)

    def recover(self, batch: Batch, caps: Caps = DEFAULT_CAPS) -> Settlement:
        """Read the records of a batch, and settle it by those that exist."""
        existing_keys = find_existing_records(self.repository, batch)
        return settle_from_records(self.ledger, batch, existing_keys, caps, self.clock)

    def give_up(self, batch: Batch) -> Settlement:
        """Do the same when the batch may not be sent again."""
        existing_keys = find_existing_records(self.repository, batch)
        return settle_from_records(
            self.ledger, batch, existing_keys, DEFAULT_CAPS, self.clock, may_resend=False
        )

    def finish(self, batch: Batch) -> Settlement:
        """Send a new batch, and do whatever each result asks until the batch is settled."""
        return self._settle(batch, self.attempt(batch))

    def finish_after_restart(self) -> Settlement:
        """Do the same for the batch that the ledger has in flight."""
        batch = load_unsettled_batch(self.ledger)
        assert batch is not None
        return self._settle(batch, self.recover(batch))

    def _settle(self, batch: Batch, settlement: Settlement) -> Settlement:
        for _ in range(MAXIMUM_STEPS):
            match settlement:
                case Settled():
                    self.size_limits.record(batch, settlement.outcome)
                    return settlement
                case Unsettled():
                    settlement = self.recover(batch)
                case ResendNeeded():
                    self.clock.time = max(self.clock.time, settlement.wait_until)
                    self.session.get_access_token()
                    batch = self.build_resend(batch)
                    settlement = self.attempt(batch)
        pytest.fail("the batch was never settled")

    def build_resend(self, batch: Batch) -> Batch:
        resend = build_resend(self.ledger, batch, DEFAULT_CAPS, self.clock)
        assert isinstance(resend, Batch)
        return resend


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock(NOW)


@pytest.fixture
def pds(clock: FakeClock) -> FakePds:
    return FakePds(clock)


@pytest.fixture
def limited_pds(clock: FakeClock) -> FakePds:
    """Return a PDS whose user has just used every point of this hour in an app."""
    pds = FakePds(clock, hourly_limit=TWO_BLOCKS)
    writes = [
        BlockCreate(key=key, subject_did=did, created_at="2026-01-02T03:04:05.000Z")
        for key, did in {"3aaaaaaaaaaaa": CAROL, "3bbbbbbbbbbbb": DAVE}.items()
    ]
    Repository(pds.make_client(), pds.origin, pds.did).apply_writes(writes, pds.issue_token())
    return pds


@pytest.fixture
def ledger(tmp_path: Path) -> Iterator[sqlite3.Connection]:
    with closing(open_ledger(tmp_path / "state.db", NOW)) as connection:
        bind_owner(connection, FakePds.did)
        yield connection


@pytest.fixture
def worker(ledger: sqlite3.Connection, pds: FakePds, clock: FakeClock) -> Worker:
    return Worker(ledger, pds, clock)


def start(ledger: sqlite3.Connection, *dids: str) -> int:
    """Start a job that blocks these accounts, and return its ID."""
    accounts = [NamedAccount(did=did) for did in dids]
    summary = preview_accounts(ledger, accounts, NO_LISTS, NOW)
    start_job(ledger, summary.job_id, NO_LISTS, NOW, expected_count=summary.accounts_to_block)
    return summary.job_id


def block(worker: Worker, *dids: str) -> int:
    """Complete a job that blocks these accounts, and return its ID."""
    job_id = start(worker.ledger, *dids)
    worker.run()
    return job_id


def revert(ledger: sqlite3.Connection, target_job: int) -> int:
    """Start a job that deletes the blocks of another job, and return its ID."""
    summary = preview_revert(ledger, target_job, NO_LISTS, NOW, listing_began_at=NOW)
    start_revert(
        ledger,
        summary.job_id,
        NO_LISTS,
        NOW,
        listing_began_at=NOW,
        expected_count=summary.records_to_delete,
    )
    return summary.job_id


def refuse_tokens(pds: FakePds, write_count: int) -> None:
    """Expire the whole session just before each of the next writes arrives."""
    refusals_left = write_count

    def expire_session(request: ReceivedRequest) -> None:
        nonlocal refusals_left
        if request.method == WRITE and refusals_left > 0:
            refusals_left -= 1
            pds.expire_tokens()
            pds.expire_refresh_tokens()

    pds.before_request = expire_session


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


def read_writes(pds: FakePds) -> list[ReceivedRequest]:
    """Return every request to write a batch."""
    return [request for request in pds.requests if request.method == WRITE]


def read_statuses(ledger: sqlite3.Connection, job_id: int) -> dict[str | None, str]:
    return {item.did: item.status for item in list_items(ledger, job_id)}


def read_record_keys(ledger: sqlite3.Connection, job_id: int) -> dict[str, str]:
    """Return the record key of each account in a job."""
    return dict(ledger.execute("SELECT subject_did, rkey FROM items WHERE job_id = ?", (job_id,)))


def read_job_status(ledger: sqlite3.Connection, job_id: int) -> str:
    (status,) = ledger.execute("SELECT status FROM jobs WHERE id = ?", (job_id,)).fetchone()
    assert isinstance(status, str)
    return status


def read_outcomes(ledger: sqlite3.Connection) -> list[str | None]:
    """Return the outcome of every request, in the order sent."""
    return [outcome for (outcome,) in ledger.execute("SELECT outcome FROM batches ORDER BY id")]


def read_table(ledger: sqlite3.Connection, table: str) -> list[tuple[Any, ...]]:
    return ledger.execute(f"SELECT * FROM {table} ORDER BY id").fetchall()


def read_keys(batch: Batch) -> dict[str, str]:
    """Return the key and the account of each record that a batch creates."""
    return {
        write.key: write.subject_did for write in batch.writes if isinstance(write, BlockCreate)
    }


def test_expired_token_does_not_fail_items(
    ledger: sqlite3.Connection, pds: FakePds, clock: FakeClock, worker: Worker
) -> None:
    job_id = start(ledger, ALICE, BOB)
    batch = worker.build()
    pds.expire_tokens()

    assert worker.finish(batch) == APPLIED

    assert read_statuses(ledger, job_id) == {ALICE: "applied", BOB: "applied"}
    assert pds.blocks == read_keys(batch)
    assert read_outcomes(ledger) == ["token_refused", "applied"]
    # A new token usually works, so nothing waits for it.
    assert clock.time == NOW


def test_repeated_token_errors_wait_between_sign_ins(
    ledger: sqlite3.Connection, pds: FakePds, worker: Worker
) -> None:
    job_id = start(ledger, ALICE)
    refuse_tokens(pds, write_count=5)

    assert worker.finish(worker.build()) == APPLIED

    sign_in_times = [request.time for request in pds.requests if request.method == SIGN_IN]
    waits = [(later - earlier).total_seconds() for earlier, later in pairwise(sign_in_times)]
    # The second sign-in replaces a token that may only have expired.
    assert waits == [0, 10, 20, 40, 80]
    assert read_statuses(ledger, job_id) == {ALICE: "applied"}
    # The sign-ins had limits of their own, which do not apply to writes.
    limits = ledger.execute("SELECT DISTINCT limit_remaining FROM batches WHERE id < 6").fetchall()
    assert limits == [(None,)]


@pytest.mark.parametrize("refused_token_count", [0, 1])
def test_rate_limited_batch_returns_to_pending(
    ledger: sqlite3.Connection, limited_pds: FakePds, clock: FakeClock, refused_token_count: int
) -> None:
    worker = Worker(ledger, limited_pds, clock)
    job_id = start(ledger, ALICE, BOB)
    refuse_tokens(limited_pds, refused_token_count)

    assert worker.finish(worker.build()) == RATE_LIMITED

    assert read_statuses(ledger, job_id) == {ALICE: "pending", BOB: "pending"}
    assert ledger.execute("SELECT DISTINCT rkey, batch_id FROM items").fetchall() == [(None, None)]
    assert read_job_status(ledger, job_id) == "running"
    # A refused token proves that nothing was written, so the next request is still the first.
    assert read_outcomes(ledger) == [
        *["token_refused"] * refused_token_count,
        "rate_limited",
    ]
    limit = ledger.execute(
        "SELECT limit_remaining, limit_reset_at FROM batches ORDER BY id DESC LIMIT 1"
    ).fetchone()
    assert limit == (0, to_microseconds(NOW + HOUR))


def test_restart_preserves_pds_reset_at_wait(
    ledger: sqlite3.Connection, limited_pds: FakePds, clock: FakeClock, tmp_path: Path
) -> None:
    worker = Worker(ledger, limited_pds, clock)
    start(ledger, ALICE, BOB)
    clock.time = NOW + 30 * MINUTE
    refused_batch = worker.build()
    worker.finish(refused_batch)
    ledger.close()

    with closing(open_ledger(tmp_path / "state.db", clock.time)) as reopened_ledger:
        result = build_next_batch(reopened_ledger, DEFAULT_CAPS, SizeLimits(), clock)
        # The caps have room, so only the server's answer explains this wait.
        assert result == Wait(until=NOW + HOUR)
        clock.time = result.until
        restarted_worker = Worker(reopened_ledger, limited_pds, clock)
        batch = restarted_worker.build()
        assert restarted_worker.finish(batch) == APPLIED

    assert min(read_keys(batch)) > max(read_keys(refused_batch))
    assert read_keys(batch).items() <= limited_pds.blocks.items()


def test_limit_of_a_successful_reply_delays_the_next_batch(
    ledger: sqlite3.Connection, clock: FakeClock
) -> None:
    # After one batch, one point is missing for the next block.
    pds = FakePds(clock, hourly_limit=TWO_BLOCKS + POINTS_PER_CREATE - 1)
    worker = Worker(ledger, pds, clock)
    start(ledger, ALICE, BOB)
    batch = worker.build()
    start(ledger, CAROL)
    worker.finish(batch)

    results = [build_next_batch(ledger, DEFAULT_CAPS, SizeLimits(), clock) for _ in range(2)]

    assert results == [JobCompleted(job_id=batch.job_id), Wait(until=NOW + HOUR)]


@pytest.mark.parametrize(
    ("outcome", "earlier_outcomes", "action"),
    [
        ("applied", [], "apply"),
        ("applied", [None, "uncertain"], "apply"),
        ("rate_limited", [], "return_to_pending"),
        ("rate_limited", ["token_refused", "token_refused"], "return_to_pending"),
        ("rate_limited", ["rate_limited", "rejected"], "return_to_pending"),
        ("rate_limited", ["uncertain"], "resend"),
        ("rate_limited", [None], "resend"),
        ("rate_limited", ["token_refused", None, "token_refused"], "resend"),
        ("token_refused", [], "resend"),
        ("token_refused", ["uncertain"], "resend"),
        ("uncertain", [], "read_records"),
        ("rejected", [], "read_records"),
    ],
)
def test_action_depends_on_what_the_results_prove(
    outcome: str, earlier_outcomes: list[str | None], action: str
) -> None:
    earlier = [None if text is None else BatchOutcome(text) for text in earlier_outcomes]

    assert choose_action(BatchOutcome(outcome), earlier) is Action[action.upper()]


def test_resend_is_a_new_request_for_the_same_records(
    ledger: sqlite3.Connection, pds: FakePds, clock: FakeClock, worker: Worker
) -> None:
    job_id = start(ledger, ALICE, BOB)
    batch = worker.build()
    pds.expire_tokens()
    worker.attempt(batch)
    clock.time = NOW + MINUTE

    resend = worker.build_resend(batch)

    assert (resend.job_id, resend.writes) == (job_id, batch.writes)
    row = ledger.execute(
        "SELECT job_id, resend_of, sent_at, points, outcome FROM batches WHERE id = ?",
        (resend.batch_id,),
    ).fetchone()
    assert row == (job_id, batch.batch_id, to_microseconds(clock.time), TWO_BLOCKS, None)
    items = ledger.execute("SELECT DISTINCT status, batch_id FROM items").fetchall()
    assert items == [("in_flight", resend.batch_id)]


@pytest.mark.parametrize(
    ("caps", "wait"),
    [
        pytest.param(Caps(hourly=TWO_BLOCKS, daily=DEFAULT_DAILY_CAP), HOUR, id="full-hour"),
        pytest.param(Caps(hourly=TWO_BLOCKS, daily=TWO_BLOCKS), DAY, id="full-day"),
    ],
)
def test_resend_waits_for_room_in_the_caps(
    ledger: sqlite3.Connection,
    pds: FakePds,
    clock: FakeClock,
    worker: Worker,
    caps: Caps,
    wait: timedelta,
) -> None:
    # An earlier batch uses the points, because a request with a refused token uses none.
    earlier_job = start(ledger, CAROL, DAVE)
    worker.finish(worker.build())
    assert build_next_batch(ledger, DEFAULT_CAPS, SizeLimits(), clock) == JobCompleted(
        job_id=earlier_job
    )
    start(ledger, ALICE, BOB)
    batch = worker.build()
    pds.expire_tokens()

    assert worker.attempt(batch, caps) == ResendNeeded(wait_until=NOW + wait)

    clock.time = NOW + wait - SECOND
    saved_tables = [read_table(ledger, table) for table in ("items", "batches")]
    assert build_resend(ledger, batch, caps, clock) == Wait(until=NOW + wait)
    assert [read_table(ledger, table) for table in ("items", "batches")] == saved_tables
    clock.time = NOW + wait
    assert isinstance(build_resend(ledger, batch, caps, clock), Batch)


def test_wait_after_refused_tokens_survives_a_restart(
    ledger: sqlite3.Connection, pds: FakePds, clock: FakeClock, worker: Worker
) -> None:
    start(ledger, ALICE)
    refuse_tokens(pds, write_count=2)
    batch = worker.build()
    worker.attempt(batch)
    resend = worker.build_resend(batch)
    worker.attempt(resend)

    restarted_worker = Worker(ledger, pds, clock)

    wait = build_resend(restarted_worker.ledger, resend, DEFAULT_CAPS, clock)
    assert wait == Wait(until=NOW + 10 * SECOND)


def test_refused_tokens_of_an_earlier_batch_cause_no_wait(
    ledger: sqlite3.Connection, pds: FakePds, clock: FakeClock, worker: Worker
) -> None:
    first_job = start(ledger, ALICE)
    refuse_tokens(pds, write_count=3)
    worker.finish(worker.build())
    assert build_next_batch(ledger, DEFAULT_CAPS, SizeLimits(), clock) == JobCompleted(
        job_id=first_job
    )
    start(ledger, BOB)
    refuse_tokens(pds, write_count=1)

    assert worker.attempt(worker.build()) == ResendNeeded(wait_until=clock.time)


@pytest.mark.parametrize(
    ("responses", "settlement", "expected_status"),
    [
        pytest.param([], APPLIED, "applied", id="written"),
        pytest.param([httpx.Response(429)], RATE_LIMITED, "pending", id="rate-limited"),
        pytest.param(
            [httpx.Response(400, json={"error": "InvalidRequest"})],
            REJECTED,
            "failed",
            id="rejected",
        ),
    ],
)
def test_cancelling_job_sends_nothing_after_its_batch_is_settled(
    ledger: sqlite3.Connection,
    pds: FakePds,
    clock: FakeClock,
    worker: Worker,
    responses: list[httpx.Response],
    settlement: Settled,
    expected_status: str,
) -> None:
    job_id = start(ledger, ALICE)
    batch = worker.build()
    assert cancel_job(ledger, job_id, NOW) == "cancelling"
    pds.expire_tokens()
    assert worker.attempt(batch) == ResendNeeded(wait_until=NOW)
    assert read_job_status(ledger, job_id) == "cancelling"
    worker.session.get_access_token()
    clock.time = NOW + MINUTE
    pds.fail_next(*responses)

    assert worker.finish(worker.build_resend(batch)) == settlement

    job = ledger.execute("SELECT status, finished_at FROM jobs").fetchone()
    assert job == ("cancelled", to_microseconds(NOW + MINUTE))
    assert read_statuses(ledger, job_id) == {ALICE: expected_status}
    clock.time = NOW + DAY
    assert build_next_batch(ledger, DEFAULT_CAPS, SizeLimits(), clock) == NothingToDo()


LIMIT_HEADERS = {
    "RateLimit-Remaining": "17",
    "RateLimit-Reset": str(int((NOW + HOUR).timestamp())),
}


@pytest.mark.parametrize(
    ("fault", "outcome", "limit"),
    [
        pytest.param(Fault.DROP_REQUEST, "uncertain", (None, None), id="no-connection"),
        pytest.param(Fault.DROP_RESPONSE, "uncertain", (None, None), id="timeout"),
        pytest.param(
            httpx.Response(500, headers=LIMIT_HEADERS),
            "uncertain",
            (17, to_microseconds(NOW + HOUR)),
            id="server-error",
        ),
        pytest.param(
            httpx.Response(400, headers=LIMIT_HEADERS, json={"error": "InvalidRequest"}),
            "rejected",
            (17, to_microseconds(NOW + HOUR)),
            id="rejection",
        ),
    ],
)
def test_batch_that_may_be_written_stays_unsettled(
    ledger: sqlite3.Connection,
    pds: FakePds,
    worker: Worker,
    fault: Fault | httpx.Response,
    outcome: str,
    limit: tuple[int | None, int | None],
) -> None:
    job_id = start(ledger, ALICE, BOB)
    batch = worker.build()
    saved_items = read_table(ledger, "items")
    cancel_job(ledger, job_id, NOW)
    pds.fail_next(fault)

    assert worker.attempt(batch) == Unsettled()

    assert read_table(ledger, "items") == saved_items
    assert read_job_status(ledger, job_id) == "cancelling"
    row = ledger.execute("SELECT outcome, limit_remaining, limit_reset_at FROM batches").fetchone()
    assert row == (outcome, *limit)


def test_result_is_recorded_completely_or_not_at_all(
    ledger: sqlite3.Connection, worker: Worker
) -> None:
    start(ledger, ALICE)
    batch = worker.build()
    saved_tables = [read_table(ledger, table) for table in ("jobs", "items", "batches")]
    ledger.execute(
        """
        CREATE TRIGGER fail BEFORE UPDATE ON items
        BEGIN SELECT raise(ABORT, 'synthetic failure'); END
        """
    )

    with pytest.raises(sqlite3.IntegrityError, match="synthetic failure"):
        worker.attempt(batch)

    assert [read_table(ledger, table) for table in ("jobs", "items", "batches")] == saved_tables


def test_reply_says_what_went_wrong(
    ledger: sqlite3.Connection, pds: FakePds, worker: Worker
) -> None:
    start(ledger, ALICE)
    batch = worker.build()
    token = worker.session.get_access_token()
    pds.fail_next(httpx.Response(503))

    failed_reply = send_batch(worker.repository, worker.session, batch, token)
    reply = send_batch(worker.repository, worker.session, batch, token)

    assert failed_reply.problem is not None
    assert "HTTP 503" in failed_reply.problem
    assert reply.problem is None


# Unknown results


def test_create_found_after_timeout_is_applied(
    ledger: sqlite3.Connection, pds: FakePds, worker: Worker
) -> None:
    job_id = start(ledger, ALICE, BOB)
    batch = worker.build()
    pds.fail_next(Fault.DROP_RESPONSE)

    assert worker.finish(batch) == APPLIED

    assert read_statuses(ledger, job_id) == {ALICE: "applied", BOB: "applied"}
    assert pds.blocks == read_keys(batch)
    assert len(read_writes(pds)) == 1


def test_uncertain_create_batch_is_resent_unchanged(
    ledger: sqlite3.Connection, pds: FakePds, worker: Worker
) -> None:
    job_id = start(ledger, BOB, ALICE)
    batch = worker.build()
    pds.fail_next(Fault.DROP_REQUEST)

    assert worker.finish(batch) == APPLIED

    first_write, resend = read_writes(pds)
    assert resend.body == first_write.body
    assert pds.blocks == read_keys(batch)
    assert read_statuses(ledger, job_id) == {BOB: "applied", ALICE: "applied"}
    assert read_outcomes(ledger) == ["uncertain", "applied"]


@pytest.mark.parametrize(
    ("method", "number", "outcomes"),
    [
        # The second read finds a record, although the first one was too early.
        pytest.param(READ, 2, ["uncertain"], id="during-the-reads"),
        pytest.param(WRITE, 2, ["uncertain", "uncertain"], id="before-the-resend"),
        pytest.param(None, None, ["uncertain", "applied"], id="after-the-resend"),
    ],
)
def test_late_first_attempt_creates_no_duplicates(
    ledger: sqlite3.Connection,
    pds: FakePds,
    worker: Worker,
    method: str | None,
    number: int | None,
    outcomes: list[str],
) -> None:
    job_id = start(ledger, ALICE, BOB)
    batch = worker.build()
    pds.fail_next(Fault.HOLD_REQUEST)
    if method is not None and number is not None:
        act_before(pds, method, number, pds.carry_out_held_request)

    assert worker.finish(batch) == APPLIED
    if pds.held_requests:
        assert pds.carry_out_held_request().status_code == 500

    assert read_outcomes(ledger) == outcomes
    assert read_statuses(ledger, job_id) == {ALICE: "applied", BOB: "applied"}
    assert pds.blocks == read_keys(batch)


@pytest.mark.parametrize("refused_token_count", [0, 1])
def test_rate_limited_resend_keeps_its_record_keys(
    ledger: sqlite3.Connection, limited_pds: FakePds, clock: FakeClock, refused_token_count: int
) -> None:
    worker = Worker(ledger, limited_pds, clock)
    start(ledger, ALICE, BOB)
    batch = worker.build()
    refuse_tokens(limited_pds, refused_token_count)
    limited_pds.fail_next(Fault.DROP_REQUEST)

    assert worker.finish(batch) == APPLIED

    assert read_outcomes(ledger) == [
        "uncertain",
        *["token_refused"] * refused_token_count,
        "rate_limited",
        "applied",
    ]
    assert read_keys(batch).items() <= limited_pds.blocks.items()
    assert read_writes(limited_pds)[-1].time == NOW + HOUR


@pytest.mark.parametrize(
    ("lowered_caps", "wait"),
    [
        pytest.param(
            Caps(hourly=POINTS_PER_CREATE, daily=DEFAULT_DAILY_CAP), HOUR, id="hourly-cap"
        ),
        pytest.param(Caps(hourly=POINTS_PER_CREATE, daily=POINTS_PER_CREATE), DAY, id="daily-cap"),
    ],
)
def test_resend_larger_than_a_lowered_cap_waits_for_an_empty_window(
    ledger: sqlite3.Connection,
    pds: FakePds,
    clock: FakeClock,
    worker: Worker,
    lowered_caps: Caps,
    wait: timedelta,
) -> None:
    start(ledger, ALICE, BOB)
    batch = worker.build()
    pds.fail_next(Fault.DROP_REQUEST)
    worker.attempt(batch)

    assert worker.recover(batch, lowered_caps) == ResendNeeded(wait_until=NOW + wait)

    clock.time = NOW + wait - SECOND
    assert build_resend(ledger, batch, lowered_caps, clock) == Wait(until=NOW + wait)
    clock.time = NOW + wait
    resend = build_resend(ledger, batch, lowered_caps, clock)
    assert isinstance(resend, Batch)
    assert resend.writes == batch.writes


def test_manual_unblock_during_an_uncertain_batch_does_not_loop(
    ledger: sqlite3.Connection, pds: FakePds, worker: Worker
) -> None:
    job_id = start(ledger, ALICE, BOB, CAROL)
    batch = worker.build()
    pds.fail_next(Fault.DROP_RESPONSE)
    settlement = worker.attempt(batch)
    alice_key = batch.writes[0].key
    pds.delete_record(BLOCK, alice_key)

    assert settlement == Unsettled()
    assert worker.finish_after_restart() == APPLIED

    assert len(read_writes(pds)) == 1
    assert read_statuses(ledger, job_id) == {
        ALICE: "reverted",
        BOB: "applied",
        CAROL: "applied",
    }
    rows = ledger.execute("SELECT rkey, note FROM items WHERE note IS NOT NULL").fetchall()
    assert rows == [(alice_key, "unblocked externally")]


@pytest.mark.parametrize("was_sent", [False, True])
def test_restart_settles_the_batch_in_flight(
    ledger: sqlite3.Connection, pds: FakePds, clock: FakeClock, worker: Worker, was_sent: bool
) -> None:
    job_id = start(ledger, ALICE, BOB)
    batch = worker.build()
    if was_sent:
        send_batch(worker.repository, worker.session, batch, worker.session.get_access_token())

    # The ledger looks the same in both cases.
    assert Worker(ledger, pds, clock).finish_after_restart() == APPLIED

    assert read_outcomes(ledger) == ([None] if was_sent else [None, "applied"])
    assert pds.blocks == read_keys(batch)
    assert read_statuses(ledger, job_id) == {ALICE: "applied", BOB: "applied"}


def test_unsettled_batch_is_loaded_as_it_was_built(
    ledger: sqlite3.Connection, pds: FakePds, clock: FakeClock, worker: Worker
) -> None:
    assert load_unsettled_batch(ledger) is None
    start(ledger, DAVE, CAROL, BOB, ALICE)
    start(ledger, BOB)
    worker.finish(worker.build())
    build_next_batch(ledger, DEFAULT_CAPS, SizeLimits(), clock)
    batch = worker.build()
    assert load_unsettled_batch(ledger) == batch

    clock.time = NOW + MINUTE
    resend = worker.build_resend(batch)
    assert load_unsettled_batch(ledger) == resend

    # An item can be settled before the rest of its batch.
    ledger.execute("UPDATE items SET status = 'applied' WHERE rkey = ?", (resend.writes[0].key,))
    assert load_unsettled_batch(ledger) == replace(resend, writes=resend.writes[1:])


@pytest.mark.parametrize(
    "fault",
    [
        pytest.param(Fault.DROP_RESPONSE, id="timeout"),
        pytest.param(httpx.Response(429), id="rate-limited"),
        pytest.param(httpx.Response(400, json={"error": "InvalidRequest"}), id="rejection"),
    ],
)
def test_failed_read_does_not_count_as_a_missing_record(
    ledger: sqlite3.Connection, pds: FakePds, worker: Worker, fault: Fault | httpx.Response
) -> None:
    job_id = start(ledger, ALICE, BOB)
    batch = worker.build()
    pds.fail_next(Fault.DROP_RESPONSE)
    worker.attempt(batch)
    pds.delete_record(BLOCK, batch.writes[0].key)
    # The first record is missing, and the only proof of the write cannot be read.
    act_before(pds, READ, 2, lambda: pds.fail_next(fault))

    with pytest.raises(XrpcError):
        worker.recover(batch)

    assert read_statuses(ledger, job_id) == {ALICE: "in_flight", BOB: "in_flight"}
    assert worker.recover(batch) == APPLIED
    assert read_statuses(ledger, job_id) == {ALICE: "reverted", BOB: "applied"}


def test_records_of_an_earlier_version_of_the_batch_are_refused(
    ledger: sqlite3.Connection, pds: FakePds, clock: FakeClock, worker: Worker
) -> None:
    start(ledger, ALICE, BOB)
    batch = worker.build()
    pds.fail_next(Fault.DROP_REQUEST)
    worker.attempt(batch)
    clock.time = NOW + MINUTE
    worker.build_resend(batch)
    saved_tables = [read_table(ledger, table) for table in ("jobs", "items", "batches")]

    for existing_keys in (frozenset(read_keys(batch)), frozenset[str]()):
        with pytest.raises(StaleBatchError, match=f"batch {batch.batch_id} "):
            settle_from_records(ledger, batch, existing_keys, DEFAULT_CAPS, clock)

    assert [read_table(ledger, table) for table in ("jobs", "items", "batches")] == saved_tables


@pytest.mark.parametrize(
    ("failures", "expected_waits"),
    [
        pytest.param(["error"] * 4, [10, 20, 40, 80], id="errors"),
        # A refusal counts one less, because a new token usually works.
        pytest.param(["error", "refusal"] * 2, [10, 10, 40, 40], id="errors-and-refusals"),
    ],
)
def test_failed_requests_in_a_row_wait_longer(
    ledger: sqlite3.Connection,
    pds: FakePds,
    worker: Worker,
    failures: list[str],
    expected_waits: list[int],
) -> None:
    start(ledger, ALICE)
    failures_left = list(failures)

    def fail_write(request: ReceivedRequest) -> None:
        if request.method != WRITE or not failures_left:
            return
        if failures_left.pop(0) == "error":
            pds.fail_next(httpx.Response(500))
        else:
            pds.expire_tokens()

    pds.before_request = fail_write

    assert worker.finish(worker.build()) == APPLIED

    times = [request.time for request in read_writes(pds)]
    waits = [(later - earlier).total_seconds() for earlier, later in pairwise(times)]
    assert waits == expected_waits


def test_restarts_in_a_row_wait_longer(
    ledger: sqlite3.Connection, clock: FakeClock, worker: Worker
) -> None:
    # Sending this batch stops the worker each time, and then it starts again at once.
    start(ledger, ALICE)
    batch = worker.build()

    for wait in (10, 20, 40):
        resend_at = clock.time + timedelta(seconds=wait)
        assert worker.recover(batch) == ResendNeeded(wait_until=resend_at)
        clock.time = resend_at
        batch = worker.build_resend(batch)


@pytest.mark.parametrize("fault", [Fault.DROP_REQUEST, Fault.DROP_RESPONSE])
def test_cancelling_job_finishes_an_uncertain_batch(
    ledger: sqlite3.Connection, pds: FakePds, worker: Worker, fault: Fault
) -> None:
    job_id = start(ledger, ALICE)
    batch = worker.build()
    cancel_job(ledger, job_id, NOW)
    pds.fail_next(fault)

    assert worker.attempt(batch) == Unsettled()
    assert read_job_status(ledger, job_id) == "cancelling"
    assert worker.finish_after_restart() == APPLIED

    assert read_job_status(ledger, job_id) == "cancelled"
    assert read_statuses(ledger, job_id) == {ALICE: "applied"}


# Rejected batches


def read_subjects(pds: FakePds, request: ReceivedRequest) -> list[str | None]:
    """Return the account of each write. It is None if the record to delete does not exist."""
    return [
        write["value"]["subject"] if "value" in write else pds.blocks.get(write["rkey"])
        for write in request.body["writes"]
    ]


def reject_accounts(pds: FakePds, errors: Mapping[str | None, str]) -> None:
    """Reject each batch that has one of these accounts, with the error of the first one."""

    def reject_write(request: ReceivedRequest) -> None:
        if request.method != WRITE:
            return
        subjects = read_subjects(pds, request)
        names = [errors[did] for did in subjects if did in errors]
        if names:
            pds.fail_next(httpx.Response(400, json={"error": names[0]}))

    pds.before_request = reject_write


def make_dids(count: int) -> list[str]:
    return [f"did:web:account-{number}.example" for number in range(count)]


def read_requests(ledger: sqlite3.Connection) -> list[tuple[int, str]]:
    """Return the size and the outcome of every request, in the order sent."""
    rows = ledger.execute("SELECT points, outcome FROM batches ORDER BY id")
    return [(points // POINTS_PER_CREATE, outcome) for points, outcome in rows]


@pytest.mark.parametrize("bad_position", [0, 130, 199])
def test_rejected_batch_isolates_the_bad_record(
    ledger: sqlite3.Connection, pds: FakePds, worker: Worker, bad_position: int
) -> None:
    dids = make_dids(500)
    bad_did = dids[bad_position]
    pds.refused_subjects.add(bad_did)
    job_id = start(ledger, *dids)

    worker.run()

    assert read_statuses(ledger, job_id) == dict.fromkeys(dids, "applied") | {bad_did: "failed"}
    errors = ledger.execute("SELECT error FROM items WHERE status = 'failed'").fetchall()
    assert errors == [("InvalidRequest",)]
    assert sorted(pds.blocks.values()) == sorted(set(dids) - {bad_did})
    assert read_job_status(ledger, job_id) == "completed"
    requests = read_requests(ledger)
    after_the_bad_record = requests[requests.index((1, "rejected")) + 1 :]
    assert after_the_bad_record[:2] == [(1, "applied"), (200, "applied")]


@pytest.mark.parametrize(
    ("is_cancelled", "expected_job"),
    [
        (False, ("failed", "InvalidRequest")),
        (True, ("cancelled", None)),
    ],
)
def test_repeated_rejections_fail_the_job(
    ledger: sqlite3.Connection,
    pds: FakePds,
    clock: FakeClock,
    worker: Worker,
    is_cancelled: bool,
    expected_job: tuple[str, str | None],
) -> None:
    dids = make_dids(8)
    pds.refused_subjects.update(dids)
    job_id = start(ledger, *dids)
    while list(read_statuses(ledger, job_id).values()).count("failed") < 4:
        worker.finish(worker.build())
    assert read_job_status(ledger, job_id) == "running"

    batch = worker.build()
    if is_cancelled:
        cancel_job(ledger, job_id, NOW)
    clock.time = NOW + MINUTE
    assert worker.finish(batch) == REJECTED

    *job, finished_at = ledger.execute("SELECT status, error, finished_at FROM jobs").fetchone()
    assert tuple(job) == expected_job
    assert finished_at == to_microseconds(clock.time)
    assert list(read_statuses(ledger, job_id).values()) == ["failed"] * 5 + ["pending"] * 3
    result = build_next_batch(ledger, DEFAULT_CAPS, worker.size_limits, clock)
    assert result == NothingToDo()


def test_resume_retries_failed_items(
    ledger: sqlite3.Connection, pds: FakePds, worker: Worker
) -> None:
    dids = make_dids(8)
    pds.refused_subjects.update(dids)
    job_id = start(ledger, *dids)
    worker.run()
    assert read_job_status(ledger, job_id) == "failed"
    refused_keys = {key for (key,) in ledger.execute("SELECT rkey FROM items") if key is not None}
    pds.refused_subjects.clear()

    resume_job(ledger, job_id, NO_LISTS)
    worker.run()

    assert read_job_status(ledger, job_id) == "completed"
    assert read_statuses(ledger, job_id) == dict.fromkeys(dids, "applied")
    assert ledger.execute("SELECT DISTINCT error FROM items").fetchall() == [(None,)]
    assert min(pds.blocks) > max(refused_keys)


@pytest.mark.parametrize(
    ("errors", "expected_status"),
    [
        pytest.param(["Refused"] * 4, "completed", id="too-few"),
        pytest.param(["Refused"] * 4 + [None] + ["Refused"] * 4, "completed", id="one-written"),
        pytest.param(["Refused"] * 4 + ["Other"] + ["Refused"] * 4, "completed", id="other-error"),
        pytest.param(["Refused"] * 4 + ["Other"] * 5, "failed", id="second-error-repeated"),
    ],
)
def test_only_the_same_error_in_a_row_fails_the_job(
    ledger: sqlite3.Connection,
    pds: FakePds,
    worker: Worker,
    errors: list[str | None],
    expected_status: str,
) -> None:
    dids = make_dids(len(errors))
    reject_accounts(
        pds, {did: name for did, name in zip(dids, errors, strict=True) if name is not None}
    )
    job_id = start(ledger, *dids)

    worker.run()

    assert read_job_status(ledger, job_id) == expected_status


def test_rejections_before_a_restart_still_count(
    ledger: sqlite3.Connection, pds: FakePds, clock: FakeClock, worker: Worker
) -> None:
    dids = make_dids(8)
    pds.refused_subjects.update(dids)
    job_id = start(ledger, *dids)
    while list(read_statuses(ledger, job_id).values()).count("failed") < 3:
        worker.finish(worker.build())
    # This request is rejected, but the worker stops before it reads the records.
    assert worker.attempt(worker.build()) == Unsettled()

    restarted_worker = Worker(ledger, pds, clock)
    assert restarted_worker.finish_after_restart() == REJECTED
    restarted_worker.run()

    assert read_job_status(ledger, job_id) == "failed"
    assert list(read_statuses(ledger, job_id).values()) == ["failed"] * 5 + ["pending"] * 3
    errors = ledger.execute("SELECT DISTINCT error FROM items WHERE status = 'failed'")
    assert errors.fetchall() == [("InvalidRequest",)]


def test_rejected_batch_returns_to_pending_and_waits_for_the_rate_limit(
    ledger: sqlite3.Connection, pds: FakePds, clock: FakeClock, worker: Worker
) -> None:
    job_id = start(ledger, ALICE, BOB)
    pds.refused_subjects.add(BOB)

    assert worker.finish(worker.build()) == REJECTED

    assert read_statuses(ledger, job_id) == {ALICE: "pending", BOB: "pending"}
    assert ledger.execute("SELECT DISTINCT rkey, batch_id FROM items").fetchall() == [(None, None)]
    caps = Caps(hourly=TWO_BLOCKS, daily=DEFAULT_DAILY_CAP)
    result = build_next_batch(ledger, caps, worker.size_limits, clock)
    assert result == Wait(until=NOW + HOUR)


def test_rejected_batch_that_exists_is_applied(
    ledger: sqlite3.Connection, pds: FakePds, clock: FakeClock, worker: Worker
) -> None:
    job_id = start(ledger, ALICE)
    batch = worker.build()
    pds.fail_next(httpx.Response(400, json={"error": "InvalidRequest"}))
    worker.attempt(batch)

    # An earlier request can have written the batch, although this one was rejected.
    settlement = settle_from_records(
        ledger, batch, frozenset(read_keys(batch)), DEFAULT_CAPS, clock
    )

    assert settlement == APPLIED
    assert read_statuses(ledger, job_id) == {ALICE: "applied"}


# Delete batches


def test_delete_found_after_timeout_is_resent(
    ledger: sqlite3.Connection, pds: FakePds, worker: Worker
) -> None:
    target_job = block(worker, ALICE, BOB)
    keys = read_record_keys(ledger, target_job)
    revert_job = revert(ledger, target_job)
    pds.fail_next(Fault.DROP_REQUEST)

    assert worker.finish(worker.build()) == APPLIED

    first_write, resend = read_writes(pds)[1:]
    assert resend.body == first_write.body
    assert [write["rkey"] for write in resend.body["writes"]] == [keys[ALICE], keys[BOB]]
    assert pds.blocks == {}
    assert read_statuses(ledger, revert_job) == {ALICE: "applied", BOB: "applied"}
    assert read_statuses(ledger, target_job) == {ALICE: "reverted", BOB: "reverted"}
    # Both jobs keep the keys, which show that an old listing with these records is out of date.
    assert read_record_keys(ledger, revert_job) == read_record_keys(ledger, target_job) == keys
    assert read_outcomes(ledger) == ["applied", "uncertain", "applied"]


def test_delete_batch_that_did_nothing_is_read_once(
    ledger: sqlite3.Connection, pds: FakePds, worker: Worker
) -> None:
    """A second look is needed only if a record is missing. It takes 40 seconds for 200 records."""
    target_job = block(worker, ALICE, BOB)
    revert(ledger, target_job)
    batch = worker.build()

    assert find_existing_records(worker.repository, batch) == batch.keys

    assert [request.method for request in pds.requests].count(READ) == 2


def test_delete_carried_out_before_a_timeout_is_not_sent_again(
    ledger: sqlite3.Connection, pds: FakePds, worker: Worker
) -> None:
    target_job = block(worker, ALICE, BOB)
    revert_job = revert(ledger, target_job)
    pds.fail_next(Fault.DROP_RESPONSE)

    assert worker.finish(worker.build()) == APPLIED

    assert len(read_writes(pds)) == 2
    assert read_statuses(ledger, revert_job) == {ALICE: "applied", BOB: "applied"}
    assert read_statuses(ledger, target_job) == {ALICE: "reverted", BOB: "reverted"}


def test_listing_before_a_delete_is_settled_does_not_blame_the_user(
    ledger: sqlite3.Connection, pds: FakePds, worker: Worker
) -> None:
    target_job = block(worker, ALICE)
    revert(ledger, target_job)
    batch = worker.build()
    pds.fail_next(Fault.DROP_RESPONSE)
    assert worker.attempt(batch) == Unsettled()
    reconcile_ledger(ledger, worker.repository, give_up)

    assert worker.recover(batch) == APPLIED

    rows = ledger.execute("SELECT status, note FROM items WHERE job_id = ?", (target_job,))
    assert rows.fetchall() == [("reverted", None)]


@pytest.mark.parametrize(
    ("method", "number", "outcomes"),
    [
        # The first read finds a record, and the second one is too late.
        pytest.param(READ, 2, ["uncertain"], id="during-the-reads"),
        pytest.param(WRITE, 2, ["uncertain", "uncertain"], id="before-the-resend"),
        pytest.param(None, None, ["uncertain", "applied"], id="after-the-resend"),
    ],
)
def test_late_first_delete_leaves_no_job_without_its_block(
    ledger: sqlite3.Connection,
    pds: FakePds,
    worker: Worker,
    method: str | None,
    number: int | None,
    outcomes: list[str],
) -> None:
    target_job = block(worker, ALICE, BOB)
    revert_job = revert(ledger, target_job)
    batch = worker.build()
    other_job = start(ledger, ALICE)
    pds.fail_next(Fault.HOLD_REQUEST)
    if method is not None and number is not None:
        act_before(pds, method, number, pds.carry_out_held_request)

    assert worker.finish(batch) == APPLIED

    assert read_outcomes(ledger)[1:] == outcomes
    assert read_statuses(ledger, revert_job) == {ALICE: "applied", BOB: "applied"}
    worker.run()
    if pds.held_requests:
        assert pds.carry_out_held_request().status_code == 500
    # The other job never received the record that was already gone.
    assert read_statuses(ledger, other_job) == {ALICE: "applied"}
    assert pds.blocks == {read_record_keys(ledger, other_job)[ALICE]: ALICE}


def act_during_reads(pds: FakePds, actions: Mapping[int, Callable[[], object]]) -> None:
    """Run each action just before the server handles the read with this number."""
    read_count = 0

    def count_read(request: ReceivedRequest) -> None:
        nonlocal read_count
        if request.method == READ:
            read_count += 1
            actions.get(read_count, lambda: None)()

    pds.before_request = count_read


@pytest.mark.parametrize(
    ("fault", "removals", "removed"),
    [
        # The server refuses the whole batch, because one of its records does not exist.
        pytest.param(None, {ALICE: None}, [ALICE], id="before-the-batch"),
        pytest.param(Fault.DROP_REQUEST, {ALICE: 1}, [ALICE], id="after-the-batch"),
        pytest.param(Fault.DROP_REQUEST, {BOB: 2, ALICE: 4}, [ALICE, BOB], id="during-the-reads"),
        pytest.param(
            httpx.Response(400, json={"error": "InvalidRequest"}),
            {ALICE: 1},
            [ALICE],
            id="after-a-rejection",
        ),
    ],
)
def test_manual_unblock_does_not_stop_a_delete_batch(
    ledger: sqlite3.Connection,
    pds: FakePds,
    clock: FakeClock,
    worker: Worker,
    fault: Fault | httpx.Response | None,
    removals: dict[str, int | None],
    removed: list[str],
) -> None:
    dids = [ALICE, BOB, CAROL, DAVE]
    target_job = block(worker, *dids)
    keys = read_record_keys(ledger, target_job)
    revert_job = revert(ledger, target_job)
    batch = worker.build()

    def remove(did: str) -> Callable[[], None]:
        return lambda: pds.delete_record(BLOCK, keys[did])

    act_during_reads(
        pds, {number: remove(did) for did, number in removals.items() if number is not None}
    )
    for did, number in removals.items():
        if number is None:
            remove(did)()
    if fault is not None:
        pds.fail_next(fault)

    assert worker.finish(batch) == NOT_CARRIED_OUT

    assert read_statuses(ledger, revert_job) == dict.fromkeys(dids, "pending")
    assert read_statuses(ledger, target_job) == {
        did: "reverted" if did in removed else "applied" for did in dids
    }
    assert read_record_keys(ledger, revert_job) == keys
    # The rest needs no wait and no smaller batches, because nothing is wrong with it.
    settled_at = clock.time
    assert worker.finish(worker.build()) == APPLIED
    assert clock.time == settled_at
    last_write = read_writes(pds)[-1]
    assert [write["rkey"] for write in last_write.body["writes"]] == [
        keys[did] for did in dids if did not in removed
    ]
    assert read_statuses(ledger, revert_job) == dict.fromkeys(dids, "applied")
    assert pds.blocks == {}


def test_manual_unblock_during_a_delete_batch_is_not_undone(
    ledger: sqlite3.Connection, pds: FakePds, worker: Worker
) -> None:
    target_job = block(worker, ALICE, BOB)
    keys = read_record_keys(ledger, target_job)
    revert(ledger, target_job)
    batch = worker.build()
    other_job = start(ledger, ALICE, BOB)
    pds.fail_next(Fault.DROP_REQUEST)
    pds.delete_record(BLOCK, keys[ALICE])

    assert worker.finish(batch) == NOT_CARRIED_OUT
    worker.run()

    # The server never deletes a part of a batch, so only the user can have unblocked Alice.
    notes = ledger.execute("SELECT note FROM items WHERE job_id = ? ORDER BY id", (target_job,))
    assert notes.fetchall() == [("unblocked externally",), (None,)]
    assert read_statuses(ledger, other_job) == {ALICE: "skipped", BOB: "applied"}
    assert pds.blocks == {keys[BOB]: BOB}


def test_manual_unblock_does_not_stop_the_cancellation_of_a_revert(
    ledger: sqlite3.Connection, pds: FakePds, worker: Worker
) -> None:
    target_job = block(worker, ALICE, BOB)
    keys = read_record_keys(ledger, target_job)
    revert_job = revert(ledger, target_job)
    batch = worker.build()
    assert cancel_job(ledger, revert_job, NOW) == "cancelling"
    pds.delete_record(BLOCK, keys[ALICE])

    assert worker.finish(batch) == NOT_CARRIED_OUT

    assert read_job_status(ledger, revert_job) == "cancelled"
    resume_revert(ledger, revert_job, NO_LISTS, listing_began_at=NOW)
    worker.run()
    assert read_job_status(ledger, revert_job) == "completed"
    assert pds.blocks == {}


def test_failed_read_does_not_count_as_a_deleted_record(
    ledger: sqlite3.Connection, pds: FakePds, worker: Worker
) -> None:
    revert_job = revert(ledger, block(worker, ALICE, BOB))
    batch = worker.build()
    pds.fail_next(Fault.DROP_REQUEST)
    worker.attempt(batch)
    act_before(pds, READ, 2, lambda: pds.fail_next(Fault.DROP_RESPONSE))

    with pytest.raises(XrpcError):
        worker.recover(batch)

    assert read_statuses(ledger, revert_job) == {ALICE: "in_flight", BOB: "in_flight"}
    assert isinstance(worker.recover(batch), ResendNeeded)


@pytest.mark.parametrize("status", ["queued", "cancelled"])
@pytest.mark.parametrize("fault", [None, Fault.DROP_REQUEST, Fault.DROP_RESPONSE])
def test_job_started_while_a_delete_is_in_flight_blocks_again(
    ledger: sqlite3.Connection, pds: FakePds, worker: Worker, status: str, fault: Fault | None
) -> None:
    target_job = block(worker, ALICE, BOB)
    old_keys = set(pds.blocks)
    revert(ledger, target_job)
    batch = worker.build()
    preview_job = preview_accounts(ledger, [NamedAccount(did=BOB)], NO_LISTS, NOW).job_id
    # A batch in flight cannot be stopped, so these jobs cannot keep the records.
    jobs = [start(ledger, ALICE, CAROL), start(ledger, ALICE)]
    if status == "cancelled":
        for job_id in jobs:
            cancel_job(ledger, job_id, NOW)
    assert read_statuses(ledger, jobs[0]) == {ALICE: "skipped", CAROL: "pending"}
    if fault is not None:
        pds.fail_next(fault)

    assert worker.finish(batch) == APPLIED

    assert read_statuses(ledger, jobs[0]) == {ALICE: "pending", CAROL: "pending"}
    assert read_statuses(ledger, jobs[1]) == {ALICE: "pending"}
    # The user never confirmed this job, and its start looks for the blocks again.
    assert read_statuses(ledger, preview_job) == {BOB: "skipped"}
    if status == "cancelled":
        for job_id in jobs:
            resume_job(ledger, job_id, NO_LISTS)
    worker.run()
    assert sorted(pds.blocks.values()) == [ALICE, CAROL]
    assert old_keys.isdisjoint(pds.blocks)
    assert [read_job_status(ledger, job_id) for job_id in jobs] == ["completed", "completed"]


@pytest.mark.parametrize("exclusion", ["following", "deselected"])
def test_deleted_block_does_not_return_an_account_that_the_job_leaves_out(
    ledger: sqlite3.Connection, worker: Worker, exclusion: str
) -> None:
    revert(ledger, block(worker, ALICE))
    batch = worker.build()
    other_job = start(ledger, ALICE)
    ledger.execute("UPDATE items SET exclusion = ? WHERE job_id = ?", (exclusion, other_job))

    assert worker.finish(batch) == APPLIED

    assert read_statuses(ledger, other_job) == {ALICE: "skipped"}


@pytest.mark.parametrize(
    "change",
    [
        pytest.param("NEW.status = 'reverted'", id="reverting-the-source"),
        pytest.param("NEW.status = 'pending'", id="returning-to-pending"),
        pytest.param("NEW.status = 'applied'", id="applying-the-delete"),
    ],
)
def test_delete_is_recorded_completely_or_not_at_all(
    ledger: sqlite3.Connection, worker: Worker, change: str
) -> None:
    revert(ledger, block(worker, ALICE))
    batch = worker.build()
    start(ledger, ALICE)
    saved_tables = [read_table(ledger, table) for table in ("jobs", "items", "batches")]
    ledger.execute(
        f"""
        CREATE TRIGGER fail BEFORE UPDATE ON items WHEN {change}
        BEGIN SELECT raise(ABORT, 'synthetic failure'); END
        """
    )

    with pytest.raises(sqlite3.IntegrityError, match="synthetic failure"):
        worker.attempt(batch)

    assert [read_table(ledger, table) for table in ("jobs", "items", "batches")] == saved_tables


@pytest.mark.parametrize("status", ["queued", "running", "cancelling"])
def test_no_batch_is_built_while_a_delete_batch_is_unsettled(
    ledger: sqlite3.Connection, pds: FakePds, clock: FakeClock, worker: Worker, status: str
) -> None:
    revert_job = revert(ledger, block(worker, ALICE))
    batch = worker.build()
    pds.fail_next(Fault.DROP_REQUEST)
    assert worker.attempt(batch) == Unsettled()
    ledger.execute("UPDATE jobs SET status = ? WHERE id = ?", (status, revert_job))
    # Its only account has a block, so it could be completed or receive the record.
    waiting_job = start(ledger, ALICE)
    saved_tables = [read_table(ledger, table) for table in ("jobs", "items", "batches")]

    with pytest.raises(UnsettledBatchError, match=f"job {revert_job}"):
        build_next_batch(ledger, DEFAULT_CAPS, SizeLimits(), clock)

    assert [read_table(ledger, table) for table in ("jobs", "items", "batches")] == saved_tables
    assert worker.finish_after_restart() == APPLIED
    worker.run()
    assert read_statuses(ledger, waiting_job) == {ALICE: "applied"}


@pytest.mark.parametrize("was_sent", [False, True])
def test_restart_settles_the_delete_batch_in_flight(
    ledger: sqlite3.Connection, pds: FakePds, clock: FakeClock, worker: Worker, was_sent: bool
) -> None:
    target_job = block(worker, BOB, ALICE)
    revert_job = revert(ledger, target_job)
    batch = worker.build()
    if was_sent:
        send_batch(worker.repository, worker.session, batch, worker.session.get_access_token())

    assert load_unsettled_batch(ledger) == batch
    assert Worker(ledger, pds, clock).finish_after_restart() == APPLIED

    assert read_outcomes(ledger)[1:] == ([None] if was_sent else [None, "applied"])
    assert pds.blocks == {}
    assert read_statuses(ledger, revert_job) == {BOB: "applied", ALICE: "applied"}
    assert read_statuses(ledger, target_job) == {BOB: "reverted", ALICE: "reverted"}


@pytest.mark.parametrize(
    ("fault", "settlement", "expected_status", "source_status"),
    [
        pytest.param(None, APPLIED, "applied", "reverted", id="deleted"),
        pytest.param(Fault.DROP_REQUEST, APPLIED, "applied", "reverted", id="request-lost"),
        pytest.param(Fault.DROP_RESPONSE, APPLIED, "applied", "reverted", id="response-lost"),
        pytest.param(httpx.Response(429), RATE_LIMITED, "pending", "applied", id="rate-limited"),
        pytest.param(
            httpx.Response(400, json={"error": "InvalidRequest"}),
            REJECTED,
            "failed",
            "applied",
            id="rejected",
        ),
    ],
)
def test_cancelled_revert_ends_only_after_its_batch_is_settled(
    ledger: sqlite3.Connection,
    pds: FakePds,
    clock: FakeClock,
    worker: Worker,
    fault: Fault | httpx.Response | None,
    settlement: Settled,
    expected_status: str,
    source_status: str,
) -> None:
    target_job = block(worker, ALICE)
    keys = read_record_keys(ledger, target_job)
    revert_job = revert(ledger, target_job)
    batch = worker.build()
    assert cancel_job(ledger, revert_job, NOW) == "cancelling"
    pds.expire_tokens()
    assert worker.attempt(batch) == ResendNeeded(wait_until=NOW)
    assert read_job_status(ledger, revert_job) == "cancelling"
    worker.session.get_access_token()
    if fault is not None:
        pds.fail_next(fault)

    assert worker.finish(worker.build_resend(batch)) == settlement

    assert read_job_status(ledger, revert_job) == "cancelled"
    assert read_statuses(ledger, revert_job) == {ALICE: expected_status}
    assert read_statuses(ledger, target_job) == {ALICE: source_status}
    # Whatever happened, the delete still names its record.
    assert read_record_keys(ledger, revert_job) == keys
    clock.time = NOW + DAY
    assert build_next_batch(ledger, DEFAULT_CAPS, SizeLimits(), clock) == NothingToDo()

    resume_revert(ledger, revert_job, NO_LISTS, listing_began_at=NOW)
    worker.run()
    assert read_job_status(ledger, revert_job) == "completed"
    assert pds.blocks == {}


def test_rate_limited_delete_that_may_be_carried_out_is_sent_again(
    ledger: sqlite3.Connection, pds: FakePds, worker: Worker
) -> None:
    target_job = block(worker, ALICE, BOB)
    revert(ledger, target_job)
    pds.fail_next(Fault.HOLD_REQUEST)
    batch = worker.build()
    assert worker.attempt(batch) == Unsettled()
    assert isinstance(worker.recover(batch), ResendNeeded)
    worker.clock.time += MINUTE
    pds.fail_next(httpx.Response(429))

    # The first request can still arrive, so the deletes cannot return to pending.
    settlement = worker.attempt(worker.build_resend(batch))

    assert isinstance(settlement, ResendNeeded)
    assert read_statuses(ledger, target_job) == {ALICE: "applied", BOB: "applied"}
    pds.carry_out_held_request()
    assert worker.finish_after_restart() == APPLIED
    assert read_statuses(ledger, target_job) == {ALICE: "reverted", BOB: "reverted"}


def test_resend_of_a_delete_batch_costs_one_point_for_each_record(
    ledger: sqlite3.Connection, pds: FakePds, clock: FakeClock, worker: Worker
) -> None:
    target_job = block(worker, ALICE, BOB)
    clock.time = NOW + HOUR
    revert(ledger, target_job)
    pds.fail_next(Fault.DROP_REQUEST)
    batch = worker.build()
    worker.attempt(batch)
    # Both requests fit in the hour, but only at the cost of deletes.
    caps = Caps(hourly=2 * len(batch.writes) * POINTS_PER_DELETE, daily=DEFAULT_DAILY_CAP)

    resend_at = NOW + HOUR + 10 * SECOND
    assert worker.recover(batch, caps) == ResendNeeded(wait_until=resend_at)
    clock.time = resend_at
    assert isinstance(build_resend(ledger, batch, caps, clock), Batch)
    points = ledger.execute("SELECT points FROM batches WHERE job_id <> ?", (target_job,))
    assert points.fetchall() == [(2 * POINTS_PER_DELETE,)] * 2


def test_ledger_counts_the_points_that_the_server_charges(
    ledger: sqlite3.Connection, clock: FakeClock
) -> None:
    hourly_limit = 100
    pds = FakePds(clock, hourly_limit=hourly_limit)
    worker = Worker(ledger, pds, clock)

    def finish_with_a_resend() -> None:
        batch = worker.build()
        pds.expire_tokens()
        assert worker.finish(batch) == APPLIED
        (counted,) = ledger.execute(
            "SELECT sum(points) FROM batches WHERE outcome <> 'token_refused'"
        ).fetchone()
        (points_left,) = ledger.execute(
            "SELECT limit_remaining FROM batches ORDER BY id DESC LIMIT 1"
        ).fetchone()
        assert counted == hourly_limit - points_left

    target_job = start(ledger, ALICE, BOB, CAROL)
    finish_with_a_resend()
    worker.run()
    revert(ledger, target_job)
    finish_with_a_resend()


@pytest.mark.parametrize("bad_position", [0, 130, 199])
def test_rejected_delete_is_isolated(
    ledger: sqlite3.Connection, pds: FakePds, worker: Worker, bad_position: int
) -> None:
    dids = make_dids(500)
    bad_did = dids[bad_position]
    target_job = block(worker, *dids)
    keys = read_record_keys(ledger, target_job)
    revert_job = revert(ledger, target_job)
    reject_accounts(pds, {bad_did: "InvalidRequest"})

    worker.run()

    assert read_job_status(ledger, revert_job) == "completed"
    assert read_statuses(ledger, revert_job) == dict.fromkeys(dids, "applied") | {bad_did: "failed"}
    # The block still exists, so its owner keeps it, and another revert can try again.
    assert read_statuses(ledger, target_job) == dict.fromkeys(dids, "reverted") | {
        bad_did: "applied"
    }
    assert pds.blocks == {keys[bad_did]: bad_did}
    pds.before_request = None
    assert read_record_keys(ledger, revert(ledger, target_job)) == {bad_did: keys[bad_did]}
    worker.run()
    assert pds.blocks == {}


def test_revert_that_failed_continues_after_a_resume(
    ledger: sqlite3.Connection, pds: FakePds, worker: Worker
) -> None:
    dids = make_dids(8)
    target_job = block(worker, *dids)
    keys = read_record_keys(ledger, target_job)
    revert_job = revert(ledger, target_job)
    reject_accounts(pds, dict.fromkeys(dids, "InvalidRequest"))
    worker.run()
    assert read_job_status(ledger, revert_job) == "failed"
    assert list(read_statuses(ledger, revert_job).values()) == ["failed"] * 5 + ["pending"] * 3
    assert read_record_keys(ledger, revert_job) == keys
    assert set(read_statuses(ledger, target_job).values()) == {"applied"}
    pds.before_request = None

    resume_revert(ledger, revert_job, NO_LISTS, listing_began_at=NOW)
    worker.run()

    assert read_job_status(ledger, revert_job) == "completed"
    assert set(read_statuses(ledger, target_job).values()) == {"reverted"}
    assert pds.blocks == {}


def test_unfinished_delete_batch_leaves_the_size_limit_as_it_was(worker: Worker) -> None:
    size_limits = SizeLimits()
    deletes = tuple(BlockDelete(key=f"synthetic-{number}") for number in range(40))
    batch = Batch(batch_id=1, job_id=1, writes=deletes)
    size_limits.record(batch, BatchOutcome.REJECTED)
    limit = size_limits.get(1)

    size_limits.record(replace(batch, writes=deletes[:limit]), None)

    assert size_limits.get(1) == limit


# Batches that may not be sent again


def test_batch_is_given_up_when_no_request_for_it_can_arrive(
    ledger: sqlite3.Connection, pds: FakePds, clock: FakeClock, worker: Worker
) -> None:
    job_id = start(ledger, ALICE, BOB)
    batch = worker.build()
    pds.fail_next(Fault.DROP_REQUEST)
    assert worker.attempt(batch) == Unsettled()
    last_arrival = NOW + 2 * HOUR

    def give_up() -> Settlement:
        # Reading the records would move the clock.
        return settle_from_records(
            ledger, batch, frozenset(), DEFAULT_CAPS, clock, may_resend=False
        )

    clock.time = last_arrival - timedelta(microseconds=1)
    assert give_up() == LateRequestPossible(wait_until=last_arrival)
    assert load_unsettled_batch(ledger) == batch

    clock.time = last_arrival
    assert give_up() == Settled(outcome=None)
    assert load_unsettled_batch(ledger) is None
    assert read_statuses(ledger, job_id) == {ALICE: "pending", BOB: "pending"}

    worker.run()
    assert sorted(pds.blocks.values()) == [ALICE, BOB]
    assert not batch.keys & pds.blocks.keys()


def test_wait_for_a_late_request_counts_from_the_last_one_without_a_result(
    ledger: sqlite3.Connection, pds: FakePds, clock: FakeClock, worker: Worker
) -> None:
    start(ledger, ALICE)
    batch = worker.build()
    sent_at = [NOW]
    pds.fail_next(Fault.DROP_REQUEST)
    worker.attempt(batch)
    clock.sleep(600)
    batch = worker.build_resend(batch)
    sent_at.append(clock.time)
    pds.fail_next(Fault.DROP_REQUEST)
    worker.attempt(batch)
    clock.sleep(600)
    batch = worker.build_resend(batch)
    # The last request has a result, which proves that this one wrote nothing.
    pds.expire_tokens()
    pds.expire_refresh_tokens()
    token = pds.issue_token()
    pds.expire_tokens()
    reply = send_batch(worker.repository, worker.session, batch, token)
    settle_batch(ledger, batch, reply, DEFAULT_CAPS, clock)
    assert read_outcomes(ledger) == ["uncertain", "uncertain", "token_refused"]

    assert worker.give_up(batch) == LateRequestPossible(wait_until=sent_at[1] + 2 * HOUR)


def test_batch_whose_requests_wrote_nothing_is_given_up_at_once(
    ledger: sqlite3.Connection, pds: FakePds, clock: FakeClock, worker: Worker
) -> None:
    job_id = start(ledger, ALICE)
    batch = worker.build()
    refuse_tokens(pds, write_count=1)
    assert isinstance(worker.attempt(batch), ResendNeeded)

    assert worker.give_up(batch) == Settled(outcome=None)
    assert read_statuses(ledger, job_id) == {ALICE: "pending"}


def test_written_batch_is_not_given_up(
    ledger: sqlite3.Connection, pds: FakePds, worker: Worker
) -> None:
    job_id = start(ledger, ALICE)
    batch = worker.build()
    pds.fail_next(Fault.DROP_RESPONSE)
    assert worker.attempt(batch) == Unsettled()

    assert worker.give_up(batch) == APPLIED
    assert read_statuses(ledger, job_id) == {ALICE: "applied"}


def test_cancelling_job_ends_when_its_batch_is_given_up(
    ledger: sqlite3.Connection, pds: FakePds, clock: FakeClock, worker: Worker
) -> None:
    job_id = start(ledger, ALICE)
    batch = worker.build()
    pds.fail_next(Fault.DROP_REQUEST)
    worker.attempt(batch)
    assert cancel_job(ledger, job_id, clock.time) == "cancelling"
    clock.sleep(2 * HOUR.total_seconds())

    assert worker.give_up(batch) == Settled(outcome=None)
    assert read_job_status(ledger, job_id) == "cancelled"
    finished_at = ledger.execute("SELECT finished_at FROM jobs").fetchone()
    assert finished_at == (to_microseconds(clock.time),)


def test_delete_batch_that_is_given_up_keeps_its_keys(
    ledger: sqlite3.Connection, pds: FakePds, clock: FakeClock, worker: Worker
) -> None:
    target_job = block(worker, ALICE, BOB)
    revert_job = revert(ledger, target_job)
    batch = worker.build()
    pds.fail_next(Fault.DROP_REQUEST)
    worker.attempt(batch)
    clock.sleep(2 * HOUR.total_seconds())

    assert worker.give_up(batch) == Settled(outcome=None)
    worker.run()
    assert pds.blocks == {}
    assert read_job_status(ledger, revert_job) == "completed"
