"""Tests for sending batches and recording their results."""

import sqlite3
from collections.abc import Iterator
from contextlib import closing
from datetime import UTC, datetime, timedelta
from itertools import pairwise
from pathlib import Path
from typing import Any

import httpx
import pytest
from fake_clock import FakeClock
from fake_pds import FakePds, Fault, ReceivedRequest

from bluesky_blocker.batches import Batch, JobCompleted, NothingToDo, Wait, build_next_batch
from bluesky_blocker.clock import to_microseconds
from bluesky_blocker.config import DEFAULT_DAILY_CAP, DEFAULT_HOURLY_CAP, POINTS_PER_CREATE
from bluesky_blocker.jobs import (
    AccountLists,
    NamedAccount,
    cancel_job,
    list_items,
    preview_accounts,
    start_job,
)
from bluesky_blocker.ledger import BatchOutcome, bind_owner, open_ledger
from bluesky_blocker.limits import Caps
from bluesky_blocker.repository import BlockCreate, Repository
from bluesky_blocker.session import Session
from bluesky_blocker.settlement import (
    Action,
    ResendNeeded,
    Settled,
    Settlement,
    Unsettled,
    build_resend,
    choose_action,
    send_batch,
    settle_batch,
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

WRITE = "com.atproto.repo.applyWrites"
SIGN_IN = "com.atproto.server.createSession"

DEFAULT_CAPS = Caps(hourly=DEFAULT_HOURLY_CAP, daily=DEFAULT_DAILY_CAP)
TWO_BLOCKS = 2 * POINTS_PER_CREATE

NO_LISTS = AccountLists(followed_dids=frozenset(), block_records={})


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
        self.session.get_access_token()

    def build(self) -> Batch:
        batch = build_next_batch(self.ledger, DEFAULT_CAPS, self.clock)
        assert isinstance(batch, Batch)
        return batch

    def attempt(self, batch: Batch, caps: Caps = DEFAULT_CAPS) -> Settlement:
        """Send a batch once, and record the result."""
        reply = send_batch(self.repository, self.session, batch, self.session.get_access_token())
        return settle_batch(self.ledger, batch, reply, caps, self.clock)

    def finish(self, batch: Batch) -> Settlement:
        """Send a batch until no resend is needed."""
        while isinstance(settlement := self.attempt(batch), ResendNeeded):
            self.clock.time = max(self.clock.time, settlement.wait_until)
            self.session.get_access_token()
            batch = self.build_resend(batch)
        return settlement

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
    job_id = preview_accounts(ledger, accounts, NO_LISTS, NOW).job_id
    start_job(ledger, job_id, NO_LISTS, NOW, expected_count=len(dids))
    return job_id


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


def read_statuses(ledger: sqlite3.Connection, job_id: int) -> dict[str | None, str]:
    return {item.did: item.status for item in list_items(ledger, job_id)}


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
    """Return the key and the account of each record in a batch."""
    return {write.key: write.subject_did for write in batch.writes}


def test_expired_token_does_not_fail_items(
    ledger: sqlite3.Connection, pds: FakePds, clock: FakeClock, worker: Worker
) -> None:
    job_id = start(ledger, ALICE, BOB)
    batch = worker.build()
    pds.expire_tokens()

    assert worker.finish(batch) == Settled()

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

    assert worker.finish(worker.build()) == Settled()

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

    assert worker.finish(worker.build()) == Settled()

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
        result = build_next_batch(reopened_ledger, DEFAULT_CAPS, clock)
        # The caps have room, so only the server's answer explains this wait.
        assert result == Wait(until=NOW + HOUR)
        clock.time = result.until
        restarted_worker = Worker(reopened_ledger, limited_pds, clock)
        batch = restarted_worker.build()
        assert restarted_worker.finish(batch) == Settled()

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

    results = [build_next_batch(ledger, DEFAULT_CAPS, clock) for _ in range(2)]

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


@pytest.mark.parametrize("refused_token_count", [0, 1])
def test_rate_limit_after_an_unknown_result_keeps_the_record_keys(
    ledger: sqlite3.Connection, limited_pds: FakePds, clock: FakeClock, refused_token_count: int
) -> None:
    start(ledger, ALICE, BOB)
    # The worker stops just before it sends this batch, but the ledger cannot show that.
    batch = Worker(ledger, limited_pds, clock).build()
    worker = Worker(ledger, limited_pds, clock)
    refuse_tokens(limited_pds, refused_token_count)
    resend = worker.build_resend(batch)
    for _ in range(refused_token_count):
        assert worker.attempt(resend) == ResendNeeded(wait_until=NOW)
        resend = worker.build_resend(resend)

    assert worker.attempt(resend) == ResendNeeded(wait_until=NOW + HOUR)

    assert read_outcomes(ledger) == [
        None,
        *["token_refused"] * refused_token_count,
        "rate_limited",
    ]
    items = ledger.execute("SELECT rkey, subject_did FROM items WHERE status = 'in_flight'")
    assert dict(items.fetchall()) == read_keys(batch)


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
        # The batch no longer fits in these caps, so it waits until nothing else counts.
        pytest.param(
            Caps(hourly=POINTS_PER_CREATE, daily=DEFAULT_DAILY_CAP), HOUR, id="lowered-hourly-cap"
        ),
        pytest.param(
            Caps(hourly=POINTS_PER_CREATE, daily=POINTS_PER_CREATE), DAY, id="lowered-daily-cap"
        ),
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
    assert build_next_batch(ledger, DEFAULT_CAPS, clock) == JobCompleted(job_id=earlier_job)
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
    assert build_next_batch(ledger, DEFAULT_CAPS, clock) == JobCompleted(job_id=first_job)
    start(ledger, BOB)
    refuse_tokens(pds, write_count=1)

    assert worker.attempt(worker.build()) == ResendNeeded(wait_until=clock.time)


@pytest.mark.parametrize(
    ("responses", "expected_status"),
    [
        pytest.param([], "applied", id="written"),
        pytest.param([httpx.Response(429)], "pending", id="rate-limited"),
    ],
)
def test_cancelling_job_sends_nothing_after_its_batch_is_settled(
    ledger: sqlite3.Connection,
    pds: FakePds,
    clock: FakeClock,
    worker: Worker,
    responses: list[httpx.Response],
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

    assert worker.attempt(worker.build_resend(batch)) == Settled()

    job = ledger.execute("SELECT status, finished_at FROM jobs").fetchone()
    assert job == ("cancelled", to_microseconds(NOW + MINUTE))
    assert read_statuses(ledger, job_id) == {ALICE: expected_status}
    clock.time = NOW + DAY
    assert build_next_batch(ledger, DEFAULT_CAPS, clock) == NothingToDo()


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
