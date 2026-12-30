"""Tests for a worker that writes with the sign-in of the user, over days.

There is no app password, unless a test sets one.
"""

import fcntl
import json
import logging
import sqlite3
from collections.abc import Callable, Iterator
from contextlib import closing
from dataclasses import replace
from datetime import datetime, timedelta
from pathlib import Path

import httpx
import pytest
from fake_oauth import FakeOAuthServer
from fake_pds import FakeBluesky, Fault, ReceivedRequest
from test_worker import (
    ALICE,
    BOB,
    CAROL,
    HOUR,
    LIST,
    MINUTE,
    NOW,
    SECOND,
    SIGN_IN,
    WRITE,
    ScriptedClock,
    act_before,
    find_listing_times,
    find_requests,
    make_dids,
    make_settings,
    read_job_status,
    read_outcomes,
    read_worker_error,
    read_write_subjects,
    revert,
    run_until,
    start,
    watch_worker_error,
)

from bluesky_blocker.account_connection import connect_account, disconnect_account
from bluesky_blocker.cli import run
from bluesky_blocker.config import DATA_DIRECTORY_VARIABLE
from bluesky_blocker.jobs import cancel_job
from bluesky_blocker.ledger import open_ledger
from bluesky_blocker.oauth import OAuthSession, read_code
from bluesky_blocker.session_file import SESSION_DIRECTORY, SESSION_FILE, SessionFile
from bluesky_blocker.worker import LEDGER_FILE, Worker

WEEK = timedelta(weeks=1)


@pytest.fixture
def clock() -> ScriptedClock:
    return ScriptedClock(NOW)


@pytest.fixture
def server(clock: ScriptedClock) -> FakeOAuthServer:
    return FakeOAuthServer(FakeBluesky(clock), clock)


@pytest.fixture
def bluesky(server: FakeOAuthServer) -> FakeBluesky:
    return server.bluesky


@pytest.fixture
def ledger(tmp_path: Path) -> Iterator[sqlite3.Connection]:
    """Return a connection of its own, as a command has, to a ledger without an account."""
    with closing(open_ledger(tmp_path / LEDGER_FILE, NOW)) as connection:
        yield connection


@pytest.fixture
def session_file(tmp_path: Path) -> SessionFile:
    return SessionFile(tmp_path)


@pytest.fixture
def sign_in(
    ledger: sqlite3.Connection,
    session_file: SessionFile,
    server: FakeOAuthServer,
    clock: ScriptedClock,
) -> Callable[[], OAuthSession]:
    """Return a function that signs in the owner, as the command does."""

    def run_command() -> OAuthSession:
        return connect_account(
            ledger,
            session_file,
            server.make_client(),
            clock,
            FakeBluesky.did,
            lambda pending: read_code(pending, server.approve(pending.link)),
        )

    return run_command


def make_worker(
    directory: Path,
    server: FakeOAuthServer,
    clock: ScriptedClock,
    *,
    app_password: str | None = None,
    hourly_cap: int = 4_500,
) -> Worker:
    settings = make_settings(directory, app_password=app_password, hourly_cap=hourly_cap)
    return Worker(settings, server.make_client(), clock)


@pytest.fixture
def worker(tmp_path: Path, server: FakeOAuthServer, clock: ScriptedClock) -> Worker:
    return make_worker(tmp_path, server, clock)


def count_refreshes(server: FakeOAuthServer) -> int:
    return [form.get("grant_type") for _, form in server.forms].count("refresh_token")


def add_preview_task(directory: Path, server: FakeOAuthServer, clock: ScriptedClock) -> None:
    accounts_path = directory / "accounts.txt"
    accounts_path.write_text(f"{CAROL}\n", encoding="utf-8")
    arguments = ["preview", "--dids", str(accounts_path), "--background"]
    environment = {DATA_DIRECTORY_VARIABLE: str(directory)}
    assert run(arguments, environment, server.make_client(), clock) == 0


def expire_access(server: FakeOAuthServer) -> None:
    """Refuse the access token, although its session goes on."""
    for session in server._sessions:
        session.access_expires_at = NOW


def test_job_is_completed_with_the_sign_in(
    ledger: sqlite3.Connection,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    worker: Worker,
    sign_in: Callable[[], OAuthSession],
) -> None:
    sign_in()
    job_id = start(ledger, ALICE, BOB)

    run_until(worker, clock, clock.time + 5 * MINUTE)

    assert read_job_status(ledger, job_id) == "completed"
    assert sorted(bluesky.blocks.values()) == [ALICE, BOB]
    assert find_requests(bluesky, SIGN_IN) == []


def test_session_is_renewed_during_a_job_of_a_day(
    tmp_path: Path,
    ledger: sqlite3.Connection,
    server: FakeOAuthServer,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    session_file: SessionFile,
    sign_in: Callable[[], OAuthSession],
) -> None:
    first_session = sign_in()
    job_id = start(ledger, *make_dids(24))
    # One block per hour, so that each needs a new token.
    worker = make_worker(tmp_path, server, clock, hourly_cap=3)

    run_until(worker, clock, NOW + 25 * HOUR)

    assert read_job_status(ledger, job_id) == "completed"
    assert len(find_requests(bluesky, WRITE)) == 24
    assert count_refreshes(server) >= 20
    # Each token was renewed before the server refused it.
    outcomes = ledger.execute("SELECT DISTINCT outcome FROM batches").fetchall()
    assert outcomes == [("applied",)]
    session = session_file.read()
    assert session is not None
    assert server.live_refresh_tokens == [session.refresh_token]
    # The renewals do not make the session last longer.
    assert session.ends_at == first_session.ends_at


def test_refused_token_is_renewed_without_a_look_at_the_records(
    ledger: sqlite3.Connection,
    server: FakeOAuthServer,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    worker: Worker,
    sign_in: Callable[[], OAuthSession],
) -> None:
    sign_in()
    expire_access(server)
    job_id = start(ledger, ALICE)

    run_until(worker, clock, clock.time + 5 * MINUTE)

    assert read_job_status(ledger, job_id) == "completed"
    assert count_refreshes(server) == 1
    outcomes = [outcome for (outcome,) in ledger.execute("SELECT outcome FROM batches")]
    assert outcomes == ["token_refused", "applied"]
    assert find_requests(bluesky, "com.atproto.repo.getRecord") == []


def test_worker_waits_for_the_first_sign_in(
    ledger: sqlite3.Connection,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    worker: Worker,
    sign_in: Callable[[], OAuthSession],
) -> None:
    errors = watch_worker_error(clock, ledger, NOW + MINUTE)
    clock.at(NOW + HOUR, sign_in)
    clock.at(NOW + HOUR + MINUTE, lambda: start(ledger, ALICE, now=clock.time))

    run_until(worker, clock, NOW + 2 * HOUR)

    assert errors == ["The ledger has no account. Run `bluesky-blocker sign-in HANDLE`"]
    assert list(bluesky.blocks.values()) == [ALICE]
    assert read_worker_error(ledger) == (None, None)


def test_account_followed_during_a_pause_is_not_blocked(
    ledger: sqlite3.Connection,
    server: FakeOAuthServer,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    worker: Worker,
    sign_in: Callable[[], OAuthSession],
) -> None:
    sign_in()
    job_id = start(ledger, ALICE, BOB)
    # The first write finds out that the user has removed the program at Bluesky.
    act_before(bluesky, LIST, 1, server.end_all_sessions)
    errors = watch_worker_error(clock, ledger, NOW + HOUR)
    clock.at(NOW + 90 * MINUTE, lambda: bluesky.follow(BOB))
    clock.at(NOW + 2 * HOUR, sign_in)

    run_until(worker, clock, NOW + 3 * HOUR)

    (error,) = errors
    assert error == "The sign-in has ended. Run `bluesky-blocker sign-in` to continue"
    assert read_outcomes(ledger, job_id) == {ALICE: "applied", BOB: "following"}
    assert read_write_subjects(bluesky) == [[ALICE]]
    assert read_job_status(ledger, job_id) == "completed"
    assert read_worker_error(ledger) == (None, None)


def test_job_that_has_sent_everything_is_completed_without_a_sign_in(
    ledger: sqlite3.Connection,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    session_file: SessionFile,
    worker: Worker,
    sign_in: Callable[[], OAuthSession],
) -> None:
    sign_in()
    job_id = start(ledger, ALICE)
    act_before(bluesky, WRITE, 1, session_file.delete)

    run_until(worker, clock, NOW + HOUR)

    assert list(bluesky.blocks.values()) == [ALICE]
    assert read_job_status(ledger, job_id) == "completed"
    assert read_worker_error(ledger) == (None, None)


@pytest.mark.usefixtures("without_ties")
def test_paused_worker_sends_nothing(
    ledger: sqlite3.Connection,
    server: FakeOAuthServer,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    worker: Worker,
    sign_in: Callable[[], OAuthSession],
) -> None:
    sign_in()
    server.end_all_sessions()
    start(ledger, ALICE)
    counts: list[tuple[int, int]] = []
    for time in (NOW + HOUR, NOW + 40 * HOUR):
        clock.at(time, lambda: counts.append((len(bluesky.requests), len(server.forms))))

    run_until(worker, clock, NOW + 41 * HOUR)

    assert counts[0] == counts[1]


def test_sign_in_that_reaches_its_end_pauses_the_job(
    tmp_path: Path,
    ledger: sqlite3.Connection,
    server: FakeOAuthServer,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    session_file: SessionFile,
    sign_in: Callable[[], OAuthSession],
) -> None:
    session = sign_in()
    # Two weeks have passed, except for the last two hours.
    with session_file.lock():
        session_file.write(replace(session, started_at=clock.time - 2 * WEEK + 2 * HOUR))
    dids = make_dids(5)
    job_id = start(ledger, *dids)
    worker = make_worker(tmp_path, server, clock, hourly_cap=3)
    statuses: list[str] = []
    clock.at(NOW + 3 * HOUR, lambda: statuses.append(read_job_status(ledger, job_id)))
    write_counts: list[int] = []
    clock.at(NOW + 3 * HOUR, lambda: write_counts.append(len(find_requests(bluesky, WRITE))))
    # The last listing is not old yet, but it does not know this follow.
    clock.at(NOW + 3 * HOUR, lambda: bluesky.follow(dids[-1]))
    clock.at(NOW + 200 * MINUTE, sign_in)

    run_until(worker, clock, NOW + 12 * HOUR)

    assert statuses == ["running"]
    assert 1 <= write_counts[0] <= 3
    assert read_job_status(ledger, job_id) == "completed"
    assert sorted(bluesky.blocks.values()) == dids[:-1]


@pytest.mark.parametrize("has_task", [False, True])
def test_batch_without_a_result_is_given_up_two_hours_after_a_sign_in_ends(
    tmp_path: Path,
    ledger: sqlite3.Connection,
    server: FakeOAuthServer,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    worker: Worker,
    sign_in: Callable[[], OAuthSession],
    has_task: bool,
) -> None:
    sign_in()
    job_id = start(ledger, ALICE, BOB)

    def lose_request_and_session(request: ReceivedRequest) -> None:
        if request.method == WRITE and server.live_refresh_tokens:
            bluesky.fail_next(Fault.DROP_REQUEST)
            server.end_all_sessions()

    bluesky.before_request = lose_request_and_session
    sign_in_time = NOW + 30 * MINUTE

    def return_to_program() -> None:
        bluesky.before_request = None
        bluesky.follow(BOB)
        sign_in()

    clock.at(sign_in_time, return_to_program)
    errors = watch_worker_error(clock, ledger, NOW + 20 * MINUTE, NOW + 50 * MINUTE)
    if has_task:
        # The listing for the task knows the follow, but the batch that is in flight does not.
        clock.at(NOW + 40 * MINUTE, lambda: add_preview_task(tmp_path, server, clock))

    run_until(worker, clock, NOW + 4 * HOUR)

    assert errors[0] == "The sign-in has ended. Run `bluesky-blocker sign-in` to continue"
    assert errors[1] is not None
    assert "sign-in" not in errors[1]
    first_write, second_write = find_requests(bluesky, WRITE)
    assert second_write.time - first_write.time >= 2 * HOUR
    assert read_write_subjects(bluesky) == [[ALICE, BOB], [ALICE]]
    assert read_outcomes(ledger, job_id) == {ALICE: "applied", BOB: "following"}


def test_batch_that_arrives_late_during_a_pause_is_not_sent_twice(
    ledger: sqlite3.Connection,
    server: FakeOAuthServer,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    worker: Worker,
    sign_in: Callable[[], OAuthSession],
) -> None:
    sign_in()
    job_id = start(ledger, ALICE, BOB)

    def hold_request_and_end_session() -> None:
        bluesky.fail_next(Fault.HOLD_REQUEST)
        server.end_all_sessions()

    act_before(bluesky, WRITE, 1, hold_request_and_end_session)
    clock.at(NOW + HOUR, bluesky.carry_out_held_request)
    clock.at(NOW + 90 * MINUTE, sign_in)

    run_until(worker, clock, NOW + 4 * HOUR)

    assert sorted(bluesky.blocks.values()) == [ALICE, BOB]
    assert len(find_requests(bluesky, WRITE)) == 1
    assert read_job_status(ledger, job_id) == "completed"


def test_job_can_be_cancelled_during_a_pause(
    ledger: sqlite3.Connection,
    server: FakeOAuthServer,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    worker: Worker,
    sign_in: Callable[[], OAuthSession],
) -> None:
    sign_in()
    job_id = start(ledger, ALICE)
    act_before(bluesky, LIST, 1, server.end_all_sessions)
    clock.at(NOW + HOUR, lambda: cancel_job(ledger, job_id, clock.time))
    errors = watch_worker_error(clock, ledger, NOW + 30 * MINUTE, NOW + 90 * MINUTE)

    run_until(worker, clock, NOW + 2 * HOUR)

    assert read_job_status(ledger, job_id) == "cancelled"
    assert errors[0] is not None
    assert errors[1] is None


def test_revert_also_continues_after_a_pause(
    ledger: sqlite3.Connection,
    server: FakeOAuthServer,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    tmp_path: Path,
    sign_in: Callable[[], OAuthSession],
) -> None:
    sign_in()
    job_id = start(ledger, ALICE, BOB)
    run_until(make_worker(tmp_path, server, clock), clock, clock.time + 5 * MINUTE)
    revert_id = revert(ledger, job_id, clock.time)
    server.end_all_sessions()
    clock.at(NOW + 2 * HOUR, sign_in)

    run_until(make_worker(tmp_path, server, clock), clock, NOW + 3 * HOUR)

    assert bluesky.blocks == {}
    assert read_job_status(ledger, revert_id) == "completed"


def test_lost_answer_to_a_renewal_asks_for_a_new_sign_in(
    tmp_path: Path,
    ledger: sqlite3.Connection,
    server: FakeOAuthServer,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    session_file: SessionFile,
    worker: Worker,
    sign_in: Callable[[], OAuthSession],
    capsys: pytest.CaptureFixture[str],
) -> None:
    sign_in()
    expire_access(server)
    server.lost_answers = {"token"}
    job_id = start(ledger, ALICE)
    clock.at(NOW + 2 * HOUR, sign_in)
    documents: list[dict[str, dict[str, str]]] = []

    def read_status() -> None:
        environment = {DATA_DIRECTORY_VARIABLE: str(tmp_path)}
        assert run(["status", "--json"], environment, server.make_client(), clock) == 0
        documents.append(json.loads(capsys.readouterr().out))

    clock.at(NOW + HOUR, read_status)

    run_until(worker, clock, NOW + 3 * HOUR)

    (document,) = documents
    assert datetime.fromisoformat(document["sign_in"]["ends_at"]) < NOW + HOUR
    assert "sign-in has ended" in document["worker"]["problem"]
    assert read_job_status(ledger, job_id) == "completed"


def test_outage_during_a_renewal_does_not_end_the_session(
    ledger: sqlite3.Connection,
    server: FakeOAuthServer,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    worker: Worker,
    sign_in: Callable[[], OAuthSession],
) -> None:
    sign_in()
    expire_access(server)
    server.answers["token"] = httpx.Response(503)
    job_id = start(ledger, ALICE)
    errors = watch_worker_error(clock, ledger, clock.time + 5 * SECOND)

    run_until(worker, clock, NOW + 5 * MINUTE)

    assert errors[0] is not None
    assert "HTTP 503" in errors[0]
    assert read_job_status(ledger, job_id) == "completed"


class Killed(BaseException):
    """The worker ends at once, as after SIGKILL."""


@pytest.mark.parametrize("is_saved", [False, True])
def test_worker_killed_during_a_renewal_goes_on_or_asks_for_a_sign_in(
    tmp_path: Path,
    ledger: sqlite3.Connection,
    server: FakeOAuthServer,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    worker: Worker,
    sign_in: Callable[[], OAuthSession],
    monkeypatch: pytest.MonkeyPatch,
    is_saved: bool,
) -> None:
    sign_in()
    expire_access(server)
    job_id = start(ledger, ALICE)
    write = SessionFile.write

    def write_and_die(self: SessionFile, session: OAuthSession) -> None:
        if is_saved:
            write(self, session)
        raise Killed

    with monkeypatch.context() as patch:
        patch.setattr(SessionFile, "write", write_and_die)
        with pytest.raises(Killed):
            worker.run()

    errors = watch_worker_error(clock, ledger, NOW + HOUR)
    clock.at(NOW + 90 * MINUTE, sign_in)
    run_until(make_worker(tmp_path, server, clock), clock, NOW + 3 * HOUR)

    assert (errors == [None]) == is_saved
    assert read_job_status(ledger, job_id) == "completed"
    assert list(bluesky.blocks.values()) == [ALICE]


def test_nobody_else_can_use_the_session_during_a_renewal(
    tmp_path: Path,
    ledger: sqlite3.Connection,
    server: FakeOAuthServer,
    clock: ScriptedClock,
    worker: Worker,
    sign_in: Callable[[], OAuthSession],
) -> None:
    sign_in()
    expire_access(server)
    start(ledger, ALICE)
    lock_path = tmp_path / SESSION_DIRECTORY / "session.lock"
    was_locked: list[bool] = []

    def try_lock(name: str) -> None:
        with lock_path.open("a") as lock_file:
            try:
                fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                was_locked.append(True)
            else:
                was_locked.append(False)

    server.before_form = try_lock

    run_until(worker, clock, NOW + 5 * MINUTE)

    assert was_locked == [True]


def test_new_sign_in_during_a_job_takes_over(
    tmp_path: Path,
    ledger: sqlite3.Connection,
    server: FakeOAuthServer,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    session_file: SessionFile,
    sign_in: Callable[[], OAuthSession],
) -> None:
    sign_in()
    job_id = start(ledger, *make_dids(6))
    clock.at(NOW + 150 * MINUTE, sign_in)
    errors = watch_worker_error(clock, ledger, *(NOW + number * HOUR for number in range(1, 7)))

    run_until(make_worker(tmp_path, server, clock, hourly_cap=3), clock, NOW + 7 * HOUR)

    assert read_job_status(ledger, job_id) == "completed"
    assert errors == [None] * 6
    session = session_file.read()
    assert session is not None
    assert server.live_refresh_tokens == [session.refresh_token]


def test_app_password_is_used_only_without_a_sign_in(
    tmp_path: Path,
    ledger: sqlite3.Connection,
    server: FakeOAuthServer,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    session_file: SessionFile,
    sign_in: Callable[[], OAuthSession],
) -> None:
    sign_in()
    server.end_all_sessions()
    job_id = start(ledger, ALICE)
    worker = make_worker(tmp_path, server, clock, app_password=bluesky.app_password)
    errors = watch_worker_error(clock, ledger, NOW + HOUR)
    clock.at(
        NOW + 2 * HOUR,
        lambda: disconnect_account(ledger, session_file, server.make_client(), clock),
    )
    sign_in_counts: list[int] = []
    clock.at(NOW + HOUR, lambda: sign_in_counts.append(len(find_requests(bluesky, SIGN_IN))))

    run_until(worker, clock, NOW + 3 * HOUR)

    assert errors[0] is not None
    assert sign_in_counts == [0]
    # The user has ended the sign-in, and has left the password in the settings.
    assert len(find_requests(bluesky, SIGN_IN)) == 1
    assert read_job_status(ledger, job_id) == "completed"


@pytest.mark.parametrize("problem", ["missing", "damaged", "other account"])
def test_unusable_sign_in_asks_for_a_new_one(
    tmp_path: Path,
    ledger: sqlite3.Connection,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    session_file: SessionFile,
    worker: Worker,
    sign_in: Callable[[], OAuthSession],
    problem: str,
) -> None:
    session = sign_in()
    path = tmp_path / SESSION_DIRECTORY / SESSION_FILE
    if problem == "missing":
        path.unlink()
    elif problem == "damaged":
        path.write_text("damaged", encoding="ascii")
    else:
        other_account = replace(session.account, did="did:plc:other")
        with session_file.lock():
            session_file.write(replace(session, account=other_account))
    job_id = start(ledger, ALICE)
    errors = watch_worker_error(clock, ledger, NOW + HOUR)
    clock.at(NOW + 2 * HOUR, sign_in)

    run_until(worker, clock, NOW + 3 * HOUR)

    assert errors[0] is not None
    assert "Run `bluesky-blocker sign-in`" in errors[0]
    assert "did:" not in errors[0]
    assert read_job_status(ledger, job_id) == "completed"


def test_pause_is_remembered_after_a_restart(
    tmp_path: Path,
    ledger: sqlite3.Connection,
    server: FakeOAuthServer,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    worker: Worker,
    sign_in: Callable[[], OAuthSession],
) -> None:
    sign_in()
    job_id = start(ledger, ALICE, BOB)
    act_before(bluesky, LIST, 2, server.end_all_sessions)
    run_until(worker, clock, NOW + HOUR)
    bluesky.follow(BOB)
    sign_in()

    run_until(make_worker(tmp_path, server, clock), clock, NOW + 2 * HOUR)

    assert len(find_listing_times(bluesky)) >= 2
    assert read_outcomes(ledger, job_id) == {ALICE: "applied", BOB: "following"}


def test_task_is_carried_out_during_a_pause(
    ledger: sqlite3.Connection,
    server: FakeOAuthServer,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    worker: Worker,
    sign_in: Callable[[], OAuthSession],
    tmp_path: Path,
) -> None:
    sign_in()
    server.end_all_sessions()
    start(ledger, ALICE)
    clock.at(NOW + HOUR, lambda: add_preview_task(tmp_path, server, clock))

    def fail_listings(request: ReceivedRequest) -> None:
        if request.method == LIST and NOW + HOUR <= clock.time < NOW + 90 * MINUTE:
            bluesky.fail_next(httpx.Response(503))

    # Nothing changes in the ledger when the outage ends, but the task still waits.
    bluesky.before_request = fail_listings

    run_until(worker, clock, NOW + 2 * HOUR)

    assert ledger.execute("SELECT status FROM tasks").fetchall() == [("done",)]
    assert bluesky.blocks == {}


def test_secrets_are_not_in_the_messages_or_the_ledger(
    tmp_path: Path,
    ledger: sqlite3.Connection,
    server: FakeOAuthServer,
    bluesky: FakeBluesky,
    clock: ScriptedClock,
    session_file: SessionFile,
    worker: Worker,
    sign_in: Callable[[], OAuthSession],
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG, logger="bluesky_blocker")
    sessions = [sign_in()]
    expire_access(server)
    start(ledger, ALICE)
    act_before(bluesky, WRITE, 1, lambda: bluesky.fail_next(httpx.Response(502)))

    run_until(worker, clock, NOW + 10 * MINUTE)

    last_session = session_file.read()
    assert last_session is not None
    sessions.append(last_session)
    assert "completed" in caplog.text
    ledger_bytes = b"".join(path.read_bytes() for path in tmp_path.glob(f"{LEDGER_FILE}*"))
    for session in sessions:
        for secret in (session.access_token, session.refresh_token, session.key.to_pem()):
            assert secret not in caplog.text
            assert secret.encode() not in ledger_bytes
