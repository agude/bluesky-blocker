"""Tests for the operations that a caller leaves to the worker."""

import json
import sqlite3
from collections.abc import Callable, Iterator
from contextlib import closing, nullcontext
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from typing import Any

import httpx
import pytest
from fake_app_view import LIKES, POSTS, RELATIONSHIPS, make_post
from fake_clock import FakeClock
from fake_oauth import sign_in_earlier
from fake_pds import FakeBluesky, FakePds, Fault, ReceivedRequest

from bluesky_blocker import worker as worker_module
from bluesky_blocker.candidates import CandidatesError
from bluesky_blocker.config import DEFAULT_DAILY_CAP, DEFAULT_HOURLY_CAP, Settings
from bluesky_blocker.exclusions import Choice
from bluesky_blocker.job_posts import list_job_posts
from bluesky_blocker.jobs import (
    AccountLists,
    JobStateError,
    cancel_job,
    set_choices,
    start_job,
)
from bluesky_blocker.ledger import UnknownTaskError, bind_owner, open_ledger, transaction
from bluesky_blocker.operations import (
    MAXIMUM_COLLECTION_POSTS,
    CollectPostsRequest,
    CollectRequest,
    PreviewRequest,
    Request,
    RerunRequest,
    ResumeRequest,
    RevertRequest,
    StartRequest,
)
from bluesky_blocker.tasks import Task, add_task, carry_out_task, list_tasks, read_task
from bluesky_blocker.worker import LEDGER_FILE, Worker

NOW = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
MINUTE = timedelta(minutes=1)
HOUR = timedelta(hours=1)
ALICE = "did:plc:alice"
BOB = "did:plc:bob"
CAROL = "did:plc:carol"
CANDIDATES_FILE = Path(__file__).parent / "fixtures" / "candidates-v1.json"
LIST = "com.atproto.repo.listRecords"
WRITE = "com.atproto.repo.applyWrites"
POST_URL = "https://bsky.app/profile/did:plc:author/post/3aaaaaaaaaaaa"
POST_URI = "at://did:plc:author/app.bsky.feed.post/3aaaaaaaaaaaa"
UNAVAILABLE = httpx.Response(503)
NO_LISTS = AccountLists(followed_dids=frozenset(), block_records={})


class Killed(BaseException):
    """The process ends here, as if by `kill -9`."""


class ActingClock(FakeClock):
    """A clock that acts at set times during a sleep."""

    def __init__(self, time: datetime) -> None:
        super().__init__(time)
        self._actions: list[tuple[datetime, Callable[[], object]]] = []

    def at(self, time: datetime, action: Callable[[], object]) -> None:
        self._actions.append((time, action))
        self._actions.sort(key=lambda timed: timed[0])

    def sleep(self, seconds: float) -> None:
        end = self.time + timedelta(seconds=seconds)
        while self._actions and self._actions[0][0] <= end:
            time, action = self._actions.pop(0)
            self.time = max(self.time, time)
            action()
        self.time = max(self.time, end)


@pytest.fixture
def clock() -> ActingClock:
    return ActingClock(NOW)


@pytest.fixture
def bluesky(clock: ActingClock, tmp_path: Path) -> FakeBluesky:
    """Return the server, after a sign-in for the workers of the test."""
    bluesky = FakeBluesky(clock)
    sign_in_earlier(bluesky, clock, tmp_path)
    return bluesky


@pytest.fixture
def ledger(tmp_path: Path) -> Iterator[sqlite3.Connection]:
    with closing(open_ledger(tmp_path / LEDGER_FILE, NOW)) as connection:
        bind_owner(connection, FakePds.did)
        yield connection


def run_worker(
    directory: Path,
    bluesky: FakeBluesky,
    clock: ActingClock,
    *,
    until: datetime,
    hourly_cap: int = DEFAULT_HOURLY_CAP,
    maximum_job_size: int = 10_000,
    maximum_search_size: int = 100_000,
) -> None:
    settings = Settings(
        hourly_cap=hourly_cap,
        daily_cap=DEFAULT_DAILY_CAP,
        data_directory=directory,
        maximum_job_size=maximum_job_size,
        maximum_search_size=maximum_search_size,
    )
    worker = Worker(settings, bluesky.make_client(), clock)
    clock.at(until, worker.request_stop)
    worker.run()


def preview(*entries: str) -> PreviewRequest:
    return PreviewRequest(text="\n".join(entries), is_plain_list=True)


def count_listings(bluesky: FakeBluesky, kind: str = "block") -> int:
    return sum(
        request.method == LIST
        and request.parameters["collection"].endswith(kind)
        and "cursor" not in request.parameters
        for request in bluesky.requests
    )


def read_result(ledger: sqlite3.Connection, task_id: int) -> Any:
    task = read_task(ledger, task_id)
    assert task.status == "done", task.error
    return task.result


def read_error_name(ledger: sqlite3.Connection, task_id: int) -> Any:
    task = read_task(ledger, task_id)
    assert task.status == "failed"
    assert task.error is not None
    return task.error["name"]


def test_every_operation_can_be_left_to_the_worker(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ActingClock
) -> None:
    """A caller previews, starts, cancels, resumes, and reverts, and only reads the ledger."""
    bluesky.other_handles["bob.example"] = BOB
    bluesky.follow(CAROL)
    task_ids: list[int] = []

    def add(request: Request) -> Callable[[], None]:
        return lambda: task_ids.append(add_task(ledger, request, clock.time))

    clock.at(NOW + 1 * MINUTE, add(preview(ALICE, "bob.example", CAROL)))
    clock.at(NOW + 2 * MINUTE, add(StartRequest(job_id=1, expected_count=2)))
    clock.at(NOW + 3 * MINUTE, add(RevertRequest(job_id=1)))
    clock.at(NOW + 4 * MINUTE, add(StartRequest(job_id=2, expected_count=2)))

    run_worker(tmp_path, bluesky, clock, until=NOW + 5 * MINUTE)

    previewed, started, reverted, revert_started = (
        read_result(ledger, task_id) for task_id in task_ids
    )
    assert (previewed["job_id"], previewed["accounts_to_block"]) == (1, 2)
    assert [item["did"] for item in previewed["followed"]] == [CAROL]
    assert started == {"job_id": 1, "action": "block", "status": "queued"}
    assert (reverted["target_job_id"], reverted["blocks_to_delete"]) == (1, 2)
    assert revert_started == {"job_id": 2, "action": "revert", "status": "queued"}
    written = [request.body["writes"] for request in bluesky.requests if request.method == WRITE]
    assert [len(writes) for writes in written] == [2, 2]
    assert bluesky.blocks == {}


def test_cancelled_job_is_resumed_by_the_worker(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ActingClock
) -> None:
    add_task(ledger, preview(ALICE), NOW)
    run_worker(tmp_path, bluesky, clock, until=NOW + MINUTE)
    start_job(ledger, 1, NO_LISTS, clock.time, expected_count=1)
    cancel_job(ledger, 1, clock.time)

    task_id = add_task(ledger, ResumeRequest(job_id=1), clock.time)
    run_worker(tmp_path, bluesky, clock, until=NOW + 2 * MINUTE)

    assert read_result(ledger, task_id)["status"] == "queued"
    assert list(bluesky.blocks.values()) == [ALICE]


def test_candidates_file_is_previewed_with_its_options(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ActingClock
) -> None:
    bluesky.follow(ALICE)
    text = CANDIDATES_FILE.read_text(encoding="utf-8")
    task_id = add_task(ledger, PreviewRequest(text=text, include_followed=True), NOW)

    run_worker(tmp_path, bluesky, clock, until=NOW + MINUTE)

    result = read_result(ledger, task_id)
    assert result["accounts_to_block"] == len(json.loads(text)["accounts"])
    assert [item["status"] for item in result["followed"]] == ["pending"]
    # The list is in the job now.
    assert ledger.execute("SELECT arguments FROM tasks").fetchall() == [(None,)]


@pytest.mark.usefixtures("without_ties")
def test_tasks_that_wait_together_share_their_requests(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ActingClock
) -> None:
    task_ids = [add_task(ledger, preview(did), NOW) for did in (ALICE, BOB, CAROL)]

    run_worker(tmp_path, bluesky, clock, until=NOW + MINUTE)

    assert [read_result(ledger, task_id)["job_id"] for task_id in task_ids] == [1, 2, 3]
    assert count_listings(bluesky, "follow") == 1
    assert [method for method, _ in bluesky.app_view.requests] == [RELATIONSHIPS]


def test_waiting_worker_notices_a_task_within_a_second(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ActingClock
) -> None:
    """Somebody waits for it in front of the website."""
    added_at = NOW + MINUTE + timedelta(milliseconds=100)
    clock.at(added_at, lambda: add_task(ledger, preview(ALICE), clock.time))

    def note_time(request: ReceivedRequest) -> None:
        started_at.append(clock.time)

    started_at: list[datetime] = []
    bluesky.before_request = note_time

    run_worker(tmp_path, bluesky, clock, until=NOW + 2 * MINUTE)

    # The first read of the task can take a moment itself.
    assert started_at[0] - added_at <= timedelta(seconds=1.5)


@pytest.mark.usefixtures("without_ties")
def test_no_task_reads_all_blocks(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ActingClock
) -> None:
    """A user can have 100,000 blocks. Each task still knows every change since the last one."""
    bluesky.block(CAROL)
    accounts = preview(ALICE, BOB, CAROL)
    task_ids: list[int] = []

    def add_after(minutes: int, request: Request) -> None:
        clock.at(
            NOW + minutes * MINUTE,
            lambda: task_ids.append(add_task(ledger, request, clock.time)),
        )

    add_after(1, preview(ALICE))
    add_after(2, StartRequest(job_id=1, expected_count=1))
    clock.at(NOW + 3 * MINUTE, lambda: bluesky.follow(BOB))
    add_after(4, accounts)
    add_after(5, RevertRequest(job_id=1))
    add_after(7, StartRequest(job_id=3, expected_count=1))
    add_after(8, accounts)

    run_worker(tmp_path, bluesky, clock, until=NOW + 9 * MINUTE)

    assert (count_listings(bluesky), count_listings(bluesky, "follow")) == (0, 6)
    after_block = read_result(ledger, task_ids[2])
    assert (after_block["accounts_to_block"], after_block["excluded"]["following"]) == (0, 1)
    assert after_block["excluded"]["already_blocked"] == 2
    assert read_result(ledger, task_ids[3])["blocks_to_delete"] == 1
    after_revert = read_result(ledger, task_ids[5])
    assert (after_revert["accounts_to_block"], after_revert["excluded"]["following"]) == (1, 1)
    assert after_revert["excluded"]["already_blocked"] == 1


def test_revert_preview_knows_a_follow_after_the_start_of_another_job(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ActingClock
) -> None:
    """The other job wants the same block, until the user follows the account."""
    task_ids: list[int] = []
    requests: list[Request] = [
        preview(ALICE),
        StartRequest(job_id=1, expected_count=1),
        preview(ALICE, BOB),
        StartRequest(job_id=2, expected_count=1),
        RevertRequest(job_id=1),
    ]

    def add(request: Request) -> Callable[[], None]:
        return lambda: task_ids.append(add_task(ledger, request, clock.time))

    for minute, request in enumerate(requests, start=1):
        clock.at(NOW + minute * MINUTE, add(request))
    clock.at(NOW + 6 * MINUTE, lambda: bluesky.follow(ALICE))
    clock.at(NOW + 7 * MINUTE, add(RevertRequest(job_id=1)))

    run_worker(tmp_path, bluesky, clock, until=NOW + 8 * MINUTE)

    before, after = (read_result(ledger, task_id) for task_id in task_ids[-2:])
    assert (before["blocks_to_delete"], before["blocks_to_hand_over"]) == (0, 1)
    assert (after["blocks_to_delete"], after["blocks_to_hand_over"]) == (1, 0)


def test_start_refuses_a_count_that_has_changed_since_the_preview(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ActingClock
) -> None:
    preview_id = add_task(ledger, preview(BOB, CAROL), NOW)
    clock.at(NOW + MINUTE, lambda: bluesky.block(BOB))
    start_ids: list[int] = []
    clock.at(
        NOW + 2 * MINUTE,
        lambda: start_ids.append(
            add_task(ledger, StartRequest(job_id=1, expected_count=2), clock.time)
        ),
    )

    run_worker(tmp_path, bluesky, clock, until=NOW + 3 * MINUTE)

    assert read_result(ledger, preview_id)["accounts_to_block"] == 2
    error = read_task(ledger, start_ids[0]).error
    assert error is not None
    assert (error["name"], error["actual_count"]) == ("unexpected_count", 1)
    assert list(bluesky.blocks.values()) == [BOB]


def test_started_job_needs_no_listing_of_its_own(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ActingClock
) -> None:
    add_task(ledger, preview(ALICE), NOW)
    clock.at(NOW + MINUTE, lambda: add_task(ledger, StartRequest(job_id=1, expected_count=1), NOW))

    run_worker(tmp_path, bluesky, clock, until=NOW + 2 * MINUTE)

    assert list(bluesky.blocks.values()) == [ALICE]
    assert count_listings(bluesky) == 0


def test_started_task_checks_the_accounts_of_the_other_active_jobs(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ActingClock
) -> None:
    """The first job waits for the rate limit, and the second one goes on without a listing."""
    add_task(ledger, preview(ALICE, BOB), NOW)
    add_task(ledger, preview(CAROL), NOW)
    run_worker(tmp_path, bluesky, clock, until=NOW + MINUTE)
    start_job(ledger, 1, NO_LISTS, clock.time, expected_count=2)
    bluesky.block(BOB)
    add_task(ledger, StartRequest(job_id=2, expected_count=1), clock.time)

    run_worker(tmp_path, bluesky, clock, until=clock.time + MINUTE)

    assert sorted(bluesky.blocks.values()) == [ALICE, BOB, CAROL]
    assert count_listings(bluesky) == 0


def test_failed_task_has_a_named_error_and_does_not_stop_the_others(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ActingClock
) -> None:
    bluesky.other_handles["alice.example"] = ALICE
    add_task(ledger, preview(ALICE, BOB), NOW)
    run_worker(tmp_path, bluesky, clock, until=NOW + MINUTE)
    too_large = add_task(ledger, StartRequest(job_id=1, expected_count=2), clock.time)
    unexpected = add_task(ledger, StartRequest(job_id=1, expected_count=1), clock.time)
    repeated = add_task(ledger, preview(ALICE, "alice.example"), clock.time)
    good = add_task(ledger, preview(CAROL), clock.time)

    run_worker(tmp_path, bluesky, clock, until=NOW + 2 * MINUTE, maximum_job_size=1)

    assert read_error_name(ledger, too_large) == "job_too_large"
    assert read_error_name(ledger, unexpected) == "unexpected_count"
    assert read_error_name(ledger, repeated) == "invalid_input"
    assert read_result(ledger, good)["accounts_to_block"] == 1
    assert bluesky.blocks == {}


@pytest.mark.parametrize("has_active_job", [False, True])
def test_task_survives_an_outage_of_the_listing(
    tmp_path: Path,
    ledger: sqlite3.Connection,
    bluesky: FakeBluesky,
    clock: ActingClock,
    has_active_job: bool,
) -> None:
    if has_active_job:
        add_task(ledger, preview(BOB), NOW)
        run_worker(tmp_path, bluesky, clock, until=NOW + MINUTE)
        add_task(ledger, StartRequest(job_id=1, expected_count=1), clock.time)
    task_id = add_task(ledger, preview(ALICE), clock.time)
    # More failures than one listing allows.
    outage_ends_at = clock.time + HOUR

    def refuse_listings(request: ReceivedRequest) -> None:
        if request.method == LIST and clock.time < outage_ends_at:
            bluesky.fail_next(UNAVAILABLE)

    bluesky.before_request = refuse_listings

    run_worker(tmp_path, bluesky, clock, until=clock.time + 2 * HOUR)

    assert read_result(ledger, task_id)["accounts_to_block"] == 1


def test_handle_that_cannot_be_resolved_does_not_stop_the_worker(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ActingClock
) -> None:
    bluesky.other_handles["odd.example"] = ALICE
    bluesky.app_view.hidden_dids.add(ALICE)

    def refuse_lookups() -> None:
        bluesky.lookup_answers.extend([httpx.Response(400, json={"error": "Odd"})] * 5)
        odd_ids.append(add_task(ledger, preview("odd.example"), clock.time))
        good_ids.append(add_task(ledger, preview(BOB), clock.time))

    odd_ids: list[int] = []
    good_ids: list[int] = []
    clock.at(NOW + MINUTE, refuse_lookups)

    run_worker(tmp_path, bluesky, clock, until=NOW + HOUR)

    assert read_error_name(ledger, odd_ids[0]) == "bluesky_unavailable"
    assert read_result(ledger, good_ids[0])["accounts_to_block"] == 1


def test_killed_worker_carries_out_a_task_only_once(
    tmp_path: Path,
    ledger: sqlite3.Connection,
    bluesky: FakeBluesky,
    clock: ActingClock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The worker is killed after the operation, but before the result is saved."""
    task_id = add_task(ledger, preview(ALICE), NOW)
    ledger.execute(
        """
        CREATE TRIGGER fail_once BEFORE UPDATE ON tasks
        BEGIN SELECT RAISE(ABORT, 'killed'); END
        """
    )
    with pytest.raises(sqlite3.IntegrityError, match="killed"):
        run_worker(tmp_path, bluesky, clock, until=NOW + MINUTE)
    assert ledger.execute("SELECT count(*) FROM jobs").fetchone() == (0,)
    ledger.execute("DROP TRIGGER fail_once")

    # The next worker is killed right after the result is saved.
    def carry_out_and_die(*arguments: Any, **options: Any) -> None:
        carry_out_task(*arguments, **options)
        raise Killed

    monkeypatch.setattr(worker_module, "carry_out_task", carry_out_and_die)
    with pytest.raises(Killed):
        run_worker(tmp_path, bluesky, clock, until=clock.time + MINUTE)
    monkeypatch.undo()
    run_worker(tmp_path, bluesky, clock, until=clock.time + MINUTE)

    assert read_result(ledger, task_id)["job_id"] == 1
    assert ledger.execute("SELECT count(*) FROM jobs").fetchone() == (1,)


@pytest.mark.parametrize("is_batch_unsettled", [False, True])
def test_task_is_carried_out_during_a_rate_limit(
    tmp_path: Path,
    ledger: sqlite3.Connection,
    bluesky: FakeBluesky,
    clock: ActingClock,
    is_batch_unsettled: bool,
) -> None:
    add_task(ledger, preview(ALICE), NOW)
    run_worker(tmp_path, bluesky, clock, until=NOW + MINUTE)
    add_task(ledger, StartRequest(job_id=1, expected_count=1), clock.time)
    # The header has whole seconds.
    reset_at = (clock.time + HOUR).replace(microsecond=0)
    limited = httpx.Response(429, headers={"RateLimit-Reset": str(int(reset_at.timestamp()))})
    # If the result of the first request is unknown, no other batch can be sent before this one.
    answers: list[Fault | httpx.Response] = [limited]
    if is_batch_unsettled:
        answers.insert(0, Fault.DROP_REQUEST)
    write_count = len(answers) + 1

    def answer_write(request: ReceivedRequest) -> None:
        if request.method == WRITE and answers:
            bluesky.fail_next(answers.pop(0))

    bluesky.before_request = answer_write
    added_at = clock.time + 10 * MINUTE
    task_ids: list[int] = []
    clock.at(added_at, lambda: task_ids.append(add_task(ledger, preview(BOB), clock.time)))

    run_worker(tmp_path, bluesky, clock, until=reset_at + 10 * MINUTE)

    task = read_task(ledger, task_ids[0])
    assert task.finished_at is not None
    assert task.finished_at < added_at + MINUTE
    write_times = [request.time for request in bluesky.requests if request.method == WRITE]
    assert len(write_times) == write_count
    assert write_times[-1] >= reset_at
    assert list(bluesky.blocks.values()) == [ALICE]


def test_steady_tasks_do_not_stop_the_jobs(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ActingClock
) -> None:
    add_task(ledger, preview(ALICE), NOW)
    run_worker(tmp_path, bluesky, clock, until=NOW + MINUTE)
    add_task(ledger, StartRequest(job_id=1, expected_count=1), clock.time)
    tasks_left = 50

    def add_next_task(request: ReceivedRequest) -> None:
        # A new task is there each time that the worker has read the account for the last one.
        nonlocal tasks_left
        if request.method == LIST and tasks_left and not bluesky.blocks:
            tasks_left -= 1
            add_task(ledger, preview(BOB), clock.time)

    bluesky.before_request = add_next_task

    run_worker(tmp_path, bluesky, clock, until=clock.time + 10 * MINUTE)

    assert list(bluesky.blocks.values()) == [ALICE]
    assert tasks_left > 40


def test_likers_and_reposters_of_a_post_become_a_preview(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ActingClock
) -> None:
    bluesky.app_view.likers[POST_URI] = {ALICE: "alice.example", BOB: "bob.example"}
    bluesky.app_view.reposters[POST_URI] = {ALICE: "alice.example", CAROL: "handle.invalid"}
    bluesky.follow(BOB)
    request = CollectRequest(url=f"{POST_URL}?ref_src=embed", likers=True, reposters=True)
    task_id = add_task(ledger, request, NOW)

    run_worker(tmp_path, bluesky, clock, until=NOW + MINUTE)

    result = read_result(ledger, task_id)
    assert (result["status"], result["accounts_to_block"]) == ("preview", 2)
    assert result["excluded"]["following"] == 1
    description = f"likers and reposters of {POST_URL}"
    assert ledger.execute("SELECT rule FROM jobs").fetchall() == [(description,)]
    assert ledger.execute("SELECT url, reason FROM posts").fetchall() == [(POST_URL, description)]
    sources = ledger.execute(
        """
        SELECT subject_did, handle, kind FROM items JOIN item_sources ON item_id = items.id
        ORDER BY subject_did, kind
        """
    ).fetchall()
    assert sources == [
        (ALICE, "alice.example", "like"),
        (ALICE, "alice.example", "repost"),
        (BOB, "bob.example", "like"),
        (CAROL, None, "repost"),
    ]
    assert bluesky.blocks == {}


@pytest.mark.parametrize(
    ("url", "uri", "option", "kind"),
    [
        ("https://bsky.app/profile/did:plc:author", "did:plc:author", "followers", "follower"),
        (
            "https://bsky.app/profile/did:plc:author/lists/3b",
            "at://did:plc:author/app.bsky.graph.list/3b",
            "members",
            "member",
        ),
    ],
)
def test_followers_or_members_become_a_preview(
    tmp_path: Path,
    ledger: sqlite3.Connection,
    bluesky: FakeBluesky,
    clock: ActingClock,
    url: str,
    uri: str,
    option: str,
    kind: str,
) -> None:
    getattr(bluesky.app_view, option)[uri] = {ALICE: "alice.example"}
    bluesky.follow(ALICE)
    request = CollectRequest(url=url, include_followed=True, **{option: True})
    task_id = add_task(ledger, request, NOW)

    run_worker(tmp_path, bluesky, clock, until=NOW + MINUTE)

    assert read_result(ledger, task_id)["accounts_to_block"] == 1
    assert ledger.execute("SELECT kind FROM item_sources").fetchall() == [(kind,)]


def test_collection_that_fails_has_a_named_error_and_leaves_no_job(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ActingClock
) -> None:
    people = {ALICE: "alice.example", BOB: "bob.example"}
    bluesky.app_view.likers[POST_URI] = people
    gone_url = POST_URL.replace("3a", "3z")
    requests: list[Request] = [
        CollectRequest(url=gone_url, likers=True),
        CollectRequest(url=POST_URL, likers=True),
        CollectRequest(url=POST_URL, reposters=True),
        preview(CAROL),
    ]
    task_ids = [add_task(ledger, request, NOW) for request in requests]

    run_worker(tmp_path, bluesky, clock, until=NOW + MINUTE, maximum_search_size=1)

    errors = [read_error_name(ledger, task_id) for task_id in task_ids[:3]]
    assert errors == ["page_not_found", "too_many_accounts", "no_accounts"]
    assert read_result(ledger, task_ids[3])["job_id"] == 1


@pytest.mark.parametrize("is_killed", [False, True])
def test_worker_that_ends_while_it_collects_does_the_whole_task_again(
    tmp_path: Path,
    ledger: sqlite3.Connection,
    bluesky: FakeBluesky,
    clock: ActingClock,
    is_killed: bool,
) -> None:
    people = {f"did:web:account-{n}.example": f"account-{n}.example" for n in range(250)}
    bluesky.app_view.likers[POST_URI] = people
    task_id = add_task(ledger, CollectRequest(url=POST_URL, likers=True), NOW)

    def end_worker(method: str) -> None:
        # The post itself is the first request, and the second part of its likers the third.
        if len(bluesky.app_view.requests) == 3:
            if is_killed:
                raise Killed
            worker.request_stop()

    bluesky.app_view.before_request = end_worker
    settings = Settings(
        hourly_cap=DEFAULT_HOURLY_CAP,
        daily_cap=DEFAULT_DAILY_CAP,
        data_directory=tmp_path,
    )
    worker = Worker(settings, bluesky.make_client(), clock)
    with pytest.raises(Killed) if is_killed else nullcontext():
        worker.run()
    assert len(bluesky.app_view.requests) == 3
    assert read_task(ledger, task_id).status == "pending"
    assert ledger.execute("SELECT count(*) FROM jobs").fetchone() == (0,)

    run_worker(tmp_path, bluesky, clock, until=clock.time + MINUTE)

    assert read_result(ledger, task_id)["accounts_to_block"] == 250
    assert ledger.execute("SELECT count(*) FROM jobs").fetchone() == (1,)


def test_jobs_go_on_between_collections(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ActingClock
) -> None:
    add_task(ledger, preview(ALICE), NOW)
    run_worker(tmp_path, bluesky, clock, until=NOW + MINUTE)
    bluesky.app_view.likers[POST_URI] = {BOB: "bob.example"}
    add_task(ledger, StartRequest(job_id=1, expected_count=1), clock.time)
    collect = CollectRequest(url=POST_URL, likers=True)
    task_ids = [add_task(ledger, collect, clock.time) for _ in range(5)]
    collections_before_write: list[int] = []

    def count_collections(request: ReceivedRequest) -> None:
        if request.method == WRITE:
            methods = [method for method, _ in bluesky.app_view.requests]
            collections_before_write.append(methods.count(LIKES))

    bluesky.before_request = count_collections

    run_worker(tmp_path, bluesky, clock, until=clock.time + 5 * MINUTE)

    assert collections_before_write == [1]
    assert [read_result(ledger, task_id)["job_id"] for task_id in task_ids] == [2, 3, 4, 5, 6]


def test_page_above_the_maximum_job_size_still_becomes_a_preview(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ActingClock
) -> None:
    """The user sees how many accounts there are, and can then allow the job to be large."""
    bluesky.app_view.likers[POST_URI] = {ALICE: "alice.example", BOB: "bob.example"}
    task_ids = [add_task(ledger, CollectRequest(url=POST_URL, likers=True), NOW)]
    for minute, allow_large in ((1, False), (2, True)):
        request = StartRequest(job_id=1, expected_count=2, allow_large=allow_large)
        clock.at(
            NOW + minute * MINUTE,
            partial(
                lambda request: task_ids.append(add_task(ledger, request, clock.time)), request
            ),
        )

    run_worker(tmp_path, bluesky, clock, until=NOW + 3 * MINUTE, maximum_job_size=1)

    assert read_result(ledger, task_ids[0])["accounts_to_block"] == 2
    assert read_error_name(ledger, task_ids[1]) == "job_too_large"
    assert read_result(ledger, task_ids[2])["status"] == "queued"
    assert set(bluesky.blocks.values()) == {ALICE, BOB}


@pytest.mark.usefixtures("without_ties")
def test_waiting_task_shows_how_far_the_worker_is(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ActingClock
) -> None:
    people = {f"did:web:account-{n}.example": f"account-{n}.example" for n in range(3_000)}
    bluesky.app_view.likers[POST_URI] = people
    for did in people:
        bluesky.follow(did)
    task_id = add_task(ledger, CollectRequest(url=POST_URL, likers=True), NOW)
    seen: list[tuple[str, int]] = []

    def look(_: object) -> None:
        progress = read_task(ledger, task_id).progress
        if progress is not None and (not seen or seen[-1] != (progress.step, progress.count)):
            seen.append((progress.step, progress.count))

    bluesky.app_view.before_request = look
    bluesky.before_request = look

    run_worker(tmp_path, bluesky, clock, until=NOW + 5 * MINUTE)

    collected = [count for step, count in seen if step == "collecting"]
    listed = [count for step, count in seen if step == "listing"]
    assert [step for step, _ in seen] == ["collecting"] * len(collected) + ["listing"] * len(listed)
    # Often enough for a person, but not after each of the parts.
    assert 2 < len(collected) < 10
    assert 2 < len(listed) < 20
    assert collected == sorted(collected)
    # The follows and the checked accounts are one count, which never goes back.
    assert listed == sorted(listed)
    assert listed[-1] > 3_000
    assert read_task(ledger, task_id).progress is None


def test_outage_while_collecting_fails_only_its_task(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ActingClock
) -> None:
    bluesky.app_view.answers.extend([UNAVAILABLE] * 5)
    collect_id = add_task(ledger, CollectRequest(url=POST_URL, likers=True), NOW)
    preview_id = add_task(ledger, preview(BOB), NOW)

    run_worker(tmp_path, bluesky, clock, until=NOW + HOUR)

    assert read_error_name(ledger, collect_id) == "bluesky_unavailable"
    assert read_result(ledger, preview_id)["accounts_to_block"] == 1


@pytest.mark.parametrize(
    ("request_to_refuse", "error_type"),
    [
        (PreviewRequest(text="{}"), CandidatesError),
        (PreviewRequest(text="[" * 200_000), CandidatesError),
        # Half of a surrogate pair. SQLite cannot store it, and the worker would end each time.
        (
            PreviewRequest(text=CANDIDATES_FILE.read_text().replace("synthetic", "\\ud800")),
            CandidatesError,
        ),
        (RevertRequest(job_id=1, post_url="\ud800"), CandidatesError),
        (preview("not an account"), CandidatesError),
        (CollectRequest(url="https://example.com/", likers=True), CandidatesError),
        (CollectRequest(url=POST_URL), CandidatesError),
        (CollectRequest(url=POST_URL, likers=True, members=True), CandidatesError),
        (CollectPostsRequest(urls=(), likers=True), CandidatesError),
        (CollectPostsRequest(urls=(POST_URL,)), CandidatesError),
        (
            CollectPostsRequest(
                urls=(POST_URL, "https://bsky.app/profile/alice.example"), likers=True
            ),
            CandidatesError,
        ),
        (CollectPostsRequest(urls=(f"{POST_URL}\ud800",), likers=True), CandidatesError),
        (StartRequest(job_id=1, expected_count=1), JobStateError),
        (ResumeRequest(job_id=1), JobStateError),
        (RevertRequest(job_id=1), JobStateError),
    ],
    ids=[
        "file",
        "deep-file",
        "surrogate-in-file",
        "surrogate",
        "list",
        "url",
        "no-kind",
        "wrong-kind",
        "posts-empty",
        "posts-no-kind",
        "posts-non-post",
        "posts-surrogate",
        "start",
        "resume",
        "revert",
    ],
)
def test_request_that_would_fail_anyway_is_not_added(
    ledger: sqlite3.Connection, request_to_refuse: Request, error_type: type[Exception]
) -> None:
    ledger.execute(
        "INSERT INTO jobs (action, status, created_at, started_at) VALUES ('block', 'queued', 0, 0)"
    )

    with pytest.raises(error_type):
        add_task(ledger, request_to_refuse, NOW)

    assert ledger.execute("SELECT count(*) FROM tasks").fetchone() == (0,)


def test_newest_tasks_are_listed_with_all_that_wait(ledger: sqlite3.Connection) -> None:
    for minute in range(4):
        add_task(ledger, preview(ALICE), NOW + minute * MINUTE)
    ledger.execute(
        "UPDATE tasks SET status = 'done', arguments = NULL, result = '{}', finished_at = 1 WHERE id > 1"
    )

    assert [task.task_id for task in list_tasks(ledger, 2)] == [4, 3, 1]


def test_finished_task_still_says_what_was_asked_for(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ActingClock
) -> None:
    """A person who opens the website later must see which page a task was for."""
    bluesky.app_view.likers[POST_URI] = {ALICE: "alice.example"}
    task_id = add_task(ledger, CollectRequest(url=POST_URL, likers=True), NOW)

    run_worker(tmp_path, bluesky, clock, until=NOW + MINUTE)

    task = read_task(ledger, task_id)
    assert task.status == "done"
    assert task.request is not None
    assert (task.request["url"], task.request["likers"]) == (POST_URL, True)


def test_new_task_is_pending(ledger: sqlite3.Connection) -> None:
    task_id = add_task(ledger, preview(ALICE), NOW)

    assert read_task(ledger, task_id) == Task(
        task_id=task_id,
        operation="preview",
        # The list itself can be long, and it is in the job at the end.
        request={"is_plain_list": True, "include_followed": False},
        status=read_task(ledger, task_id).status,
        progress=None,
        result=None,
        error=None,
        created_at=NOW,
        finished_at=None,
    )
    assert read_task(ledger, task_id).status == "pending"
    with pytest.raises(UnknownTaskError):
        read_task(ledger, task_id + 1)


def test_posts_that_cannot_be_read_hold_up_no_job(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ActingClock
) -> None:
    source = {"kind": "like", "post": POST_URL}
    candidates = {
        "format": "bluesky-block-candidates",
        "version": 1,
        "rule": "synthetic rule",
        "targets": [],
        "posts": [{"url": POST_URL, "reason": "synthetic"}],
        "accounts": [{"did": ALICE, "handle": None, "sources": [source]}],
    }
    add_task(ledger, PreviewRequest(text=json.dumps(candidates)), NOW)
    clock.at(
        NOW + MINUTE,
        lambda: add_task(ledger, StartRequest(job_id=1, expected_count=1), clock.time),
    )
    app_view = bluesky.app_view
    app_view.posts[POST_URI] = make_post("did:plc:author", "author.example", "Hello")
    read_times: list[datetime] = []
    blocks_before_the_posts: list[list[str]] = []
    clock.at(
        NOW + 5 * MINUTE, lambda: blocks_before_the_posts.append(list(bluesky.blocks.values()))
    )

    def fail_once(method: str) -> None:
        if method == POSTS:
            read_times.append(clock.time)
            if len(read_times) == 1:
                app_view.answers.append(httpx.Response(502))

    app_view.before_request = fail_once
    # Each task wakes up the worker, which then looks again at what there is to do.
    for minutes in (40, 61):
        clock.at(NOW + minutes * MINUTE, lambda: add_task(ledger, preview(BOB), clock.time))

    run_worker(tmp_path, bluesky, clock, until=NOW + 62 * MINUTE)

    assert blocks_before_the_posts == [[ALICE]]
    assert len(read_times) == 2
    assert read_times[1] - read_times[0] >= HOUR
    assert [post.content.text for post in list_job_posts(ledger, 1)] == ["Hello"]


def test_task_does_not_wait_for_many_posts(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ActingClock
) -> None:
    # Bluesky shows no profile for these handles, so each one takes a request.
    handles = [f"gone-{number}.example" for number in range(24)]
    bluesky.other_handles = dict.fromkeys(handles)
    urls = [f"https://bsky.app/profile/{handle}/post/3a" for handle in handles]
    urls.append(POST_URL)
    bluesky.app_view.posts[POST_URI] = make_post("did:plc:author", "author.example", "Hello")
    with transaction(ledger):
        ledger.execute(
            "INSERT INTO jobs (action, status, created_at) VALUES ('block', 'preview', 1)"
        )
        ledger.executemany(
            "INSERT INTO posts (job_id, url, reason) VALUES (1, ?, '')", ((url,) for url in urls)
        )
    asked_at = NOW + timedelta(seconds=2)
    clock.at(asked_at, lambda: add_task(ledger, preview(BOB), clock.time))

    run_worker(tmp_path, bluesky, clock, until=NOW + MINUTE)

    finished_at = read_task(ledger, 1).finished_at
    assert finished_at is not None
    assert finished_at - asked_at < timedelta(seconds=2)
    assert [post.content.text for post in list_job_posts(ledger, 1)] == ["Hello"]


def test_rerun_creates_new_preview_excluding_existing_blocks(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ActingClock
) -> None:
    bluesky.app_view.likers[POST_URI] = {ALICE: "alice.example"}
    first_task = add_task(ledger, CollectRequest(url=POST_URL, likers=True, reposters=True), NOW)
    run_worker(tmp_path, bluesky, clock, until=NOW + MINUTE)
    first_job_id = read_result(ledger, first_task)["job_id"]
    add_task(ledger, StartRequest(job_id=first_job_id, expected_count=1), NOW + MINUTE)
    run_worker(tmp_path, bluesky, clock, until=NOW + 2 * MINUTE)
    assert set(bluesky.blocks.values()) == {ALICE}

    # A week later: a new liker and a first reposter appear on the same post.
    bluesky.app_view.likers[POST_URI][BOB] = "bob.example"
    bluesky.app_view.reposters[POST_URI] = {CAROL: "carol.example"}
    rerun_task = add_task(ledger, RerunRequest(job_id=first_job_id), NOW + 2 * MINUTE)
    run_worker(tmp_path, bluesky, clock, until=NOW + 3 * MINUTE)

    result = read_result(ledger, rerun_task)
    assert result["job_id"] != first_job_id
    assert result["status"] == "preview"
    assert result["accounts_to_block"] == 2
    assert result["excluded"]["already_blocked"] == 1
    assert set(bluesky.blocks.values()) == {ALICE}


def test_rerun_keeps_deselections_and_does_not_carry_include_followed(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ActingClock
) -> None:
    bluesky.app_view.likers[POST_URI] = {ALICE: "alice.example", BOB: "bob.example"}
    bluesky.follow(BOB)
    first_task = add_task(
        ledger,
        CollectRequest(url=POST_URL, likers=True, include_followed=True),
        NOW,
    )
    run_worker(tmp_path, bluesky, clock, until=NOW + MINUTE)
    first_job_id = read_result(ledger, first_task)["job_id"]
    set_choices(ledger, first_job_id, {ALICE}, Choice.DESELECTED)

    rerun_task = add_task(ledger, RerunRequest(job_id=first_job_id), NOW + MINUTE)
    with pytest.raises(JobStateError, match="already has a rerun waiting"):
        add_task(ledger, RerunRequest(job_id=first_job_id), NOW + MINUTE)

    run_worker(tmp_path, bluesky, clock, until=NOW + 2 * MINUTE)

    result = read_result(ledger, rerun_task)
    assert result["accounts_to_block"] == 0
    assert result["excluded"]["deselected"] == 1
    assert result["excluded"]["following"] == 1


def test_rerun_fails_cleanly_when_sources_disappear_before_running(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ActingClock
) -> None:
    bluesky.app_view.likers[POST_URI] = {ALICE: "alice.example"}
    first_task = add_task(ledger, CollectRequest(url=POST_URL, likers=True), NOW)
    run_worker(tmp_path, bluesky, clock, until=NOW + MINUTE)
    first_job_id = read_result(ledger, first_task)["job_id"]
    rerun_task = add_task(ledger, RerunRequest(job_id=first_job_id), NOW + MINUTE)
    with transaction(ledger):
        ledger.execute("DELETE FROM item_sources")
        ledger.execute("DELETE FROM posts")

    run_worker(tmp_path, bluesky, clock, until=NOW + 2 * MINUTE)

    assert read_error_name(ledger, rerun_task) == "job_refused"


def test_collect_posts_combines_multiple_posts_into_one_job(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ActingClock
) -> None:
    second_url = "https://bsky.app/profile/did:plc:author/post/3bbbbbbbbbbbb"
    second_uri = "at://did:plc:author/app.bsky.feed.post/3bbbbbbbbbbbb"
    bluesky.other_handles["author.example"] = "did:plc:author"
    bluesky.follow(CAROL)
    bluesky.app_view.posts[POST_URI] = make_post("did:plc:author", "author.example", "First post")
    bluesky.app_view.posts[second_uri] = make_post("did:plc:author", "author.example", "Second")
    bluesky.app_view.likers[POST_URI] = {ALICE: "alice.example", CAROL: "carol.example"}
    bluesky.app_view.reposters[POST_URI] = {BOB: "bob.example"}
    bluesky.app_view.likers[second_uri] = {BOB: "bob.example"}
    handle_url = "https://bsky.app/profile/author.example/post/3aaaaaaaaaaaa?ref=1"

    task_id = add_task(
        ledger,
        CollectPostsRequest(
            urls=(POST_URL, handle_url, f"{POST_URL}?ref=2", second_url),
            likers=True,
            reposters=True,
            include_followed=True,
        ),
        NOW,
    )
    run_worker(tmp_path, bluesky, clock, until=NOW + MINUTE)

    result = read_result(ledger, task_id)
    assert result["status"] == "preview"
    assert result["accounts_to_block"] == 3
    assert [item["did"] for item in result["followed"]] == [CAROL]
    posts = list_job_posts(ledger, result["job_id"])
    assert [post.url for post in posts] == [POST_URL, second_url]
    assert [post.content.text for post in posts] == ["First post", "Second"]
    (rule,) = ledger.execute("SELECT rule FROM jobs WHERE id = ?", (result["job_id"],)).fetchone()
    assert rule == "likers and reposters of 2 posts"
    sources = ledger.execute(
        """
        SELECT items.subject_did, posts.url, item_sources.kind
        FROM item_sources
        JOIN items ON items.id = item_sources.item_id
        JOIN posts ON posts.id = item_sources.post_id
        ORDER BY items.subject_did, posts.url, item_sources.kind
        """
    ).fetchall()
    assert sources == [
        (ALICE, POST_URL, "like"),
        (BOB, POST_URL, "repost"),
        (BOB, second_url, "like"),
        (CAROL, POST_URL, "like"),
    ]
    task = read_task(ledger, task_id)
    assert task.request is not None
    assert task.request["urls"] == [POST_URL, handle_url, f"{POST_URL}?ref=2", second_url]


def test_collect_posts_single_post_uses_single_post_rule(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ActingClock
) -> None:
    bluesky.app_view.posts[POST_URI] = make_post("did:plc:author", "author.example", "Only one")
    bluesky.app_view.likers[POST_URI] = {ALICE: "alice.example"}
    task_id = add_task(ledger, CollectPostsRequest(urls=(POST_URL,), likers=True), NOW)

    run_worker(tmp_path, bluesky, clock, until=NOW + MINUTE)

    result = read_result(ledger, task_id)
    assert result["accounts_to_block"] == 1
    (rule,) = ledger.execute("SELECT rule FROM jobs WHERE id = ?", (result["job_id"],)).fetchone()
    assert rule == f"likers of {POST_URL}"


def test_collect_posts_enforces_account_limit_and_fails_atomically(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ActingClock
) -> None:
    second_url = "https://bsky.app/profile/did:plc:author/post/3bbbbbbbbbbbb"
    second_uri = "at://did:plc:author/app.bsky.feed.post/3bbbbbbbbbbbb"
    missing_url = "https://bsky.app/profile/did:plc:author/post/3cccccccccccc"
    bluesky.app_view.posts[POST_URI] = make_post("did:plc:author", "author.example", "First")
    bluesky.app_view.posts[second_uri] = make_post("did:plc:author", "author.example", "Second")
    bluesky.app_view.likers[POST_URI] = {ALICE: "alice.example"}
    bluesky.app_view.likers[second_uri] = {BOB: "bob.example"}

    over_limit = add_task(
        ledger, CollectPostsRequest(urls=(POST_URL, second_url), likers=True), NOW
    )
    missing_task = add_task(
        ledger, CollectPostsRequest(urls=(POST_URL, missing_url), likers=True), NOW
    )
    run_worker(tmp_path, bluesky, clock, until=NOW + 2 * MINUTE, maximum_search_size=1)

    assert read_error_name(ledger, over_limit) == "too_many_accounts"
    assert read_error_name(ledger, missing_task) == "page_not_found"
    assert ledger.execute("SELECT count(*) FROM jobs").fetchone() == (0,)


def test_collect_posts_with_no_accounts_saves_nothing(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ActingClock
) -> None:
    second_url = "https://bsky.app/profile/did:plc:author/post/3bbbbbbbbbbbb"
    second_uri = "at://did:plc:author/app.bsky.feed.post/3bbbbbbbbbbbb"
    bluesky.app_view.posts[POST_URI] = make_post("did:plc:author", "author.example", "First")
    bluesky.app_view.posts[second_uri] = make_post("did:plc:author", "author.example", "Second")
    task_id = add_task(ledger, CollectPostsRequest(urls=(POST_URL, second_url), likers=True), NOW)

    run_worker(tmp_path, bluesky, clock, until=NOW + MINUTE)

    assert read_error_name(ledger, task_id) == "no_accounts"
    assert ledger.execute("SELECT count(*) FROM jobs").fetchone() == (0,)


def test_collect_posts_deduplicates_before_fetching_and_upgrades_handle(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ActingClock
) -> None:
    second_url = "https://bsky.app/profile/did:plc:author/post/3bbbbbbbbbbbb"
    second_uri = "at://did:plc:author/app.bsky.feed.post/3bbbbbbbbbbbb"
    bluesky.app_view.posts[POST_URI] = make_post("did:plc:author", "author.example", "First")
    bluesky.app_view.posts[second_uri] = make_post("did:plc:author", "author.example", "Second")
    bluesky.app_view.likers[POST_URI] = {ALICE: "handle.invalid"}
    bluesky.app_view.likers[second_uri] = {ALICE: "alice.example"}

    task_id = add_task(
        ledger,
        CollectPostsRequest(urls=(POST_URL, f"{POST_URL}?ref=2", second_url), likers=True),
        NOW,
    )
    run_worker(tmp_path, bluesky, clock, until=NOW + MINUTE)

    result = read_result(ledger, task_id)
    assert result["accounts_to_block"] == 1
    assert [method for method, _ in bluesky.app_view.requests].count(POSTS) == 2
    assert [method for method, _ in bluesky.app_view.requests].count(LIKES) == 2
    (handle,) = ledger.execute(
        "SELECT handle FROM items WHERE job_id = ? AND subject_did = ?",
        (result["job_id"], ALICE),
    ).fetchone()
    assert handle == "alice.example"


def test_collect_posts_limit_counts_unique_accounts_and_progress_deduplicates(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ActingClock
) -> None:
    urls = []
    for index in range(3):
        key = f"3aaaaaaaaaa{index:02d}"
        uri = f"at://did:plc:author/app.bsky.feed.post/{key}"
        bluesky.app_view.posts[uri] = make_post("did:plc:author", "author.example", f"Post {index}")
        bluesky.app_view.likers[uri] = {ALICE: "alice.example"}
        urls.append(f"https://bsky.app/profile/did:plc:author/post/{key}")

    task_id = add_task(ledger, CollectPostsRequest(urls=tuple(urls), likers=True), NOW)
    seen_counts: list[int] = []

    def record_progress(_: object) -> None:
        progress = read_task(ledger, task_id).progress
        if progress is not None and progress.step == "collecting":
            seen_counts.append(progress.count)

    bluesky.app_view.before_request = record_progress
    run_worker(tmp_path, bluesky, clock, until=NOW + MINUTE, maximum_search_size=1)

    assert read_result(ledger, task_id)["accounts_to_block"] == 1
    assert seen_counts
    assert max(seen_counts) <= 2


def test_collect_posts_reports_plural_error_when_exceeding_limit(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ActingClock
) -> None:
    second_url = "https://bsky.app/profile/did:plc:author/post/3bbbbbbbbbbbb"
    second_uri = "at://did:plc:author/app.bsky.feed.post/3bbbbbbbbbbbb"
    bluesky.app_view.posts[POST_URI] = make_post("did:plc:author", "author.example", "First")
    bluesky.app_view.posts[second_uri] = make_post("did:plc:author", "author.example", "Second")
    bluesky.app_view.likers[POST_URI] = {ALICE: "alice.example"}
    bluesky.app_view.likers[second_uri] = {BOB: "bob.example"}

    task_id = add_task(ledger, CollectPostsRequest(urls=(POST_URL, second_url), likers=True), NOW)
    run_worker(tmp_path, bluesky, clock, until=NOW + MINUTE, maximum_search_size=1)

    task = read_task(ledger, task_id)
    assert task.status == "failed"
    assert task.error is not None
    assert task.error["message"] == "the posts lead to more than 1 accounts"


def test_collect_posts_enforces_maximum_post_count_boundary(
    ledger: sqlite3.Connection,
) -> None:
    urls = tuple(
        f"https://bsky.app/profile/did:plc:author/post/3post{index:04d}"
        for index in range(MAXIMUM_COLLECTION_POSTS + 1)
    )
    at_limit = CollectPostsRequest(urls=urls[:MAXIMUM_COLLECTION_POSTS], likers=True)
    over_limit = CollectPostsRequest(urls=urls, likers=True)

    task_id = add_task(ledger, at_limit, NOW)
    assert read_task(ledger, task_id).status == "pending"
    with pytest.raises(CandidatesError, match=f"at most {MAXIMUM_COLLECTION_POSTS} posts"):
        add_task(ledger, over_limit, NOW)


def test_author_only_collect_posts_checks_in_and_stops(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ActingClock
) -> None:
    urls = []
    for index in range(10):
        key = f"3author{index:04d}"
        uri = f"at://did:plc:author/app.bsky.feed.post/{key}"
        bluesky.app_view.posts[uri] = make_post("did:plc:author", "author.example", f"Post {index}")
        urls.append(f"https://bsky.app/profile/did:plc:author/post/{key}")

    task_id = add_task(ledger, CollectPostsRequest(urls=tuple(urls), author=True), NOW)
    progress_seen: list[int] = []

    def stop_early(_: str) -> None:
        progress = read_task(ledger, task_id).progress
        if progress is not None and progress.step == "collecting":
            progress_seen.append(progress.count)
        if len(bluesky.app_view.requests) == 3:
            worker.request_stop()

    bluesky.app_view.before_request = stop_early
    settings = Settings(
        hourly_cap=DEFAULT_HOURLY_CAP,
        daily_cap=DEFAULT_DAILY_CAP,
        data_directory=tmp_path,
    )
    worker = Worker(settings, bluesky.make_client(), clock)
    worker.run()

    assert len(bluesky.app_view.requests) == 3
    assert progress_seen
    assert read_task(ledger, task_id).status == "pending"


def test_jobs_go_on_between_multi_post_collections(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ActingClock
) -> None:
    add_task(ledger, preview(ALICE), NOW)
    run_worker(tmp_path, bluesky, clock, until=NOW + MINUTE)
    bluesky.app_view.posts[POST_URI] = make_post("did:plc:author", "author.example", "First")
    bluesky.app_view.likers[POST_URI] = {BOB: "bob.example"}
    add_task(ledger, StartRequest(job_id=1, expected_count=1), clock.time)
    collect = CollectPostsRequest(urls=(POST_URL,), likers=True)
    task_ids = [add_task(ledger, collect, clock.time) for _ in range(3)]
    collections_before_write: list[int] = []

    def count_collections(request: ReceivedRequest) -> None:
        if request.method == WRITE:
            methods = [method for method, _ in bluesky.app_view.requests]
            collections_before_write.append(methods.count(LIKES))

    bluesky.before_request = count_collections
    run_worker(tmp_path, bluesky, clock, until=clock.time + 5 * MINUTE)

    assert collections_before_write == [1]
    assert [read_result(ledger, task_id)["job_id"] for task_id in task_ids] == [2, 3, 4]
