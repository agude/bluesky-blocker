"""Tests for finding out whom the user may know, and for showing it with the jobs."""

import sqlite3
from collections.abc import Iterator
from contextlib import closing
from datetime import UTC, datetime, timedelta
from itertools import pairwise
from pathlib import Path

import httpx
import pytest
from fake_app_view import FOLLOWERS, FOLLOWS
from fake_clock import FakeClock
from fake_pds import FakeBluesky, give_up
from test_tasks import POST_URI, POST_URL, ActingClock, run_worker

from bluesky_blocker import ledger as ledger_module
from bluesky_blocker import worker as worker_module
from bluesky_blocker.account_lists import check_accounts
from bluesky_blocker.exclusions import Choice
from bluesky_blocker.jobs import (
    AccountLists,
    ItemFilter,
    NamedAccount,
    TieKind,
    find_items,
    preview_accounts,
    read_item_page,
    set_choices,
)
from bluesky_blocker.ledger import ItemStatus, bind_owner, open_ledger
from bluesky_blocker.limits import Caps
from bluesky_blocker.operations import CollectRequest
from bluesky_blocker.repository import Repository
from bluesky_blocker.status import read_report
from bluesky_blocker.tasks import add_task, read_task
from bluesky_blocker.ties import MINIMUM_SHARED_FOLLOWS, TieReader
from bluesky_blocker.xrpc import UncertainError

NOW = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
MINUTE = timedelta(minutes=1)
DAY = timedelta(days=1)
ALICE = "did:plc:alice"
BOB = "did:plc:bob"
CAROL = "did:plc:carol"
DAVE = "did:plc:dave"
LIKE = "app.bsky.feed.like"
REPOST = "app.bsky.feed.repost"
POST = "app.bsky.feed.post"
FRIENDS = [f"did:plc:friend{number}" for number in range(MINIMUM_SHARED_FOLLOWS)]


@pytest.fixture
def clock() -> ActingClock:
    return ActingClock(NOW)


@pytest.fixture
def bluesky(clock: FakeClock) -> FakeBluesky:
    return FakeBluesky(clock)


@pytest.fixture
def ledger(tmp_path: Path) -> Iterator[sqlite3.Connection]:
    with closing(open_ledger(tmp_path / "state.db", NOW)) as connection:
        bind_owner(connection, FakeBluesky.did)
        yield connection


@pytest.fixture
def reader(ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: FakeClock) -> TieReader:
    client = bluesky.make_client()
    return TieReader(ledger, client, Repository(client, bluesky.origin, bluesky.did), clock)


def read_all(reader: TieReader, clock: FakeClock) -> None:
    while reader.find_next_time() <= clock.time:
        reader.step()


def name_post(did: str, collection: str = POST) -> dict[str, str]:
    return {"uri": f"at://{did}/{collection}/3post", "cid": "synthetic"}


def add_record(bluesky: FakeBluesky, collection: str, **value: object) -> None:
    number = len(bluesky.read_records(collection))
    bluesky.add_record(collection, f"3key{number:05}", {"$type": collection, **value})


def read_ties(ledger: sqlite3.Connection) -> dict[str, dict[str, int]]:
    """Return the numbers of each account that are not zero."""
    rows = ledger.execute("SELECT * FROM ties")
    names = [name for name, *_ in rows.description]
    return {
        did: {name: value for name, value in zip(names[1:], values, strict=True) if value}
        for did, *values in rows
    }


def test_every_public_act_toward_a_person_is_a_tie(
    reader: TieReader, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: FakeClock
) -> None:
    add_record(bluesky, LIKE, subject=name_post(ALICE))
    add_record(bluesky, LIKE, subject=name_post(ALICE))
    add_record(bluesky, LIKE, subject=name_post(bluesky.did))
    # A like of a feed is not one of a person's posts.
    add_record(bluesky, LIKE, subject=name_post(DAVE, "app.bsky.feed.generator"))
    add_record(bluesky, LIKE, subject="malformed")
    add_record(bluesky, REPOST, subject=name_post(BOB))
    add_record(bluesky, POST, text="alone")
    add_record(bluesky, POST, reply={"parent": name_post(BOB), "root": name_post(CAROL)})
    add_record(bluesky, POST, embed={"$type": "app.bsky.embed.record", "record": name_post(CAROL)})
    both = {"$type": "app.bsky.embed.recordWithMedia", "record": {"record": name_post(CAROL)}}
    add_record(bluesky, POST, embed=both)
    bluesky.app_view.followers[bluesky.did] = {ALICE: "alice.example"}

    read_all(reader, clock)

    assert read_ties(ledger) == {
        ALICE: {"follows_user": 1, "likes": 2},
        BOB: {"reposts": 1, "replies": 1},
        CAROL: {"quotes": 2},
    }


def test_circle_needs_several_shared_follows(
    reader: TieReader, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: FakeClock
) -> None:
    for did in [*FRIENDS, "did:plc:gone"]:
        bluesky.follow(did)
    follows = bluesky.app_view.follows
    for did in FRIENDS:
        follows[did] = {ALICE: "alice.example", bluesky.did: "owner.example"}
    for did in FRIENDS[1:]:
        follows[did][BOB] = "bob.example"

    read_all(reader, clock)
    assert read_ties(ledger) == {ALICE: {"shared_follows": MINIMUM_SHARED_FOLLOWS}}

    # A week later, everything is counted again, and not added to the old number.
    follows[FRIENDS[0]] = {BOB: "bob.example"}
    clock.time += timedelta(days=8)
    read_all(reader, clock)
    assert read_ties(ledger)[BOB] == {"shared_follows": MINIMUM_SHARED_FOLLOWS}
    assert ALICE not in read_ties(ledger)


def test_only_new_records_are_read_again(
    reader: TieReader, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: FakeClock
) -> None:
    for _ in range(250):
        add_record(bluesky, LIKE, subject=name_post(ALICE))
    read_all(reader, clock)
    assert read_ties(ledger) == {ALICE: {"likes": 250}}
    bluesky.requests.clear()
    bluesky.app_view.requests.clear()
    add_record(bluesky, LIKE, subject=name_post(ALICE))
    add_record(bluesky, LIKE, subject=name_post(BOB))

    clock.time += timedelta(minutes=16)
    read_all(reader, clock)

    assert read_ties(ledger) == {ALICE: {"likes": 251}, BOB: {"likes": 1}}
    # One each for the likes, the reposts, and the posts.
    assert len(bluesky.requests) == 3
    assert bluesky.app_view.requests == []


def test_failed_request_is_sent_again_without_a_new_beginning(
    reader: TieReader, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: FakeClock
) -> None:
    for _ in range(250):
        add_record(bluesky, LIKE, subject=name_post(ALICE))
    reader.step()
    bluesky.fail_next(httpx.Response(502))

    with pytest.raises(UncertainError):
        reader.step()
    read_all(reader, clock)

    assert read_ties(ledger) == {ALICE: {"likes": 250}}
    cursors = [
        request.parameters.get("cursor")
        for request in bluesky.requests
        if request.parameters["collection"] == LIKE
    ]
    # Three pages with likes, the empty one at the end, and the one that failed.
    assert len(cursors) == 5
    assert cursors.count(None) == 1


def test_refusal_of_a_proxy_does_not_empty_the_circle(
    reader: TieReader, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: FakeClock
) -> None:
    for did in FRIENDS:
        bluesky.follow(did)
        bluesky.app_view.follows[did] = {ALICE: "alice.example"}
    answers = iter([httpx.Response(403)])

    def refuse_once(method: str) -> None:
        if method == FOLLOWS and (answer := next(answers, None)) is not None:
            bluesky.app_view.answers.append(answer)

    bluesky.app_view.before_request = refuse_once

    with pytest.raises(Exception, match="403"):
        read_all(reader, clock)
    read_all(reader, clock)

    assert read_ties(ledger) == {ALICE: {"shared_follows": MINIMUM_SHARED_FOLLOWS}}


def test_ledger_that_is_locked_counts_nothing_twice(
    tmp_path: Path, bluesky: FakeBluesky, clock: FakeClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(ledger_module, "_BUSY_TIMEOUT_SECONDS", 0)
    path = tmp_path / "state.db"
    add_record(bluesky, LIKE, subject=name_post(ALICE))
    client = bluesky.make_client()
    repository = Repository(client, bluesky.origin, bluesky.did)
    with closing(open_ledger(path, NOW)) as ledger, closing(open_ledger(path, NOW)) as other:
        reader = TieReader(ledger, client, repository, clock)
        other.execute("BEGIN IMMEDIATE")
        with pytest.raises(sqlite3.OperationalError):
            read_all(reader, clock)
        other.execute("ROLLBACK")

        read_all(reader, clock)

        assert read_ties(ledger) == {ALICE: {"likes": 1}}


def test_search_knows_at_once_who_follows_the_user(
    ledger: sqlite3.Connection, bluesky: FakeBluesky
) -> None:
    ledger.execute("INSERT INTO ties (did, follows_user, likes) VALUES (?, 1, 3)", (BOB,))
    ledger.execute("INSERT INTO ties (did, follows_user) VALUES (?, 1)", (CAROL,))
    bluesky.app_view.followers[bluesky.did] = {ALICE: "alice.example"}
    client = bluesky.make_client()
    repository = Repository(client, bluesky.origin, bluesky.did)

    check_accounts(ledger, client, repository, {ALICE, BOB}, give_up)

    # Bob has left. Nobody asked about Carol.
    assert read_ties(ledger) == {
        ALICE: {"follows_user": 1},
        BOB: {"likes": 3},
        CAROL: {"follows_user": 1},
    }


# The jobs


@pytest.fixture
def job_id(ledger: sqlite3.Connection, bluesky: FakeBluesky) -> int:
    """Return a preview with a friend, one of the circle, a stranger, a follow, and the user."""
    ledger.executemany(
        "INSERT INTO ties (did, likes, shared_follows) VALUES (?, ?, ?)",
        [(ALICE, 2, 9), (BOB, 0, 5), (CAROL, 7, 7), (bluesky.did, 0, 9)],
    )
    lists = AccountLists(followed_dids=frozenset({CAROL}), block_records={})
    dids = [DAVE, BOB, ALICE, CAROL, bluesky.did]
    accounts = [NamedAccount(did=did) for did in dids]
    return preview_accounts(ledger, accounts, lists, NOW).job_id


def test_accounts_are_listed_by_their_tie(ledger: sqlite3.Connection, job_id: int) -> None:
    def list_dids(tie: TieKind) -> list[str | None]:
        return [item.did for item in read_item_page(ledger, job_id, ItemFilter(tie=tie)).items]

    assert list_dids(TieKind.DIRECT) == [ALICE]
    assert list_dids(TieKind.CIRCLE) == [BOB]
    assert list_dids(TieKind.ANY) == [BOB, ALICE]
    # The user's follow has a stronger protection, and the user knows the user.
    assert list_dids(TieKind.NONE) == [DAVE, CAROL, FakeBluesky.did]
    items = {item.did: item.tie for item in read_item_page(ledger, job_id, ItemFilter()).items}
    tie = items[ALICE]
    assert tie is not None
    assert (tie.likes, tie.shared_follows, tie.follows_user) == (2, 9, False)
    assert (items[CAROL], items[DAVE], items[FakeBluesky.did]) == (None, None, None)


def test_tie_leaves_nobody_out_but_is_counted(ledger: sqlite3.Connection, job_id: int) -> None:
    def count_pending() -> int:
        (job,) = read_report(ledger, Caps(hourly=4500, daily=30000), NOW).jobs
        return job.tie_counts[ItemStatus.PENDING]

    assert count_pending() == 2
    dids = {
        item.did
        for item in read_item_page(ledger, job_id, ItemFilter()).items
        if not item.exclusion
    }
    assert dids == {ALICE, BOB, DAVE}

    summary = set_choices(ledger, job_id, {ALICE}, Choice.DESELECTED)

    assert (summary.accounts_to_block, summary.tie_count, count_pending()) == (2, 1, 1)


def test_only_the_accounts_asked_for_are_found(ledger: sqlite3.Connection, job_id: int) -> None:
    found = find_items(ledger, job_id, {ALICE, DAVE, "did:plc:unknown"})

    assert [(item.did, item.tie is None) for item in found] == [(DAVE, True), (ALICE, False)]


def test_undo_shows_no_ties(ledger: sqlite3.Connection, job_id: int) -> None:
    ledger.execute(
        """
        INSERT INTO jobs (id, action, status, reverts_job_id, created_at)
        VALUES (99, 'revert', 'preview', ?, 1)
        """,
        (job_id,),
    )
    ledger.execute(
        """
        INSERT INTO items (job_id, operation, source_item_id, subject_did, rkey, status)
        SELECT 99, 'delete', id, subject_did, 'key', 'pending' FROM items WHERE subject_did = ?
        """,
        (ALICE,),
    )

    (item,) = read_item_page(ledger, 99, ItemFilter()).items

    assert (item.did, item.tie) == (ALICE, None)
    assert read_item_page(ledger, 99, ItemFilter(tie=TieKind.ANY)).items == ()


# The worker


def test_waiting_worker_finds_ties_but_a_search_goes_first(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ActingClock
) -> None:
    for number in range(100):
        did = f"did:plc:followed{number}"
        bluesky.follow(did)
        bluesky.app_view.follows[did] = {ALICE: "alice.example"}
    bluesky.app_view.likers[POST_URI] = {ALICE: "alice.example"}
    follows_times: list[datetime] = []
    bluesky.app_view.before_request = lambda method: (
        follows_times.append(clock.time) if method == FOLLOWS else None
    )
    task_ids: list[int] = []
    asked_at = NOW + timedelta(seconds=10)
    request = CollectRequest(url=POST_URL, likers=True)
    clock.at(asked_at, lambda: task_ids.append(add_task(ledger, request, clock.time)))

    run_worker(tmp_path, bluesky, clock, until=NOW + 10 * MINUTE)

    task = read_task(ledger, task_ids[0])
    assert task.finished_at is not None
    assert task.finished_at - asked_at < timedelta(seconds=5)
    methods = [method for method, _ in bluesky.app_view.requests]
    assert methods.count(FOLLOWS) == 100
    # One after the other, without a pause. A user can have thousands of them.
    assert follows_times[-1] - NOW < MINUTE
    # Some of the circle was read before the search, and the rest after it.
    assert methods.index(FOLLOWS) < methods.index("app.bsky.feed.getPosts")
    assert methods[-1] in (FOLLOWS, FOLLOWERS)
    # The search came too early for this, but the job shows it all the same.
    (item,) = read_item_page(ledger, 1, ItemFilter(tie=TieKind.CIRCLE)).items
    assert item.tie is not None
    assert item.tie.shared_follows == 100
    assert read_report(ledger, Caps(hourly=4500, daily=30000), NOW).are_ties_complete


def test_clock_set_back_while_ties_are_read_does_not_make_a_wait_longer(
    tmp_path: Path, bluesky: FakeBluesky, clock: ActingClock
) -> None:
    lifecycle = worker_module._Lifecycle(tmp_path / "heartbeat", clock)
    with closing(open_ledger(tmp_path / "state.db", NOW)) as ledger:
        waits = worker_module._Waits(ledger, clock, lifecycle)
        steps = 0

        def read_slowly() -> bool:
            nonlocal steps
            steps += 1
            clock.time += timedelta(seconds=10)
            if steps == 5:
                clock.time -= DAY
            return True

        waits.wait(NOW + 2 * MINUTE, meanwhile=read_slowly)

    # Twelve steps of ten seconds, and one more for the step in which the clock went back.
    assert steps == 13


def test_outage_delays_only_the_ties(
    tmp_path: Path, ledger: sqlite3.Connection, bluesky: FakeBluesky, clock: ActingClock
) -> None:
    times: list[datetime] = []

    def fail(method: str) -> None:
        if method == FOLLOWERS:
            times.append(clock.time)
            bluesky.app_view.answers.append(httpx.Response(502))

    bluesky.app_view.before_request = fail
    bluesky.app_view.likers[POST_URI] = {ALICE: "alice.example"}
    request = CollectRequest(url=POST_URL, likers=True)
    clock.at(NOW + MINUTE, lambda: add_task(ledger, request, clock.time))

    run_worker(tmp_path, bluesky, clock, until=NOW + 35 * MINUTE)

    finished_at = read_task(ledger, 1).finished_at
    assert finished_at is not None
    assert finished_at - NOW < MINUTE + timedelta(seconds=5)
    assert 3 <= len(times) <= 4
    assert all(later - earlier >= 10 * MINUTE for earlier, later in pairwise(times))
    (error,) = ledger.execute("SELECT worker_error FROM ledger_meta").fetchone()
    assert error is None
    assert not read_report(ledger, Caps(hourly=4500, daily=30000), NOW).are_ties_complete
