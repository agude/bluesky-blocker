"""Tests for the posts of the jobs, and for the worker that reads those that nobody has read."""

import sqlite3
from collections.abc import Iterator
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest
from fake_app_view import POSTS, FakeAppView, make_error, make_post
from fake_clock import FakeClock

from bluesky_blocker.candidates import Account, Candidates, Post, Source, SourceKind
from bluesky_blocker.identity import IdentityError
from bluesky_blocker.job_posts import list_job_posts, read_missing_posts
from bluesky_blocker.jobs import AccountLists, UnknownJobError, preview_candidates, start_job
from bluesky_blocker.ledger import bind_owner, open_ledger
from bluesky_blocker.limits import Caps
from bluesky_blocker.reverts import preview_revert
from bluesky_blocker.status import read_report
from bluesky_blocker.xrpc import XrpcClient, XrpcError

NOW = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
ALICE = "did:plc:alice"
BOB = "did:plc:bob"
AUTHOR = "did:plc:author"
NO_LISTS = AccountLists(followed_dids=frozenset(), block_records={})


@pytest.fixture
def ledger(tmp_path: Path) -> Iterator[sqlite3.Connection]:
    with closing(open_ledger(tmp_path / "state.db", NOW)) as connection:
        bind_owner(connection, "did:plc:owner")
        yield connection


@pytest.fixture
def api() -> FakeAppView:
    fake = FakeAppView()
    fake.handles["author.example"] = AUTHOR
    return fake


def make_url(key: str, author: str = AUTHOR) -> str:
    return f"https://bsky.app/profile/{author}/post/{key}"


def publish(api: FakeAppView, key: str, text: str) -> None:
    api.posts[f"at://{AUTHOR}/app.bsky.feed.post/{key}"] = make_post(AUTHOR, "author.example", text)


def save_job(ledger: sqlite3.Connection, *sources: tuple[str, SourceKind]) -> int:
    """Save a candidates file in which Alice qualifies because of every post."""
    candidates = Candidates(
        rule="synthetic rule",
        target_author_dids=frozenset(),
        posts=tuple(Post(url=url, reason="synthetic") for url in dict(sources)),
        accounts=(
            Account(
                did=ALICE,
                handle=None,
                sources=tuple(Source(kind=kind, post_url=url) for url, kind in sources),
            ),
        ),
    )
    return preview_candidates(ledger, candidates, NO_LISTS, NOW).job_id


def read(ledger: sqlite3.Connection, api: FakeAppView) -> int:
    client = XrpcClient(FakeClock(NOW), httpx.MockTransport(api.handle))
    return read_missing_posts(ledger, client, lambda: None)


def list_texts(ledger: sqlite3.Connection, job_id: int) -> dict[str, str]:
    return {post.url: post.content.text for post in list_job_posts(ledger, job_id)}


def test_liked_and_reposted_posts_are_read_once(
    ledger: sqlite3.Connection, api: FakeAppView
) -> None:
    for key in ("3a", "3b", "3c"):
        publish(api, key, f"Text of {key}")
    job_id = save_job(
        ledger,
        (make_url("3a"), SourceKind.LIKE),
        (make_url("3b", "author.example"), SourceKind.REPOST),
        # Alice wrote this one, so it does not say why she is in the job.
        (make_url("3c"), SourceKind.REPLY),
        (make_url("3gone"), SourceKind.LIKE),
    )
    assert list_texts(ledger, job_id) == {}

    assert read(ledger, api) == 3
    api.requests.clear()
    assert read(ledger, api) == 0

    assert api.requests == []
    assert list_texts(ledger, job_id) == {
        make_url("3a"): "Text of 3a",
        make_url("3b", "author.example"): "Text of 3b",
    }


def test_many_posts_take_one_request_for_25(ledger: sqlite3.Connection, api: FakeAppView) -> None:
    keys = [f"3{number}" for number in range(26)]
    for key in keys:
        publish(api, key, key)
    job_id = save_job(ledger, *((make_url(key), SourceKind.LIKE) for key in keys))

    assert (read(ledger, api), read(ledger, api)) == (25, 1)

    assert [method for method, _ in api.requests] == [POSTS, POSTS]
    assert list(list_texts(ledger, job_id).values()) == keys


def test_refused_address_does_not_hide_the_other_posts(
    ledger: sqlite3.Connection, api: FakeAppView
) -> None:
    publish(api, "3a", "Hello")
    job_id = save_job(
        ledger,
        (make_url("3a"), SourceKind.LIKE),
        (make_url("3bad"), SourceKind.LIKE),
        (make_url("3c", "not a handle"), SourceKind.LIKE),
        (make_url("3d", "nobody.example"), SourceKind.LIKE),
    )
    # For both together, and for the second one alone.
    answers = {1: make_error("Invalid at-uri"), 3: make_error("Invalid at-uri")}
    count = 0

    def refuse(method: str) -> None:
        nonlocal count
        if method == POSTS:
            count += 1
            if count in answers:
                api.answers.append(answers[count])

    api.before_request = refuse

    assert read(ledger, api) == 4

    assert list_texts(ledger, job_id) == {make_url("3a"): "Hello"}
    assert read(ledger, api) == 0


@pytest.mark.parametrize(
    ("problem", "author"),
    [
        ("outage", AUTHOR),
        ("outage", "author.example"),
        ("proxy", AUTHOR),
        ("proxy", "author.example"),
        ("bad-did", "author.example"),
    ],
)
def test_failure_leaves_the_posts_for_later(
    ledger: sqlite3.Connection, api: FakeAppView, problem: str, author: str
) -> None:
    publish(api, "3a", "Hello")
    job_id = save_job(ledger, (make_url("3a", author), SourceKind.LIKE))
    if problem == "outage":
        api.answers.append(httpx.Response(502))
    elif problem == "proxy":
        # Not an answer of the API, so it says nothing about the post.
        api.before_request = lambda method: api.answers.append(httpx.Response(403))
    else:
        api.answers += [
            httpx.Response(200, json={"profiles": []}),
            httpx.Response(200, json={"did": "x"}),
        ]

    with pytest.raises((XrpcError, IdentityError)):
        read(ledger, api)

    api.before_request = lambda method: None
    api.answers.clear()
    assert list_texts(ledger, job_id) == {}
    assert read(ledger, api) == 1
    assert list_texts(ledger, job_id) == {make_url("3a", author): "Hello"}


def test_undo_has_the_posts_of_its_job(ledger: sqlite3.Connection, api: FakeAppView) -> None:
    for key in ("3a", "3b"):
        publish(api, key, key)
    job_id = save_job(ledger, (make_url("3a"), SourceKind.LIKE), (make_url("3b"), SourceKind.LIKE))
    save_job(ledger, (make_url("3a"), SourceKind.LIKE))
    read(ledger, api)
    start_job(ledger, job_id, NO_LISTS, NOW, expected_count=1)
    ledger.execute("UPDATE jobs SET status = 'completed', finished_at = 1 WHERE id = ?", (job_id,))
    later = NOW + timedelta(minutes=1)

    undo, undo_of_one = (
        preview_revert(ledger, job_id, NO_LISTS, later, listing_began_at=later, post_url=url)
        for url in (None, make_url("3b"))
    )

    assert list(list_texts(ledger, undo.job_id).values()) == ["3a", "3b"]
    assert list(list_texts(ledger, undo_of_one.job_id).values()) == ["3b"]
    # The status names the same posts as the list.
    report = read_report(ledger, Caps(hourly=4500, daily=30000), later)
    shown = {
        job.job_id: (job.post_count, job.first_post and job.first_post.text) for job in report.jobs
    }
    assert shown[undo.job_id] == shown[job_id] == (2, "3a")
    assert shown[undo_of_one.job_id] == (1, "3b")
    with pytest.raises(UnknownJobError):
        list_job_posts(ledger, 99)
