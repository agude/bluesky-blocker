"""Tests for the HTTP API, mostly as a program sees it."""

import asyncio
import json
import os
import signal
import socket
import sqlite3
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
from fake_app_view import make_post
from fake_clock import FakeClock
from fake_oauth import FakeOAuthServer
from fake_pds import FakeBluesky, FakePds
from starlette.routing import Route

from bluesky_blocker import web
from bluesky_blocker.account_connection import connect_account, disconnect_account
from bluesky_blocker.api_tokens import create_token, revoke_token
from bluesky_blocker.cli import run
from bluesky_blocker.config import DATA_DIRECTORY_VARIABLE, read_settings
from bluesky_blocker.health import HEARTBEAT_FILE
from bluesky_blocker.jobs import AccountLists, NamedAccount, preview_accounts
from bluesky_blocker.ledger import bind_owner, open_ledger, transaction
from bluesky_blocker.oauth import read_code
from bluesky_blocker.session_file import SESSION_DIRECTORY, SessionFile
from bluesky_blocker.shown_sign_in import show_sign_in
from bluesky_blocker.web import HEALTH_PATH, make_app
from bluesky_blocker.worker import LEDGER_FILE, Worker
from bluesky_blocker.xrpc import XrpcClient

NOW = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
ALICE = "did:plc:alice"
BOB = "did:plc:bob"
CAROL = "did:plc:carol"
AUTHOR = "did:plc:author"
POST_URL = "https://bsky.app/profile/did:plc:author/post/3aaaaaaaaaaaa"
POST_URI = "at://did:plc:author/app.bsky.feed.post/3aaaaaaaaaaaa"
NO_LISTS = AccountLists(followed_dids=frozenset(), block_records={})


def refuse(request: httpx.Request) -> httpx.Response:
    raise AssertionError(f"there must be no request to {request.url}")


class Api:
    """The service of one data directory, and a program with a token."""

    def __init__(self, directory: Path, clock: FakeClock) -> None:
        self.directory = directory
        self.clock = clock
        settings = read_settings({DATA_DIRECTORY_VARIABLE: str(directory)})
        # Without browsers, the service has nothing to ask Bluesky for.
        self.app = make_app(settings, None, XrpcClient(clock, httpx.MockTransport(refuse)), clock)
        with closing(open_ledger(directory / LEDGER_FILE, clock.time)) as connection:
            self.token = create_token(connection, "bot", clock.time)

    def send(self, method: str, path: str, **options: Any) -> httpx.Response:
        """Send a request with the token, unless the options have other headers."""
        options.setdefault("headers", {"Authorization": f"Bearer {self.token}"})

        async def send() -> httpx.Response:
            # The service raises an unexpected error again after its answer, for the log.
            transport = httpx.ASGITransport(self.app, raise_app_exceptions=False)
            async with httpx.AsyncClient(transport=transport, base_url="http://web") as client:
                return await client.request(method, path, **options)

        return asyncio.run(send())

    def get(self, path: str) -> Any:
        response = self.send("GET", path)
        assert response.status_code == 200, response.text
        return response.json()

    def post(self, path: str, body: object = None, *, status: int = 202) -> Any:
        response = self.send("POST", path, json={} if body is None else body)
        assert response.status_code == status, response.text
        return response.json()


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock(NOW)


@pytest.fixture
def api(tmp_path: Path, clock: FakeClock) -> Api:
    return Api(tmp_path, clock)


@pytest.fixture
def ledger(tmp_path: Path) -> Iterator[sqlite3.Connection]:
    with closing(open_ledger(tmp_path / LEDGER_FILE, NOW)) as connection:
        bind_owner(connection, FakePds.did)
        yield connection


def read_error_name(response: httpx.Response) -> Any:
    document = response.json()
    assert set(document) == {"error"}
    assert document["error"]["message"]
    return document["error"]["name"]


# Access


def test_every_address_except_health_needs_a_token(api: Api, ledger: sqlite3.Connection) -> None:
    revoked_token = create_token(ledger, "old-bot", NOW)
    revoke_token(ledger, "old-bot")
    headers: list[dict[str, str]] = [
        {},
        {"Authorization": "Bearer"},
        {"Authorization": "Bearer wrong"},
        {"Authorization": f"Bearer {revoked_token}"},
        {"Authorization": f"Basic {api.token}"},
        {"Authorization": api.token},
        {"Cookie": f"token={api.token}"},
    ]
    addresses = [("GET", "/"), ("GET", "/unknown"), ("GET", f"{HEALTH_PATH}/")]
    for route in api.app.routes:
        assert isinstance(route, Route)
        path = route.path.replace("{job_id:int}", "1").replace("{task_id:int}", "1")
        addresses += [(method, path) for method in route.methods or () if path != HEALTH_PATH]
    assert ("POST", "/api/jobs/1/start") in addresses

    for method, path in addresses:
        for refused_headers in headers:
            response = api.send(method, path, headers=refused_headers)
            assert response.status_code == 401, (method, path, refused_headers)
            assert response.headers["WWW-Authenticate"] == "Bearer"
            if method != "HEAD":
                assert read_error_name(response) == "unauthorized"
    assert ledger.execute("SELECT count(*) FROM tasks").fetchone() == (0,)


def test_health_says_nothing_else(api: Api) -> None:
    response = api.send("GET", HEALTH_PATH, headers={})

    assert (response.status_code, response.json()) == (200, {"status": "ok"})


def test_tokens_are_managed_by_commands(
    tmp_path: Path, clock: FakeClock, capsys: pytest.CaptureFixture[str], api: Api
) -> None:
    def command(*arguments: str, status: int = 0) -> Any:
        environment = {DATA_DIRECTORY_VARIABLE: str(tmp_path)}
        client = FakeBluesky(clock).make_client()
        assert run([*arguments, "--json"], environment, client, clock) == status
        return json.loads(capsys.readouterr().out)

    token = command("create-token", "phone")["token"]
    headers = {"Authorization": f"Bearer {token}"}
    assert api.send("GET", "/api/status", headers=headers).status_code == 200
    assert command("create-token", "phone", status=1)["error"]["name"] == "invalid_input"
    assert command("create-token", "two words", status=1)["error"]["name"] == "invalid_input"
    tokens = command("tokens")["tokens"]
    assert [entry["name"] for entry in tokens] == ["bot", "phone"]
    assert token not in str(tokens)
    # Whoever has a copy of the ledger cannot use the API.
    for path in tmp_path.glob(f"{LEDGER_FILE}*"):
        assert token.encode() not in path.read_bytes()

    assert command("revoke-token", "phone") == {"name": "phone"}
    assert api.send("GET", "/api/status", headers=headers).status_code == 401
    assert command("revoke-token", "phone", status=1)["error"]["name"] == "unknown_token"


# The same results as the command line


class Side:
    """A ledger, its worker, and its own Bluesky, for one of two ways to do the same."""

    def __init__(self, directory: Path) -> None:
        directory.mkdir()
        self.clock = FakeClock(NOW)
        self.server = FakeOAuthServer(FakeBluesky(self.clock), self.clock)
        self.server.bluesky.follow(CAROL)
        self.server.bluesky.app_view.likers[POST_URI] = {ALICE: "alice.example", CAROL: "c.example"}
        self.server.bluesky.app_view.posts[POST_URI] = make_post(AUTHOR, "author.example", "Hello")
        self.server.bluesky.app_view.followers[FakeBluesky.did] = {BOB: "bob.example"}
        self.api = Api(directory, self.clock)
        with closing(open_ledger(directory / LEDGER_FILE, NOW)) as connection:
            connect_account(
                connection,
                SessionFile(directory),
                self.server.make_client(),
                self.clock,
                FakeBluesky.did,
                lambda pending: read_code(pending, self.server.approve(pending.link)),
            )

    def work(self) -> None:
        """Run the worker until nothing is left to do."""
        settings = read_settings({DATA_DIRECTORY_VARIABLE: str(self.api.directory)})
        worker = Worker(settings, self.server.make_client(), self.clock)
        end = self.clock.time + timedelta(minutes=1)
        sleep = self.clock.sleep

        def sleep_or_stop(seconds: float) -> None:
            sleep(seconds)
            if self.clock.time >= end:
                worker.request_stop()

        self.clock.sleep = sleep_or_stop  # type: ignore[method-assign]
        worker.run()
        self.clock.sleep = sleep  # type: ignore[method-assign]


def test_documents_are_those_of_the_command_line(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Two callers do the same, one with commands and one with the API, and see the same."""
    by_command, by_api = Side(tmp_path / "command"), Side(tmp_path / "api")
    capsys.readouterr()

    def command(*arguments: str) -> Any:
        environment = {DATA_DIRECTORY_VARIABLE: str(by_command.api.directory)}
        client = by_command.server.make_client()
        assert run([*arguments, "--json"], environment, client, by_command.clock) == 0
        return json.loads(capsys.readouterr().out)

    def compare(arguments: str, method: str, path: str, body: object = None) -> Any:
        expected = command(*arguments.split())
        document = by_api.api.get(path) if method == "GET" else None
        if method == "POST":
            response = by_api.api.send("POST", path, json=body)
            assert response.status_code in (200, 202), response.text
            document = response.json()
        assert document == expected, arguments
        return document

    def work_and_compare(task_id: int) -> Any:
        by_command.work()
        by_api.work()
        task = compare(f"task {task_id}", "GET", f"/api/tasks/{task_id}")
        assert task["status"] == "done", task
        compare("status", "GET", "/api/status")
        return task["result"]

    empty = compare("status", "GET", "/api/status")
    assert empty["jobs"] == []
    assert empty["sign_in"]["handle"] == FakeBluesky.handle
    compare("task", "GET", "/api/tasks")

    accounts = tmp_path / "accounts.txt"
    accounts.write_text(f"{ALICE}\n{BOB}\n{CAROL}\n")
    body: dict[str, object] = {"text": accounts.read_text(), "is_plain_list": True}
    compare(f"preview --dids {accounts} --background", "POST", "/api/previews", body)
    assert work_and_compare(1)["accounts_to_block"] == 2
    compare("items 1", "GET", "/api/jobs/1/items")
    part = compare(
        "items 1 --limit 1 --status pending", "GET", "/api/jobs/1/items?limit=1&status=pending"
    )
    after = part["next_cursor"]
    compare(f"items 1 --after {after}", "GET", f"/api/jobs/1/items?after={after}")
    compare("items 1 --excluded following", "GET", "/api/jobs/1/items?excluded=following")
    compare("items 1 --followed", "GET", "/api/jobs/1/items?followed=true")
    (known,) = compare("items 1 --tie any", "GET", "/api/jobs/1/items?tie=any")["items"]
    assert (known["did"], known["tie"]["follows_user"]) == (BOB, True)

    choices = "/api/jobs/1/choices"
    compare(
        f"deselect 1 {ALICE} {BOB}", "POST", choices, {"dids": [ALICE, BOB], "choice": "deselected"}
    )
    compare(f"clear-choice 1 {ALICE}", "POST", choices, {"dids": [ALICE], "choice": None})
    compare(f"select 1 {BOB}", "POST", choices, {"dids": [BOB], "choice": "selected"})
    compare("start 1 --expect 2 --background", "POST", "/api/jobs/1/start", {"expected_count": 2})
    assert work_and_compare(2)["status"] == "queued"
    assert compare("status 1", "GET", "/api/jobs/1")["jobs"][0]["status"] == "completed"
    assert set(by_api.server.bluesky.blocks.values()) == {ALICE, BOB}

    overlapping = {"include_overlapping": True}
    compare(
        "revert 1 --include-overlapping --background", "POST", "/api/jobs/1/revert", overlapping
    )
    assert work_and_compare(3)["blocks_to_delete"] == 2
    compare("cancel 2", "POST", "/api/jobs/2/cancel")

    collection = {"url": POST_URL, "author": True, "likers": True, "include_followed": True}
    compare(
        f"collect {POST_URL} --author --likers --include-followed --background",
        "POST",
        "/api/collections",
        collection,
    )
    assert work_and_compare(4)["accounts_to_block"] == 2
    (post,) = compare("posts 3", "GET", "/api/jobs/3/posts")["posts"]
    assert (post["url"], post["text"]) == (POST_URL, "Hello")
    assert compare("posts 1", "GET", "/api/jobs/1/posts")["posts"] == []
    (job,) = compare("status 3", "GET", "/api/jobs/3")["jobs"]
    assert (job["post_count"], job["first_post"]["author_did"]) == (1, AUTHOR)
    assert job["can_rerun"] is True
    assert compare("status 1", "GET", "/api/jobs/1")["jobs"][0]["can_rerun"] is False
    assert len(compare("task", "GET", "/api/tasks")["tasks"]) == 4
    rerun_task = by_api.api.post("/api/jobs/3/rerun")
    assert (rerun_task["operation"], rerun_task["request"]) == ("rerun", {"job_id": 3})
    duplicate = by_api.api.send("POST", "/api/jobs/3/rerun", json={})
    assert (duplicate.status_code, read_error_name(duplicate)) == (409, "wrong_job_state")


def test_collect_posts_endpoint_combines_posts_into_one_job(tmp_path: Path) -> None:
    side = Side(tmp_path / "data")
    second_url = "https://bsky.app/profile/did:plc:author/post/3bbbbbbbbbbbb"
    second_uri = "at://did:plc:author/app.bsky.feed.post/3bbbbbbbbbbbb"
    side.server.bluesky.app_view.posts[second_uri] = make_post(AUTHOR, "author.example", "Second")
    side.server.bluesky.app_view.likers[second_uri] = {BOB: "bob.example"}

    task = side.api.post(
        "/api/collections/posts",
        {"urls": [POST_URL, second_url], "likers": True},
    )
    assert task["operation"] == "collect_posts"
    side.work()

    finished = side.api.get(f"/api/tasks/{task['task_id']}")
    assert finished["status"] == "done"
    job_id = finished["result"]["job_id"]
    assert finished["result"]["accounts_to_block"] == 2
    job = side.api.get(f"/api/jobs/{job_id}")["jobs"][0]
    assert (job["post_count"], job["can_rerun"]) == (2, False)
    assert job["description"] == "likers of 2 posts"
    posts = side.api.get(f"/api/jobs/{job_id}/posts")["posts"]
    assert [post["url"] for post in posts] == [POST_URL, second_url]


def test_cancelled_job_is_resumed(api: Api, ledger: sqlite3.Connection) -> None:
    preview_accounts(ledger, [NamedAccount(did=ALICE)], NO_LISTS, NOW)
    ledger.execute("UPDATE jobs SET status = 'cancelled', started_at = 1, finished_at = 1")

    task = api.post("/api/jobs/1/resume")

    assert (task["operation"], task["request"]) == ("resume", {"job_id": 1})


def test_discarding_a_preview_does_not_stop_a_job(api: Api, ledger: sqlite3.Connection) -> None:
    """Another browser can start the job before a person confirms."""
    for _ in range(2):
        preview_accounts(ledger, [NamedAccount(did=ALICE)], NO_LISTS, NOW)
    ledger.execute("UPDATE jobs SET status = 'queued', started_at = 1 WHERE id = 1")

    refused = api.send("POST", "/api/jobs/1/cancel", json={"only_preview": True})

    assert (refused.status_code, read_error_name(refused)) == (409, "wrong_job_state")
    assert (
        api.post("/api/jobs/2/cancel", {"only_preview": True}, status=200)["status"] == "cancelled"
    )
    assert api.post("/api/jobs/1/cancel", status=200)["status"] == "cancelled"


# Refused requests


@pytest.mark.parametrize(
    ("path", "body"),
    [
        ("/api/previews", {}),
        ("/api/previews", {"text": 1}),
        ("/api/previews", {"text": "", "is_plain_list": True}),
        ("/api/previews", {"text": ALICE, "is_plain_list": 1}),
        ("/api/previews", {"text": ALICE, "is_plain_list": True, "include_folowed": False}),
        ("/api/collections", {"url": "https://example.com/", "likers": True}),
        ("/api/collections", {"url": POST_URL}),
        ("/api/collections/posts", {}),
        ("/api/collections/posts", {"urls": [], "likers": True}),
        ("/api/collections/posts", {"urls": POST_URL, "likers": True}),
        ("/api/collections/posts", {"urls": [1], "likers": True}),
        ("/api/collections/posts", {"urls": [POST_URL], "likers": 1}),
        ("/api/collections/posts", {"urls": [POST_URL], "followers": True}),
        ("/api/collections/posts", {"urls": [POST_URL]}),
        (
            "/api/collections/posts",
            {"urls": [POST_URL, "https://bsky.app/profile/a.example"], "likers": True},
        ),
        ("/api/jobs/1/start", {}),
        ("/api/jobs/1/start", {"expected_count": "1"}),
        ("/api/jobs/1/start", {"expected_count": True}),
        ("/api/jobs/1/start", {"expected_count": 1, "job_id": 2}),
        ("/api/jobs/1/cancel", {"job_id": 2}),
        ("/api/jobs/1/cancel", {"only_preview": 1}),
        ("/api/jobs/1/choices", {}),
        ("/api/jobs/1/choices", {"dids": [ALICE]}),
        ("/api/jobs/1/choices", {"dids": [], "choice": None}),
        ("/api/jobs/1/choices", {"dids": ALICE, "choice": None}),
        ("/api/jobs/1/choices", {"dids": [1], "choice": None}),
        ("/api/jobs/1/choices", {"dids": [ALICE], "choice": "block"}),
        ("/api/jobs/1/choices", {"dids": [ALICE], "choice": []}),
        ("/api/jobs/1/revert", {"post_url": "\ud800"}),
        ("/api/jobs/1/revert", {"\ud800": True}),
        ("/api/jobs/1/rerun", {"include_followed": True}),
        ("/api/previews", []),
        ("/api/previews", None),
    ],
)
def test_body_that_is_not_valid_changes_nothing(
    api: Api, ledger: sqlite3.Connection, path: str, body: object
) -> None:
    preview_accounts(ledger, [NamedAccount(did=ALICE)], NO_LISTS, NOW)

    response = api.send("POST", path, content=json.dumps(body))

    assert (response.status_code, read_error_name(response)) == (400, "invalid_input")
    assert ledger.execute("SELECT count(*) FROM tasks").fetchone() == (0,)
    assert ledger.execute("SELECT status FROM jobs").fetchall() == [("preview",)]


@pytest.mark.parametrize("content", [b"{", b"\xff", b"[" * 200_000])
def test_body_that_is_not_json_is_refused(api: Api, content: bytes) -> None:
    response = api.send("POST", "/api/previews", content=content)

    assert (response.status_code, read_error_name(response)) == (400, "invalid_input")


@pytest.mark.parametrize(
    "query",
    [
        "limit=0",
        "limit=1001",
        "limit=-1",
        "limit=x",
        "limit=1_0",
        "after=-1",
        f"after={10**19}",
        "after=" + "9" * 5_000,
        "status=odd",
        "excluded=odd",
        "followed=yes",
        "folowed=true",
    ],
)
def test_query_that_is_not_valid_is_refused(
    api: Api, ledger: sqlite3.Connection, query: str
) -> None:
    preview_accounts(ledger, [NamedAccount(did=ALICE)], NO_LISTS, NOW)

    response = api.send("GET", f"/api/jobs/1/items?{query}")

    assert (response.status_code, read_error_name(response)) == (400, "invalid_input")


@pytest.mark.parametrize(
    ("method", "path", "body", "status", "name"),
    [
        ("GET", "/api/jobs/9", None, 404, "unknown_job"),
        ("GET", "/api/jobs/9/items", None, 404, "unknown_job"),
        ("GET", "/api/tasks/9", None, 404, "unknown_task"),
        ("GET", f"/api/tasks/{10**30}", None, 400, "invalid_input"),
        ("POST", f"/api/jobs/{10**30}/cancel", {}, 400, "invalid_input"),
        ("POST", "/api/jobs/9/start", {"expected_count": 1}, 404, "unknown_job"),
        ("POST", "/api/jobs/1/choices", {"dids": [BOB], "choice": None}, 404, "unknown_account"),
        ("POST", "/api/jobs/1/resume", {}, 409, "wrong_job_state"),
        ("POST", "/api/jobs/1/revert", {}, 409, "wrong_job_state"),
        ("POST", "/api/jobs/9/rerun", {}, 404, "unknown_job"),
        ("POST", "/api/jobs/1/rerun", {}, 409, "job_refused"),
        (
            "POST",
            "/api/jobs/1/choices",
            {"dids": ["\ud800"], "choice": None},
            404,
            "unknown_account",
        ),
        ("GET", "/api/unknown", None, 404, "unknown_address"),
        ("DELETE", "/api/jobs/1", None, 405, "wrong_method"),
    ],
)
def test_error_has_the_name_of_the_command_line_and_a_fitting_status(
    api: Api,
    ledger: sqlite3.Connection,
    method: str,
    path: str,
    body: object,
    status: int,
    name: str,
) -> None:
    preview_accounts(ledger, [NamedAccount(did=ALICE)], NO_LISTS, NOW)

    response = api.send(method, path, content=json.dumps(body or {}))

    assert (response.status_code, read_error_name(response)) == (status, name)


def test_member_in_the_wrong_place_is_refused(api: Api, ledger: sqlite3.Connection) -> None:
    """Otherwise, a revert of one post would undo the whole job."""
    preview_accounts(ledger, [NamedAccount(did=ALICE)], NO_LISTS, NOW)
    ledger.execute("UPDATE jobs SET status = 'completed', started_at = 1, finished_at = 1")

    responses = [
        api.send("POST", f"/api/jobs/1/revert?post_url={POST_URL}"),
        api.send("GET", "/api/jobs/1/items", json={"status": "pending"}),
    ]

    assert [read_error_name(response) for response in responses] == ["invalid_input"] * 2
    assert ledger.execute("SELECT count(*) FROM tasks").fetchone() == (0,)


def test_reading_works_while_another_program_writes(api: Api, ledger: sqlite3.Connection) -> None:
    preview_accounts(ledger, [NamedAccount(did=ALICE)], NO_LISTS, NOW)

    with transaction(ledger):
        ledger.execute("UPDATE jobs SET note = 'not committed yet'")
        # With the write lock, each of these would wait for 30 seconds and then fail.
        for path in ("/api/status", "/api/jobs/1", "/api/jobs/1/items", "/api/tasks"):
            api.get(path)


def test_long_list_is_checked_before_the_ledger_is_locked(
    api: Api, ledger: sqlite3.Connection
) -> None:
    with transaction(ledger):
        response = api.send("POST", "/api/previews", json={"text": "{}"})

    assert (response.status_code, read_error_name(response)) == (400, "invalid_input")


def test_body_that_is_too_large_is_not_kept(api: Api, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(web, "MAXIMUM_BODY_SIZE", 1_000)
    sent_parts = 0

    async def send_parts() -> Any:
        nonlocal sent_parts
        for _ in range(1_000):
            sent_parts += 1
            yield b"x" * 100

    response = api.send("POST", "/api/previews", content=send_parts())

    assert (response.status_code, read_error_name(response)) == (413, "body_too_large")
    assert sent_parts < 20


def test_ledger_that_cannot_be_opened_is_a_named_error(api: Api, tmp_path: Path) -> None:
    (tmp_path / LEDGER_FILE).unlink()
    (tmp_path / LEDGER_FILE).mkdir()

    response = api.send("GET", "/api/status")

    assert (response.status_code, read_error_name(response)) == (503, "ledger_unavailable")


def test_unexpected_error_shows_nothing_of_itself(
    api: Api, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail(*_: object) -> None:
        raise RuntimeError("a secret")

    monkeypatch.setattr(web, "list_tasks", fail)

    response = api.send("GET", "/api/tasks")

    assert (response.status_code, read_error_name(response)) == (500, "internal_error")
    assert "secret" not in response.text


# The sign-in, without its tokens


def test_status_shows_the_sign_in_without_its_file(tmp_path: Path) -> None:
    """The service's container does not have the directory with the tokens."""
    side = Side(tmp_path / "data")
    directory = side.api.directory
    session_file = SessionFile(directory)

    def read_sign_in() -> Any:
        hidden = directory / "hidden"
        (directory / SESSION_DIRECTORY).rename(hidden)
        sign_in = side.api.get("/api/status")["sign_in"]
        hidden.rename(directory / SESSION_DIRECTORY)
        return sign_in

    session = session_file.read()
    assert session is not None
    assert read_sign_in() == {
        "did": FakeBluesky.did,
        "handle": FakeBluesky.handle,
        "ends_at": session.ends_at.isoformat(),
    }

    with closing(open_ledger(directory / LEDGER_FILE, NOW)) as connection:
        # As in a ledger of an older version, or in one that was restored.
        connection.execute("UPDATE ledger_meta SET sign_in_handle = NULL, sign_in_ends_at = NULL")
        assert read_sign_in() is None
        side.work()
        assert read_sign_in()["handle"] == FakeBluesky.handle

        # A change of the ledger wakes the worker, so one that shows nothing new must not happen.
        version = connection.execute("PRAGMA data_version").fetchone()
        with closing(open_ledger(directory / LEDGER_FILE, NOW)) as other_connection:
            show_sign_in(other_connection, session_file)
        assert connection.execute("PRAGMA data_version").fetchone() == version

        # Bluesky ends the session early, and the worker notices it.
        side.server.end_all_sessions()
        side.clock.time += timedelta(hours=2)
        side.api.post("/api/previews", {"text": ALICE, "is_plain_list": True})
        side.work()
        side.api.post("/api/jobs/1/start", {"expected_count": 1})
        side.work()
        assert datetime.fromisoformat(read_sign_in()["ends_at"]) <= side.clock.time

        disconnect_account(connection, session_file, side.server.make_client(), side.clock)
        assert read_sign_in() is None


# The real server


def wait_for(is_done: Callable[[], bool]) -> None:
    for _ in range(200):
        if is_done():
            return
        time.sleep(0.05)
    raise AssertionError("nothing happened for 10 seconds")


def test_command_answers_until_it_is_stopped(tmp_path: Path) -> None:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    address = f"http://127.0.0.1:{port}"
    # Without a password, a sign-in, or an account.
    environment = {
        name: value
        for name, value in os.environ.items()
        if not name.startswith(("BSKY", "BLUESKY"))
    }
    process = subprocess.Popen(
        [sys.executable, "-m", "bluesky_blocker", "web", "--port", str(port)],
        env={**environment, DATA_DIRECTORY_VARIABLE: str(tmp_path)},
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    try:

        def is_healthy() -> bool:
            assert process.poll() is None
            try:
                return httpx.get(f"{address}{HEALTH_PATH}").status_code == 200
            except httpx.TransportError:
                return False

        wait_for(is_healthy)
        with closing(open_ledger(tmp_path / LEDGER_FILE, datetime.now(UTC))) as connection:
            token = create_token(connection, "bot", datetime.now(UTC))
        headers = {"Authorization": f"Bearer {token}"}
        response = httpx.get(f"{address}/api/status?secret=1", headers=headers)
        assert response.status_code == 400
        assert "server" not in response.headers
        response = httpx.get(f"{address}/api/status", headers=headers)
        assert response.json()["sign_in"] is None
        assert not (tmp_path / HEARTBEAT_FILE).exists()
    finally:
        process.send_signal(signal.SIGTERM)
        log, _ = process.communicate(timeout=10)
    assert "secret" not in log
    assert process.returncode in (0, -signal.SIGTERM)


def test_command_without_the_extra_says_what_to_install(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setitem(sys.modules, "bluesky_blocker.web", None)
    environment = {DATA_DIRECTORY_VARIABLE: str(tmp_path)}
    clock = FakeClock(NOW)

    assert run(["web"], environment, FakeBluesky(clock).make_client(), clock) == 1

    assert "bluesky-blocker[web]" in capsys.readouterr().err
