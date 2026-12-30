"""Tests for connecting the account from a browser, from the button to a block."""

import json
import logging
import sqlite3
import stat
import time
from collections.abc import Callable, Iterator
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import Thread
from typing import Any

import httpx
import pytest
from fake_clock import FakeClock
from fake_oauth import FakeOAuthServer
from fake_pds import FakeBluesky
from test_browser_access import CLIENT_ID, LOCAL_ORIGIN, ORIGIN, Browser, Website, read_client_file

from bluesky_blocker import connections as connections_module
from bluesky_blocker.account_connection import connect_account, find_owner
from bluesky_blocker.cli import run
from bluesky_blocker.config import (
    CONNECT_CLIENT_ID_VARIABLE,
    DATA_DIRECTORY_VARIABLE,
    WEB_CLIENT_ID_VARIABLE,
    WEB_ORIGIN_VARIABLE,
    Settings,
    SettingsError,
    WebSettings,
    read_web_settings,
)
from bluesky_blocker.connections import CALLBACK_PATH, CONNECTION_LIFETIME, ConnectionService
from bluesky_blocker.jobs import AccountLists, NamedAccount, preview_accounts, start_job
from bluesky_blocker.ledger import bind_owner, open_ledger
from bluesky_blocker.oauth import read_code
from bluesky_blocker.session_file import (
    CLIENT_KEY_FILE,
    SESSION_DIRECTORY,
    SessionFile,
    SessionFileError,
)
from bluesky_blocker.worker import LEDGER_FILE, Worker

NOW = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
DAY = timedelta(days=1)
ALICE = "did:plc:alice"
CONNECT_CLIENT_ID = "https://files.example/blocker/connect.json"
PUBLIC_ENVIRONMENT = {
    WEB_ORIGIN_VARIABLE: ORIGIN,
    WEB_CLIENT_ID_VARIABLE: CLIENT_ID,
    CONNECT_CLIENT_ID_VARIABLE: CONNECT_CLIENT_ID,
}
NO_LISTS = AccountLists(followed_dids=frozenset(), block_records={})


class Home:
    """A website, the worker's part of it, and a browser of the owner."""

    def __init__(self, directory: Path, clock: FakeClock, environment: dict[str, str]) -> None:
        self.directory = directory
        self.clock = clock
        self.website = Website(directory, clock, environment)
        self.server = self.website.server
        self.session_file = SessionFile(directory)
        self.start_service()
        self.browser = Browser(self.website)

    def start_service(self) -> None:
        self.service = ConnectionService(
            self.directory / LEDGER_FILE,
            self.session_file,
            self.website.web_settings,
            self.server.make_client(),
            self.clock,
        )

    def act(self) -> None:
        """Let the worker look once for something to do."""
        with closing(open_ledger(self.directory / LEDGER_FILE, self.clock.time)) as connection:
            self.service.act(connection)

    def request(self) -> int:
        response = self.browser.send("POST", "/api/connections", json={})
        assert response.status_code == 202, response.text
        assert response.json()["status"] == "requested"
        connection_id = response.json()["connection_id"]
        assert isinstance(connection_id, int)
        return connection_id

    def read(self, connection_id: int) -> Any:
        response = self.browser.send("GET", f"/api/connections/{connection_id}")
        assert response.status_code == 200, response.text
        return response.json()

    def go_to_bluesky(self) -> tuple[int, str]:
        """Press the button, and return the ID and the link that the browser opens."""
        connection_id = self.request()
        self.act()
        document = self.read(connection_id)
        assert document["status"] == "ready", document
        return connection_id, document["link"]

    def come_back(self, address: str) -> str:
        """Open the address to which Bluesky sent the browser, and return the next one."""
        origin = self.website.web_settings.origin
        assert address.startswith(f"{origin}{CALLBACK_PATH}?")
        response = self.browser.send("GET", address.removeprefix(origin))
        assert response.status_code == 303, response.text
        return response.headers["Location"]

    def connect(self) -> Any:
        connection_id, link = self.go_to_bluesky()
        assert self.come_back(self.server.approve(link)) == f"/account?connection={connection_id}"
        self.act()
        return self.read(connection_id)


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock(NOW)


@pytest.fixture
def ledger(tmp_path: Path) -> Iterator[sqlite3.Connection]:
    with closing(open_ledger(tmp_path / LEDGER_FILE, NOW)) as connection:
        bind_owner(connection, FakeBluesky.did)
        yield connection


def print_file(directory: Path, clock: FakeClock, capsys: pytest.CaptureFixture[str]) -> Any:
    capsys.readouterr()
    environment = {DATA_DIRECTORY_VARIABLE: str(directory), **PUBLIC_ENVIRONMENT}
    client = FakeBluesky(clock).make_client()
    assert run(["client-metadata", "--connect"], environment, client, clock) == 0
    return json.loads(capsys.readouterr().out)


@pytest.fixture
def home(
    tmp_path: Path,
    clock: FakeClock,
    ledger: sqlite3.Connection,
    capsys: pytest.CaptureFixture[str],
) -> Home:
    """Return a public website, whose two files are published, and whose owner is signed in."""
    home = Home(tmp_path, clock, PUBLIC_ENVIRONMENT)
    home.server.client_files[CLIENT_ID] = read_client_file(tmp_path, clock)
    home.server.client_files[CONNECT_CLIENT_ID] = print_file(tmp_path, clock, capsys)
    home.browser.sign_in()
    return home


def connect_by_command(home: Home, ledger: sqlite3.Connection) -> None:
    connect_account(
        ledger,
        home.session_file,
        home.server.make_client(),
        home.clock,
        None,
        lambda pending: read_code(pending, home.server.approve(pending.link)),
    )


def run_worker(home: Home, *, until: datetime) -> None:
    worker = Worker(home.website.settings, home.server.make_client(), home.clock)
    sleep = home.clock.sleep

    def sleep_or_stop(seconds: float) -> None:
        sleep(seconds)
        if home.clock.time >= until:
            worker.request_stop()

    home.clock.sleep = sleep_or_stop  # type: ignore[method-assign]
    try:
        worker.run()
    finally:
        home.clock.sleep = sleep  # type: ignore[method-assign]


def test_browser_connects_the_account_for_two_years(home: Home, ledger: sqlite3.Connection) -> None:
    connect_by_command(home, ledger)

    assert home.connect()["status"] == "done"

    session = home.session_file.read()
    assert session is not None
    assert session.ends_at - session.started_at == 730 * DAY
    status = home.browser.send("GET", "/api/status").json()
    assert status["sign_in"]["ends_at"] == session.ends_at.isoformat()
    # The session of the command line has ended, because nothing uses it any more.
    assert home.server.live_refresh_tokens == [session.refresh_token]
    # Neither the code nor the link stays.
    row = ledger.execute("SELECT link, state, answer, error FROM connections").fetchone()
    assert row == (None, None, None, None)


def test_connected_worker_blocks_and_renews_with_the_key(
    home: Home, ledger: sqlite3.Connection
) -> None:
    home.connect()
    # Longer than an access token lasts.
    home.clock.time += DAY
    job_id = preview_accounts(ledger, [NamedAccount(did=ALICE)], NO_LISTS, home.clock.time).job_id
    start_job(ledger, job_id, NO_LISTS, home.clock.time, expected_count=1)

    run_worker(home, until=home.clock.time + timedelta(minutes=5))

    assert list(home.server.bluesky.blocks.values()) == [ALICE]


def test_idle_worker_keeps_a_long_connection_alive(home: Home) -> None:
    """Bluesky ends it after three months without a renewal, also if there is no job."""
    home.connect()
    renewals: list[datetime] = []

    def note(name: str) -> None:
        if name == "token":
            renewals.append(home.clock.time)

    home.server.before_form = note
    home.clock.sleep = lambda seconds: setattr(  # type: ignore[method-assign]
        home.clock, "time", home.clock.time + max(timedelta(seconds=seconds), timedelta(hours=1))
    )

    run_worker(home, until=NOW + 100 * DAY)

    gaps = [later - earlier for earlier, later in zip([NOW, *renewals], renewals, strict=False)]
    assert 10 < len(renewals) < 20
    assert max(gaps) < 8 * DAY
    session = home.session_file.read()
    assert session is not None
    assert (session.ended_at, home.server.live_refresh_tokens) == (None, [session.refresh_token])


def test_idle_worker_leaves_a_short_connection_alone(
    home: Home, ledger: sqlite3.Connection
) -> None:
    connect_by_command(home, ledger)
    forms = len(home.server.forms)

    run_worker(home, until=NOW + 13 * DAY)

    assert len(home.server.forms) == forms


def test_website_on_this_computer_connects_without_a_file(
    tmp_path: Path, clock: FakeClock, ledger: sqlite3.Connection
) -> None:
    home = Home(tmp_path, clock, {WEB_ORIGIN_VARIABLE: LOCAL_ORIGIN})
    home.browser.sign_in()

    assert home.connect()["status"] == "done"

    session = home.session_file.read()
    assert session is not None
    assert session.ends_at - session.started_at == 14 * DAY
    assert not (tmp_path / SESSION_DIRECTORY / CLIENT_KEY_FILE).exists()


# The key and the public file


def test_public_file_has_only_the_public_part_of_one_lasting_key(
    tmp_path: Path, clock: FakeClock, capsys: pytest.CaptureFixture[str]
) -> None:
    document = print_file(tmp_path, clock, capsys)

    (key,) = document["jwks"]["keys"]
    assert set(key) == {"kty", "crv", "x", "y", "kid", "alg", "use"}
    assert document["redirect_uris"] == [f"{ORIGIN}{CALLBACK_PATH}"]
    # Another key would end every session.
    assert print_file(tmp_path, clock, capsys) == document
    path = tmp_path / SESSION_DIRECTORY / CLIENT_KEY_FILE
    assert stat.S_IMODE(path.stat().st_mode) == 0o600


def test_session_without_its_key_is_of_no_use(home: Home) -> None:
    home.connect()
    (home.directory / SESSION_DIRECTORY / CLIENT_KEY_FILE).unlink()

    with pytest.raises(SessionFileError):
        home.session_file.read()


def test_wrong_key_is_refused_with_a_reason(home: Home) -> None:
    """The user has published the file of another ledger, or not again after a new key."""
    (home.directory / SESSION_DIRECTORY / CLIENT_KEY_FILE).unlink()

    connection_id = home.request()
    home.act()

    document = home.read(connection_id)
    assert (document["status"], document["error"]["name"]) == ("failed", "bluesky_unavailable")
    assert "invalid_client" in document["error"]["message"]


@pytest.mark.parametrize(
    "changes",
    [
        {CONNECT_CLIENT_ID_VARIABLE: CLIENT_ID},
        {CONNECT_CLIENT_ID_VARIABLE: "https://files.example"},
        {CONNECT_CLIENT_ID_VARIABLE: "http://files.example/connect.json"},
        {WEB_ORIGIN_VARIABLE: LOCAL_ORIGIN, WEB_CLIENT_ID_VARIABLE: ""},
        {WEB_ORIGIN_VARIABLE: "", WEB_CLIENT_ID_VARIABLE: ""},
    ],
)
def test_connect_settings_that_cannot_work_are_refused(changes: dict[str, str]) -> None:
    with pytest.raises(SettingsError, match=CONNECT_CLIENT_ID_VARIABLE):
        read_web_settings(PUBLIC_ENVIRONMENT | changes)


# Refused connections


def test_another_account_is_not_connected(home: Home, ledger: sqlite3.Connection) -> None:
    connect_by_command(home, ledger)
    earlier_session = home.session_file.read()
    home.server.token_changes = {"sub": "did:plc:stranger"}

    document = home.connect()

    assert (document["status"], document["error"]["name"]) == ("failed", "sign_in_failed")
    saved = home.session_file.read()
    assert earlier_session is not None and saved is not None
    assert saved.refresh_token == earlier_session.refresh_token
    assert home.server.live_refresh_tokens == [saved.refresh_token]


def test_connection_without_the_right_to_block_is_refused(home: Home) -> None:
    home.server.token_changes = {"scope": "atproto"}

    assert home.connect()["status"] == "failed"
    assert home.session_file.read() is None


def test_refusal_on_the_page_of_bluesky_is_shown(home: Home) -> None:
    connection_id, link = home.go_to_bluesky()
    home.come_back(home.server.approve(link, code=None, error="access_denied"))
    home.act()

    assert "refused" in home.read(connection_id)["error"]["message"]


def test_answer_is_taken_only_once_and_only_with_its_state(home: Home) -> None:
    connection_id, link = home.go_to_bluesky()

    for changes in ({"state": "wrong"}, {"state": None}):
        address = home.server.approve(link, **changes)
        assert home.come_back(address) == "/account?connection=unknown"
    assert home.read(connection_id)["status"] == "ready"

    address = home.server.approve(link)
    assert home.come_back(address) == f"/account?connection={connection_id}"
    assert home.come_back(address) == "/account?connection=unknown"
    home.act()
    assert home.read(connection_id)["status"] == "done"


def test_newer_connection_replaces_an_older_one(home: Home) -> None:
    old_id, old_link = home.go_to_bluesky()
    new_id, new_link = home.go_to_bluesky()

    assert home.read(old_id)["status"] == "failed"
    assert home.come_back(home.server.approve(old_link)) == "/account?connection=unknown"
    home.come_back(home.server.approve(new_link))
    home.act()
    assert home.read(new_id)["status"] == "done"


def test_connection_that_nobody_finishes_ends(home: Home) -> None:
    connection_id, link = home.go_to_bluesky()
    home.clock.time += CONNECTION_LIFETIME
    home.act()

    assert home.read(connection_id)["status"] == "failed"
    assert home.come_back(home.server.approve(link)) == "/account?connection=unknown"


def test_worker_that_was_started_again_does_not_know_the_connection(home: Home) -> None:
    connection_id, link = home.go_to_bluesky()
    home.start_service()
    home.come_back(home.server.approve(link))
    home.act()

    assert home.read(connection_id)["error"]["name"] == "sign_in_failed"
    assert home.session_file.read() is None


def test_outage_has_a_named_error(home: Home) -> None:
    home.server.answers["par"] = httpx.Response(503)
    connection_id = home.request()
    home.act()

    assert home.read(connection_id)["error"]["name"] == "bluesky_unavailable"


def test_stranger_can_neither_start_nor_finish_a_connection(
    home: Home, ledger: sqlite3.Connection
) -> None:
    connection_id, link = home.go_to_bluesky()
    stranger = Browser(home.website)
    path = home.server.approve(link).removeprefix(ORIGIN)

    assert stranger.send("GET", path).status_code == 401
    assert stranger.send("GET", "/account").status_code == 401
    assert stranger.send("POST", "/api/connections", json={}).status_code == 401
    assert stranger.send("GET", f"/api/connections/{connection_id}").status_code == 401
    # Another website cannot make the owner's browser start one.
    headers = {"Origin": "https://evil.example"}
    refused = home.browser.send("POST", "/api/connections", json={}, headers=headers)
    assert refused.status_code == 403
    assert ledger.execute("SELECT id, status FROM connections").fetchall() == [
        (connection_id, "ready")
    ]


def test_website_without_the_second_file_names_the_command(
    tmp_path: Path, clock: FakeClock, ledger: sqlite3.Connection
) -> None:
    environment = {
        name: PUBLIC_ENVIRONMENT[name] for name in (WEB_ORIGIN_VARIABLE, WEB_CLIENT_ID_VARIABLE)
    }
    home = Home(tmp_path, clock, environment)
    home.server.client_files[CLIENT_ID] = read_client_file(tmp_path, clock)
    home.browser.sign_in()

    response = home.browser.send("POST", "/api/connections", json={})

    assert (response.status_code, response.json()["error"]["name"]) == (409, "connect_unavailable")
    assert home.browser.send("GET", "/api/connections/1").status_code == 404


# The thread


class RealClock(FakeClock):
    """The time of the computer, for a test with two threads. Nothing can set it."""

    time = property(lambda self: self.now(), lambda self, _: None)

    def __init__(self) -> None:
        self._started_at = time.monotonic()

    def now(self) -> datetime:
        return NOW + timedelta(seconds=time.monotonic() - self._started_at)

    def sleep(self, seconds: float) -> None:
        time.sleep(min(seconds, 0.05))


def wait_for(is_done: Callable[[], bool]) -> None:
    for _ in range(200):
        if is_done():
            return
        time.sleep(0.05)
    raise AssertionError("nothing happened for 10 seconds")


def test_account_is_connected_while_the_worker_waits_for_a_rate_limit(
    tmp_path: Path, ledger: sqlite3.Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(connections_module, "_SECONDS_BETWEEN_LOOKS", 0.01)
    clock = RealClock()
    server = FakeOAuthServer(FakeBluesky(clock), clock)
    session_file = SessionFile(tmp_path)
    server.save_session(tmp_path)
    settings = Settings(hourly_cap=3, daily_cap=3, data_directory=tmp_path)
    web_settings = WebSettings(origin=LOCAL_ORIGIN)
    service = ConnectionService(
        tmp_path / LEDGER_FILE, session_file, web_settings, server.make_client(), clock
    )
    # The limit allows one block, and the second one has to wait for a day.
    accounts = [NamedAccount(did=did) for did in (ALICE, "did:plc:bob")]
    job_id = preview_accounts(ledger, accounts, NO_LISTS, NOW).job_id
    start_job(ledger, job_id, NO_LISTS, NOW, expected_count=2)
    worker = Worker(settings, server.make_client(), clock, service)
    thread = Thread(target=worker.run)
    thread.start()
    try:
        wait_for(lambda: len(server.bluesky.blocks) == 1)
        earlier_session = session_file.read()
        assert earlier_session is not None
        connection_id = connections_module.request_connection(ledger, clock.now())

        def read() -> connections_module.Connection:
            return connections_module.read_connection(ledger, connection_id)

        wait_for(lambda: read().status == "ready")
        link = read().link
        assert link is not None
        query = httpx.URL(server.approve(link)).query.decode()
        state = httpx.QueryParams(query)["state"]
        assert connections_module.answer_connection(ledger, state, query) == connection_id
        wait_for(lambda: read().status == "done")
        session = session_file.read()
        assert session is not None
        assert session.started_at > earlier_session.started_at
        assert len(server.bluesky.blocks) == 1
    finally:
        worker.request_stop()
        thread.join(10)
    assert not thread.is_alive()


def test_fault_ends_one_connection_and_not_the_thread(
    home: Home,
    ledger: sqlite3.Connection,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr(connections_module, "_SECONDS_BETWEEN_LOOKS", 0.01)
    original = find_owner

    def fail(*_: object) -> None:
        raise RuntimeError(f"about {FakeBluesky.did}")

    monkeypatch.setattr(connections_module, "find_owner", fail)
    with caplog.at_level(logging.INFO), home.service.running():
        first_id = home.request()
        wait_for(lambda: home.read(first_id)["status"] == "failed")
        monkeypatch.setattr(connections_module, "find_owner", original)
        second_id = home.request()
        wait_for(lambda: home.read(second_id)["status"] == "ready")

    # The worker shows only its own messages. That of httpx has every address.
    messages = [record.getMessage() for record in caplog.records if "bluesky" in record.name]
    assert any("RuntimeError" in message for message in messages)
    assert not any(FakeBluesky.did in message for message in messages)


def test_connection_from_before_a_restart_ends(home: Home, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(connections_module, "_SECONDS_BETWEEN_LOOKS", 0.01)
    connection_id, _ = home.go_to_bluesky()
    home.start_service()

    with home.service.running():
        wait_for(lambda: home.read(connection_id)["status"] == "failed")


def test_failure_to_prepare_the_thread_ends_the_worker(
    home: Home, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail(*_: object) -> None:
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(connections_module, "_fail_unfinished", fail)

    with pytest.raises(sqlite3.OperationalError), home.service.running():
        pass
