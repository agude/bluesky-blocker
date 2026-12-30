"""Tests for the website as browsers use it: the sign-in, the cookies, and other websites."""

import asyncio
import json
import sqlite3
from collections.abc import Iterator
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import httpx
import pytest
from fake_clock import FakeClock
from fake_oauth import FakeOAuthServer
from fake_pds import FakeBluesky

from bluesky_blocker import browser_access
from bluesky_blocker.api_tokens import create_token
from bluesky_blocker.browser_access import CALLBACK_PATH, SESSION_LIFETIME, SIGN_IN_LIFETIME
from bluesky_blocker.cli import run
from bluesky_blocker.config import (
    DATA_DIRECTORY_VARIABLE,
    WEB_CLIENT_ID_VARIABLE,
    WEB_ORIGIN_VARIABLE,
    SettingsError,
    WebSettings,
    read_settings,
    read_web_settings,
)
from bluesky_blocker.ledger import bind_owner, open_ledger
from bluesky_blocker.web import HEALTH_PATH, make_app
from bluesky_blocker.worker import LEDGER_FILE

NOW = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
ORIGIN = "https://blocker.example"
CLIENT_ID = "https://files.example/blocker/client.json"
LOCAL_ORIGIN = "http://127.0.0.1:8080"
PUBLIC_ENVIRONMENT = {WEB_ORIGIN_VARIABLE: ORIGIN, WEB_CLIENT_ID_VARIABLE: CLIENT_ID}
OTHER_DID = "did:plc:stranger"


class Website:
    """The service with its sign-in, and the Bluesky that it asks."""

    def __init__(self, directory: Path, clock: FakeClock, environment: dict[str, str]) -> None:
        self.clock = clock
        self.server = FakeOAuthServer(FakeBluesky(clock), clock)
        self.settings = read_settings({DATA_DIRECTORY_VARIABLE: str(directory)})
        web_settings = read_web_settings(environment)
        assert web_settings is not None
        self.web_settings = web_settings
        self.start()

    def start(self) -> None:
        """Start the service, or start it again."""
        client = self.server.make_client()
        self.app = make_app(self.settings, self.web_settings, client, self.clock)


class Browser:
    """A browser with its own cookies, which follows no redirect by itself."""

    def __init__(self, website: Website) -> None:
        self.website = website
        self.cookies: dict[str, str] = {}
        self.last_cookie_headers: list[str] = []

    def send(self, method: str, path: str, **options: Any) -> httpx.Response:
        """Send what a browser sends if a page of the website itself makes the request."""
        origin = self.website.web_settings.origin
        headers = {"Host": urlsplit(origin).netloc, "Origin": origin} | options.pop("headers", {})
        if method == "GET":
            headers.pop("Origin", None)
        headers = {name: value for name, value in headers.items() if value is not None}
        if self.cookies:
            headers["Cookie"] = "; ".join(f"{name}={value}" for name, value in self.cookies.items())

        async def send() -> httpx.Response:
            transport = httpx.ASGITransport(self.website.app)
            async with httpx.AsyncClient(transport=transport, base_url=origin) as client:
                return await client.request(method, path, headers=headers, **options)

        response = asyncio.run(send())
        self.last_cookie_headers = response.headers.get_list("Set-Cookie")
        for header in self.last_cookie_headers:
            name, _, rest = header.partition("=")
            value = rest.partition(";")[0].strip('"')
            self.cookies.pop(name, None)
            if "Max-Age=0" not in header:
                self.cookies[name] = value
        return response

    def start_sign_in(self) -> str:
        """Press the button, and return the link to Bluesky."""
        response = self.send("POST", "/sign-in")
        assert response.status_code == 303, response.text
        return response.headers["Location"]

    def come_back(self, address: str) -> httpx.Response:
        """Open the address to which Bluesky sent the browser."""
        origin = self.website.web_settings.origin
        assert address.startswith(f"{origin}{CALLBACK_PATH}?")
        return self.send("GET", address.removeprefix(origin))

    def sign_in(self) -> None:
        response = self.come_back(self.website.server.approve(self.start_sign_in()))
        assert (response.status_code, response.headers["Location"]) == (303, "/")

    @property
    def is_signed_in(self) -> bool:
        status = self.send("GET", "/api/status").status_code
        assert status in (200, 401)
        return status == 200


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock(NOW)


@pytest.fixture
def ledger(tmp_path: Path) -> Iterator[sqlite3.Connection]:
    with closing(open_ledger(tmp_path / LEDGER_FILE, NOW)) as connection:
        bind_owner(connection, FakeBluesky.did)
        yield connection


@pytest.fixture
def website(tmp_path: Path, clock: FakeClock, ledger: sqlite3.Connection) -> Website:
    website = Website(tmp_path, clock, PUBLIC_ENVIRONMENT)
    website.server.client_files[CLIENT_ID] = read_client_file(tmp_path, clock)
    return website


def read_client_file(directory: Path, clock: FakeClock) -> dict[str, Any]:
    """Return what the command prints for the user to publish."""
    environment = {DATA_DIRECTORY_VARIABLE: str(directory), **PUBLIC_ENVIRONMENT}
    with pytest.MonkeyPatch.context() as patch:
        printed: list[str] = []
        patch.setattr("builtins.print", lambda text, **_: printed.append(text))
        arguments = ["client-metadata"]
        assert run(arguments, environment, FakeBluesky(clock).make_client(), clock) == 0
    document = json.loads(printed[0])
    assert isinstance(document, dict)
    return document


@pytest.fixture
def browser(website: Website) -> Browser:
    return Browser(website)


# The sign-in


def test_owner_signs_in_and_out(
    website: Website, browser: Browser, ledger: sqlite3.Connection
) -> None:
    assert not browser.is_signed_in
    assert 'action="/sign-in"' in browser.send("GET", "/").text

    browser.sign_in()

    assert browser.is_signed_in
    assert 'action="/sign-out"' in browser.send("GET", "/").text
    # The website asked only who the user is, and kept no way to use the account.
    (request,) = (form for name, form in website.server.forms if name == "par")
    assert request["scope"] == "atproto"
    assert website.server.live_session_count == 0
    assert not Browser(website).is_signed_in
    # Whoever has a copy of the ledger cannot use the website.
    assert not any(secret in "\n".join(ledger.iterdump()) for secret in browser.cookies.values())

    cookies = dict(browser.cookies)
    assert browser.send("POST", "/sign-out").status_code == 303
    assert browser.cookies == {}
    browser.cookies = cookies
    assert not browser.is_signed_in


def test_website_on_this_computer_needs_no_public_file(
    tmp_path: Path, clock: FakeClock, ledger: sqlite3.Connection
) -> None:
    browser = Browser(Website(tmp_path, clock, {WEB_ORIGIN_VARIABLE: LOCAL_ORIGIN}))

    browser.sign_in()

    assert browser.is_signed_in
    assert browser.website.server.live_session_count == 0


def test_cookies_are_only_for_this_host_and_not_for_scripts(browser: Browser) -> None:
    link = browser.start_sign_in()
    headers = list(browser.last_cookie_headers)
    browser.come_back(browser.website.server.approve(link))
    headers += browser.last_cookie_headers

    assert len(headers) == 3
    for header in headers:
        name, *attributes = header.split("; ")
        assert name.startswith("__Host-")
        assert {"HttpOnly", "Path=/", "SameSite=lax", "Secure"} <= set(attributes)
        assert not any(attribute.startswith("Domain") for attribute in attributes)


def test_another_account_is_refused(browser: Browser) -> None:
    browser.website.server.token_changes = {"sub": OTHER_DID}

    response = browser.come_back(browser.website.server.approve(browser.start_sign_in()))

    assert response.status_code == 403
    assert "another account" in response.text
    assert FakeBluesky.handle not in response.text
    assert not browser.is_signed_in
    assert browser.website.server.live_session_count == 0


def test_sign_in_without_a_confirmed_identity_is_refused(browser: Browser) -> None:
    browser.website.server.token_changes = {"scope": "other"}

    response = browser.come_back(browser.website.server.approve(browser.start_sign_in()))

    assert response.status_code == 403
    assert not browser.is_signed_in


def test_nobody_comes_in_while_the_ledger_has_no_account(tmp_path: Path, clock: FakeClock) -> None:
    browser = Browser(Website(tmp_path, clock, {WEB_ORIGIN_VARIABLE: LOCAL_ORIGIN}))

    response = browser.send("POST", "/sign-in")

    assert response.status_code == 409
    assert "no account" in response.text
    assert browser.website.server.forms == []


def test_answer_works_only_once(browser: Browser) -> None:
    link = browser.start_sign_in()
    cookies = dict(browser.cookies)
    address = browser.website.server.approve(link)
    assert browser.come_back(address).status_code == 303

    copy = Browser(browser.website)
    copy.cookies = cookies
    exchanges = len(browser.website.server.forms)
    assert copy.come_back(address).status_code == 403
    assert not copy.is_signed_in
    # The website itself refuses it, and not only Bluesky.
    assert len(browser.website.server.forms) == exchanges


def test_answer_of_another_browser_is_refused(website: Website) -> None:
    """Otherwise, a link could sign a user in with the sign-in of somebody else."""
    first, second, third = Browser(website), Browser(website), Browser(website)
    address = website.server.approve(first.start_sign_in())
    second.start_sign_in()

    for browser in (second, third):
        assert browser.come_back(address).status_code == 403
        assert not browser.is_signed_in
    assert first.come_back(address).status_code == 303


@pytest.mark.parametrize(
    "changes",
    [
        {"state": "wrong"},
        {"state": None},
        {"iss": "https://other.example"},
        {"iss": None},
        {"code": "code-99"},
        {"code": None},
        {"code": None, "error": "access_denied"},
    ],
)
def test_altered_answer_is_refused(browser: Browser, changes: dict[str, str | None]) -> None:
    link = browser.start_sign_in()

    response = browser.come_back(browser.website.server.approve(link, **changes))

    assert response.status_code == 403
    assert not browser.is_signed_in


def test_sign_in_that_takes_too_long_is_refused(browser: Browser, clock: FakeClock) -> None:
    address = browser.website.server.approve(browser.start_sign_in())
    clock.time += SIGN_IN_LIFETIME

    assert browser.come_back(address).status_code == 403


def test_many_started_sign_ins_do_not_fill_the_memory(website: Website) -> None:
    first, last = Browser(website), Browser(website)
    old_address = website.server.approve(first.start_sign_in())
    for _ in range(30):
        Browser(website).start_sign_in()
    last.sign_in()

    assert first.come_back(old_address).status_code == 403


def test_slow_sign_ins_of_strangers_do_not_use_up_the_service(
    website: Website, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Bluesky answers only one sign-in at a time, and the others end at once."""
    monkeypatch.setattr(browser_access, "_LONGEST_WAIT", timedelta(0))
    owner = Browser(website)
    address = website.server.approve(owner.start_sign_in())
    statuses: list[int] = []

    def act_during_a_request(name: str) -> None:
        website.server.before_form = lambda name: None
        statuses.append(Browser(website).send("POST", "/sign-in").status_code)
        statuses.append(owner.come_back(address).status_code)

    website.server.before_form = act_during_a_request

    assert Browser(website).send("POST", "/sign-in").status_code == 303

    assert statuses == [503, 503]
    # The owner reloads the page, and the answer from Bluesky still works.
    assert owner.come_back(address).status_code == 303
    assert owner.is_signed_in


def test_outage_shows_nothing_about_the_account(browser: Browser) -> None:
    server = browser.website.server
    # The address of the first request has the DID in it.
    server.bluesky.lookup_answers.append(httpx.Response(503))
    response = browser.send("POST", "/sign-in")
    assert response.status_code == 502
    assert not any(name in response.text for name in (FakeBluesky.did, FakeBluesky.handle))

    server.answers["par"] = httpx.Response(503)
    assert browser.send("POST", "/sign-in").status_code == 502

    server.answers["token"] = httpx.Response(503)
    response = browser.come_back(server.approve(browser.start_sign_in()))
    assert response.status_code == 502
    assert not browser.is_signed_in


def test_failure_to_end_the_session_does_not_keep_the_owner_out(browser: Browser) -> None:
    browser.website.server.answers["revoke"] = httpx.Response(503)

    browser.sign_in()

    assert browser.is_signed_in


# The session of a browser


def test_session_outlives_a_restart_and_then_ends(
    website: Website, browser: Browser, clock: FakeClock, ledger: sqlite3.Connection
) -> None:
    browser.sign_in()
    website.start()
    clock.time += SESSION_LIFETIME - timedelta(seconds=1)
    assert browser.is_signed_in

    clock.time += timedelta(seconds=1)
    assert not browser.is_signed_in

    browser.sign_in()
    assert ledger.execute("SELECT count(*) FROM browser_sessions").fetchone() == (1,)


def test_new_sign_in_replaces_the_session_of_the_browser(browser: Browser) -> None:
    browser.sign_in()
    old_cookies = dict(browser.cookies)
    browser.sign_in()

    assert browser.is_signed_in
    browser.cookies = old_cookies
    assert not browser.is_signed_in


def test_command_signs_out_every_browser(
    tmp_path: Path, website: Website, clock: FakeClock, capsys: pytest.CaptureFixture[str]
) -> None:
    browsers = [Browser(website), Browser(website)]
    for browser in browsers:
        browser.sign_in()
    environment = {DATA_DIRECTORY_VARIABLE: str(tmp_path)}
    client = website.server.make_client()

    assert run(["sign-out-browsers", "--json"], environment, client, clock) == 0

    assert json.loads(capsys.readouterr().out) == {"browser_count": 2}
    assert not any(browser.is_signed_in for browser in browsers)


# Other websites


@pytest.mark.parametrize(
    "origin",
    [None, "null", "https://evil.example", f"{ORIGIN}.evil.example", "http://blocker.example"],
)
def test_other_website_cannot_use_the_cookie(
    browser: Browser, ledger: sqlite3.Connection, origin: str | None
) -> None:
    browser.sign_in()
    body = {"text": OTHER_DID, "is_plain_list": True}

    for path in ("/api/previews", "/sign-in", "/sign-out"):
        response = browser.send("POST", path, json=body, headers={"Origin": origin})
        assert (response.status_code, response.json()["error"]["name"]) == (403, "wrong_origin")

    assert ledger.execute("SELECT count(*) FROM tasks").fetchone() == (0,)
    assert browser.is_signed_in
    assert browser.send("POST", "/api/previews", json=body).status_code == 202


@pytest.mark.parametrize("host", ["evil.example", "blocker.example:8080", "127.0.0.1"])
def test_other_host_name_is_refused(browser: Browser, host: str) -> None:
    """Another website can point its own name at this address, and is then its own origin."""
    browser.sign_in()

    for method, path in (("GET", "/"), ("GET", "/api/status"), ("POST", "/api/previews")):
        response = browser.send(method, path, headers={"Host": host, "Origin": f"https://{host}"})
        assert (response.status_code, response.json()["error"]["name"]) == (421, "wrong_host")
    assert browser.send("GET", HEALTH_PATH, headers={"Host": host}).status_code == 200


def test_program_with_a_token_needs_no_origin_or_host(
    website: Website, ledger: sqlite3.Connection
) -> None:
    token = create_token(ledger, "bot", NOW)
    headers = {"Authorization": f"Bearer {token}", "Host": "web:8080", "Origin": None}
    body = {"text": OTHER_DID, "is_plain_list": True}

    assert Browser(website).send("POST", "/api/previews", json=body, headers=headers).is_success


def test_wrong_token_is_refused_even_with_a_good_cookie(browser: Browser) -> None:
    browser.sign_in()

    response = browser.send("GET", "/api/status", headers={"Authorization": "Bearer wrong"})

    assert response.status_code == 401


def test_stranger_sees_only_the_sign_in(browser: Browser) -> None:
    stranger = Browser(browser.website)
    browser.sign_in()

    for path in ("/", "/jobs", "/jobs/1", "/unknown"):
        response = stranger.send("GET", path)
        assert response.status_code == 401
        assert 'action="/sign-in"' in response.text
        assert "<script" not in response.text
    for path in ("/api/status", "/api/unknown"):
        assert stranger.send("GET", path).json()["error"]["name"] == "unauthorized"
    assert 'src="/static/block.js"' in browser.send("GET", "/").text
    assert 'src="/static/jobs.js"' in browser.send("GET", "/jobs").text
    assert 'src="/static/job.js"' in browser.send("GET", "/jobs/1").text


def test_files_of_the_pages_are_sent_with_their_types(browser: Browser) -> None:
    for name, content_type in (("app.css", "text/css"), ("block.js", "text/javascript")):
        response = browser.send("GET", f"/static/{name}")
        assert response.status_code == 200
        assert response.headers["Content-Type"].startswith(content_type)
        assert response.headers["X-Content-Type-Options"] == "nosniff"
    browser.sign_in()
    for name in ("unknown.js", "block.html", "..%2fpages.py", "../pages.py"):
        assert browser.send("GET", f"/static/{name}").status_code == 404


def test_pages_run_only_their_own_scripts_and_fit_in_no_frame(browser: Browser) -> None:
    responses = [browser.send("GET", "/"), browser.send("GET", f"{CALLBACK_PATH}?state=x")]
    browser.sign_in()
    responses.append(browser.send("GET", "/jobs/1"))
    for response in responses:
        policy = response.headers["Content-Security-Policy"].split("; ")
        assert {"default-src 'none'", "script-src 'self'", "frame-ancestors 'none'"} <= set(policy)
        # A name that a stranger chose cannot become a part of the page.
        assert "require-trusted-types-for 'script'" in policy
        assert not any("unsafe" in directive for directive in policy)
        assert response.headers["Cache-Control"] == "no-store"
        # A browser hides the origin of a form under `no-referrer`, and the form then fails.
        assert response.headers["Referrer-Policy"] == "same-origin"


# Settings


@pytest.mark.parametrize(
    ("origin", "client_id"),
    [
        (f"{ORIGIN}/", CLIENT_ID),
        ("https://Blocker.example", CLIENT_ID),
        (f"{ORIGIN}:443", CLIENT_ID),
        ("http://blocker.example", CLIENT_ID),
        ("http://127.0.0.1.evil.example", None),
        (ORIGIN, None),
        (ORIGIN, "https://files.example"),
        (ORIGIN, "https://files.example/"),
        (ORIGIN, "https://files.example:8443/client.json"),
        (ORIGIN, "http://files.example/client.json"),
        (LOCAL_ORIGIN, CLIENT_ID),
        ("http://127.0.0.1:80", None),
        ("", CLIENT_ID),
    ],
)
def test_website_settings_that_cannot_work_are_refused(origin: str, client_id: str | None) -> None:
    with pytest.raises(SettingsError):
        read_web_settings({WEB_ORIGIN_VARIABLE: origin, WEB_CLIENT_ID_VARIABLE: client_id or ""})


def test_website_is_optional() -> None:
    assert read_web_settings({WEB_ORIGIN_VARIABLE: ""}) is None
    assert WebSettings(origin="https://blocker.example:8443", client_id=CLIENT_ID).host == (
        "blocker.example:8443"
    )


def test_public_file_is_only_for_a_public_website(
    tmp_path: Path, clock: FakeClock, capsys: pytest.CaptureFixture[str]
) -> None:
    client = FakeBluesky(clock).make_client()
    for origin in ("", LOCAL_ORIGIN):
        environment = {DATA_DIRECTORY_VARIABLE: str(tmp_path), WEB_ORIGIN_VARIABLE: origin}
        assert run(["client-metadata", "--json"], environment, client, clock) == 1
        assert json.loads(capsys.readouterr().out)["error"]["name"] == "invalid_settings"
