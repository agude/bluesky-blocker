"""The website and its HTTP API, which bots use too.

The API answers with the documents and the error names of the command line. It reads and writes
only the ledger. Work that needs the account becomes a task for the worker, and the answer is that
task. Only the sign-in of a browser sends requests to Bluesky.

A program shows a token. A browser has a cookie, which it also sends if another website makes it
do so. The rules for the host and the origin are against that.

Only this module needs the `web` extra.
"""

import json
import sqlite3
from collections.abc import Callable, Mapping
from collections.abc import Set as AbstractSet
from contextlib import closing
from dataclasses import MISSING, dataclass, fields
from datetime import timedelta
from http import HTTPStatus
from typing import Any, TypeVar, get_type_hints

import uvicorn
from starlette.applications import Starlette
from starlette.concurrency import run_in_threadpool
from starlette.exceptions import HTTPException
from starlette.middleware import Middleware
from starlette.requests import Request
from starlette.responses import HTMLResponse, RedirectResponse, Response
from starlette.routing import Route
from starlette.types import ASGIApp, Receive, Scope, Send

from bluesky_blocker import connections, operations
from bluesky_blocker.api_tokens import is_valid_token
from bluesky_blocker.browser_access import (
    CALLBACK_PATH,
    SESSION_LIFETIME,
    SIGN_IN_LIFETIME,
    BrowserSignIns,
    SignInBusyError,
    end_session,
    is_valid_session,
)
from bluesky_blocker.candidates import CandidatesError, is_storable
from bluesky_blocker.clock import Clock, SystemClock
from bluesky_blocker.config import Settings, WebSettings
from bluesky_blocker.connections import answer_connection, read_connection, request_connection
from bluesky_blocker.documents import (
    Document,
    make_choice_document,
    make_connection_document,
    make_items_document,
    make_job_status_document,
    make_posts_document,
    make_status_document,
)
from bluesky_blocker.errors import USER_ERRORS, ConnectUnavailableError, make_error_document
from bluesky_blocker.exclusions import Choice, Exclusion
from bluesky_blocker.identity import IdentityError
from bluesky_blocker.job_posts import list_job_posts
from bluesky_blocker.jobs import (
    ItemFilter,
    TieKind,
    cancel_job,
    find_items,
    read_item_page,
    set_choices,
)
from bluesky_blocker.ledger import ItemStatus, open_ledger
from bluesky_blocker.oauth import NotSignedInError, SignInError
from bluesky_blocker.pages import (
    ACCOUNT_PAGE,
    ASSETS,
    BLOCK_PAGE,
    JOB_PAGE,
    JOBS_PAGE,
    make_sign_in_page,
)
from bluesky_blocker.shown_sign_in import read_shown_sign_in
from bluesky_blocker.status import read_overview
from bluesky_blocker.tasks import (
    add_task,
    list_tasks,
    make_task_document,
    make_tasks_document,
    read_task,
)
from bluesky_blocker.worker import LEDGER_FILE
from bluesky_blocker.xrpc import XrpcClient, XrpcError

# This path says only that the service answers, for the check of a container.
HEALTH_PATH = "/health"

_HOME_PATH = "/"
_SIGN_IN_PATH = "/sign-in"
_SIGN_OUT_PATH = "/sign-out"
_ACCOUNT_PATH = "/account"
_ASSET_DIRECTORY = "/static/"
# A browser needs these before it is signed in. They show nothing about the account.
_PUBLIC_PATHS = frozenset(
    {_SIGN_IN_PATH, CALLBACK_PATH, _SIGN_OUT_PATH, *(_ASSET_DIRECTORY + name for name in ASSETS)}
)
_API_DIRECTORY = "/api/"

# Names and descriptions come from strangers. Even if a script made a mistake with one, the browser
# would run nothing in it, and send nothing to another website.
_CONTENT_SECURITY_POLICY = "; ".join(
    [
        "default-src 'none'",
        "script-src 'self'",
        "style-src 'self'",
        "img-src https://cdn.bsky.app",
        "connect-src 'self' https://public.api.bsky.app",
        # After the sign-in form is sent, the browser goes on to Bluesky's page, on any server.
        "form-action 'self' https:",
        "frame-ancestors 'none'",
        "base-uri 'none'",
        "require-trusted-types-for 'script'",
        "trusted-types 'none'",
    ]
)

# A candidates file with 10,000 accounts has a few megabytes.
MAXIMUM_BODY_SIZE = 20_000_000
_DEFAULT_PAGE_SIZE = 100
_MAXIMUM_PAGE_SIZE = 1_000
_DEFAULT_TASK_COUNT = 20

_STATUS_BY_ERROR = {
    "unknown_task": HTTPStatus.NOT_FOUND,
    "unknown_job": HTTPStatus.NOT_FOUND,
    "unknown_account": HTTPStatus.NOT_FOUND,
    "unknown_connection": HTTPStatus.NOT_FOUND,
    "connect_unavailable": HTTPStatus.CONFLICT,
    "wrong_job_state": HTTPStatus.CONFLICT,
    "job_refused": HTTPStatus.CONFLICT,
    "invalid_input": HTTPStatus.BAD_REQUEST,
    "ledger_unavailable": HTTPStatus.SERVICE_UNAVAILABLE,
}
# The errors that only HTTP has. A program can rely on these names, like those in `errors.py`.
_NAME_BY_STATUS = {
    401: "unauthorized",
    403: "wrong_origin",
    404: "unknown_address",
    405: "wrong_method",
    413: "body_too_large",
    421: "wrong_host",
    500: "internal_error",
}

_T = TypeVar("_T")


@dataclass(frozen=True, kw_only=True)
class _Call:
    """One request, with what its handler needs."""

    connection: sqlite3.Connection
    settings: Settings
    web_settings: WebSettings | None
    clock: Clock
    path: Mapping[str, Any]
    query: Mapping[str, str]
    body: Document


_Handler = Callable[[_Call], Document]


def run_web(settings: Settings, web_settings: WebSettings | None, host: str, port: int) -> None:
    """Answer requests until the process is stopped.

    Raises LedgerError or sqlite3.OperationalError at once if the ledger cannot be used.
    """
    clock = SystemClock()
    open_ledger(settings.data_directory / LEDGER_FILE, clock.now()).close()
    uvicorn.run(
        make_app(settings, web_settings, XrpcClient(clock), clock),
        host=host,
        port=port,
        lifespan="off",
        ws="none",
        # An address can hold a secret, such as the code of a sign-in.
        access_log=False,
        server_header=False,
        # A header must not decide which address a request came from.
        proxy_headers=False,
    )


def make_app(
    settings: Settings, web_settings: WebSettings | None, client: XrpcClient, clock: Clock
) -> Starlette:
    """Return the service as an ASGI application. Without `web_settings`, it has only the API."""

    def add_route(method: str, path: str, handle: _Handler, status: int = HTTPStatus.OK) -> Route:
        async def answer(request: Request) -> Response:
            body = await _read_body(request)
            document = await run_in_threadpool(
                _carry_out, settings, web_settings, clock, handle, request, body
            )
            return _make_response(document, status)

        return Route(path, answer, methods=[method])

    task = HTTPStatus.ACCEPTED
    pages = [] if web_settings is None else _make_pages(settings, web_settings, client, clock)
    return Starlette(
        routes=[
            *pages,
            Route(HEALTH_PATH, _answer_health, methods=["GET"]),
            add_route("GET", "/api/status", _read_status),
            add_route("GET", "/api/tasks", _read_tasks),
            add_route("GET", "/api/tasks/{task_id:int}", _read_task),
            add_route("GET", "/api/jobs/{job_id:int}", _read_job),
            add_route("GET", "/api/jobs/{job_id:int}/items", _read_items),
            add_route("GET", "/api/jobs/{job_id:int}/posts", _read_posts),
            add_route("GET", "/api/connections/{connection_id:int}", _read_connection),
            add_route("POST", "/api/connections", _connect, task),
            add_route("POST", "/api/previews", _preview, task),
            add_route("POST", "/api/collections", _collect, task),
            add_route("POST", "/api/collections/posts", _collect_posts, task),
            add_route("POST", "/api/jobs/{job_id:int}/choices", _choose),
            add_route("POST", "/api/jobs/{job_id:int}/start", _start, task),
            add_route("POST", "/api/jobs/{job_id:int}/cancel", _cancel),
            add_route("POST", "/api/jobs/{job_id:int}/resume", _resume, task),
            add_route("POST", "/api/jobs/{job_id:int}/revert", _revert, task),
            add_route("POST", "/api/jobs/{job_id:int}/rerun", _rerun, task),
        ],
        # Outside the routes, so that a new route cannot forget it.
        middleware=[
            Middleware(_AccessGuard, settings=settings, web_settings=web_settings, clock=clock)
        ],
        exception_handlers={
            HTTPException: _answer_http_error,
            Exception: _answer_unexpected_error,
            **dict.fromkeys(USER_ERRORS, _answer_user_error),
        },
    )


class _AccessGuard:
    """Refuses every request without a valid token or a browser that is signed in.

    Only the health and the pages for the sign-in are open to everybody.
    """

    def __init__(
        self, app: ASGIApp, settings: Settings, web_settings: WebSettings | None, clock: Clock
    ) -> None:
        self._app = app
        self._settings = settings
        self._web_settings = web_settings
        self._clock = clock

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        assert scope["type"] == "http"
        request = Request(scope)
        refusal = None
        if request.scope["path"] != HEALTH_PATH:
            try:
                refusal = await self._find_refusal(request)
            except USER_ERRORS as error:
                refusal = _answer_user_error(request, error)
        await (refusal or self._app)(scope, receive, send)

    async def _find_refusal(self, request: Request) -> Response | None:
        """Return the answer to a request that must go no further, or None."""
        scheme, _, token = request.headers.get("Authorization", "").partition(" ")
        if scheme.lower() == "bearer":
            # No other website can make a browser send this header.
            is_allowed = await run_in_threadpool(self._is_valid_token, token.strip())
            return None if is_allowed else _make_unauthorized_answer()
        web_settings = self._web_settings
        if web_settings is None:
            return _make_unauthorized_answer()

        # Another website can have a name that leads to this address, and then read the answers.
        if request.headers.getlist("Host") != [web_settings.host]:
            return _make_http_error(421, f"open {web_settings.origin} instead")
        # A cookie alone does not show which website made the browser send a request.
        is_change = request.method not in ("GET", "HEAD")
        if is_change and request.headers.getlist("Origin") != [web_settings.origin]:
            return _make_http_error(403, "the request came from another website")
        if request.scope["path"] in _PUBLIC_PATHS:
            return None
        secret = request.cookies.get(_name_cookie(web_settings, "session"))
        if secret is not None and await run_in_threadpool(self._is_signed_in, secret):
            return None
        if is_change or request.scope["path"].startswith(_API_DIRECTORY):
            return _make_unauthorized_answer()
        # A person opened a page. The status tells everything else that it is not that page.
        return _make_page(make_sign_in_page(), HTTPStatus.UNAUTHORIZED)

    def _is_valid_token(self, token: str) -> bool:
        with _open_ledger(self._settings, self._clock) as connection:
            return is_valid_token(connection, token)

    def _is_signed_in(self, secret: str) -> bool:
        with _open_ledger(self._settings, self._clock) as connection:
            return is_valid_session(connection, secret, self._clock.now())


# Pages


def _make_pages(
    settings: Settings, web_settings: WebSettings, client: XrpcClient, clock: Clock
) -> list[Route]:
    """Return the routes for a browser, which signs in, comes back from Bluesky, and signs out."""
    sign_ins = BrowserSignIns(web_settings, client, clock)
    session_cookie = _name_cookie(web_settings, "session")
    sign_in_cookie = _name_cookie(web_settings, "sign-in")

    def set_cookie(response: Response, name: str, value: str, lifetime: timedelta) -> None:
        response.set_cookie(
            name,
            value,
            max_age=int(lifetime.total_seconds()),
            httponly=True,
            secure=not web_settings.is_local,
            # Not `strict`, because the browser comes back from Bluesky's page.
            samesite="lax",
        )

    async def show_block_page(_: Request) -> Response:
        return _make_page(BLOCK_PAGE)

    async def show_jobs_page(_: Request) -> Response:
        return _make_page(JOBS_PAGE)

    async def show_account_page(_: Request) -> Response:
        return _make_page(ACCOUNT_PAGE)

    def take_answer(request: Request) -> Response:
        """Pass what came back from Bluesky on to the worker. The guard let in only the owner."""
        query = request.url.query
        with _open_ledger(settings, clock) as connection:
            state = request.query_params.get("state", "")
            connection_id = answer_connection(connection, state, query)
        # Without the code in the address, which would stay in the history of the browser.
        number = "unknown" if connection_id is None else connection_id
        return _redirect(f"{_ACCOUNT_PATH}?connection={number}")

    async def show_job_page(_: Request) -> Response:
        return _make_page(JOB_PAGE)

    def start(_: Request) -> Response:
        try:
            with _open_ledger(settings, clock) as connection:
                secret, link = sign_ins.start(connection)
        except (SignInError, IdentityError, XrpcError) as error:
            return _make_problem_answer(error)
        response = _redirect(link)
        set_cookie(response, sign_in_cookie, secret, SIGN_IN_LIFETIME)
        return response

    def finish(request: Request) -> Response:
        try:
            with _open_ledger(settings, clock) as connection:
                secret = sign_ins.finish(
                    connection, request.cookies.get(sign_in_cookie, ""), request.url.query
                )
                end_session(connection, request.cookies.get(session_cookie, ""))
        except (SignInError, XrpcError) as error:
            return _make_problem_answer(error)
        response = _redirect(_HOME_PATH)
        set_cookie(response, session_cookie, secret, SESSION_LIFETIME)
        set_cookie(response, sign_in_cookie, "", timedelta(0))
        return response

    def sign_out(request: Request) -> Response:
        with _open_ledger(settings, clock) as connection:
            end_session(connection, request.cookies.get(session_cookie, ""))
        response = _redirect(_HOME_PATH)
        set_cookie(response, session_cookie, "", timedelta(0))
        return response

    # Starlette runs a function that is not `async` in a thread.
    return [
        Route(_HOME_PATH, show_block_page, methods=["GET"]),
        Route("/jobs", show_jobs_page, methods=["GET"]),
        # The script of the page finds out whether the job exists.
        Route("/jobs/{job_id:int}", show_job_page, methods=["GET"]),
        Route(_ASSET_DIRECTORY + "{name}", _send_asset, methods=["GET"]),
        Route(_SIGN_IN_PATH, start, methods=["POST"]),
        Route(CALLBACK_PATH, finish, methods=["GET"]),
        Route(_SIGN_OUT_PATH, sign_out, methods=["POST"]),
        Route(_ACCOUNT_PATH, show_account_page, methods=["GET"]),
        Route(connections.CALLBACK_PATH, take_answer, methods=["GET"]),
    ]


def _name_cookie(web_settings: WebSettings, name: str) -> str:
    """Return the full name of a cookie.

    With the prefix, a browser takes the cookie only from this host, and not from another one of
    the same domain. The prefix needs HTTPS.
    """
    return name if web_settings.is_local else f"__Host-{name}"


def _make_problem_answer(error: Exception) -> Response:
    """Show a stranger no more than necessary. An error of a request can name the account."""
    match error:
        case NotSignedInError():
            return _make_page(make_sign_in_page(str(error)), HTTPStatus.CONFLICT)
        case SignInBusyError():
            return _make_page(make_sign_in_page(str(error)), HTTPStatus.SERVICE_UNAVAILABLE)
        case SignInError():
            return _make_page(make_sign_in_page(str(error)), HTTPStatus.FORBIDDEN)
        case _:
            return _make_page(make_sign_in_page("Bluesky did not answer"), HTTPStatus.BAD_GATEWAY)


def _make_page(html: str, status: int = HTTPStatus.OK) -> Response:
    headers = {
        "Cache-Control": "no-store",
        "Content-Security-Policy": _CONTENT_SECURITY_POLICY,
        # The address of the page after the sign-in has the code, so no other website may see it.
        # With `no-referrer`, a browser would hide the origin of the forms from this one too.
        "Referrer-Policy": "same-origin",
        "X-Content-Type-Options": "nosniff",
    }
    return HTMLResponse(html, status, headers=headers)


async def _send_asset(request: Request) -> Response:
    asset = ASSETS.get(request.path_params["name"])
    if asset is None:
        raise HTTPException(HTTPStatus.NOT_FOUND)
    content, content_type = asset
    # A browser must not mix the files of two versions.
    headers = {"Cache-Control": "no-cache", "X-Content-Type-Options": "nosniff"}
    return Response(content, headers=headers, media_type=content_type)


def _redirect(address: str) -> Response:
    headers = {"Cache-Control": "no-store", "Referrer-Policy": "same-origin"}
    return RedirectResponse(address, HTTPStatus.SEE_OTHER, headers=headers)


# Handlers


def _read_status(call: _Call) -> Document:
    return _describe_status(call, job_id=None)


def _read_job(call: _Call) -> Document:
    return _describe_status(call, job_id=call.path["job_id"])


def _describe_status(call: _Call, job_id: int | None) -> Document:
    _check_names(call.query, set())
    sign_in = read_shown_sign_in(call.connection)
    overview = read_overview(call.connection, call.settings, call.clock.now(), sign_in)
    return make_status_document(overview, job_id)


def _read_tasks(call: _Call) -> Document:
    _check_names(call.query, {"limit"})
    limit = _read_number(call.query, "limit", _DEFAULT_TASK_COUNT, 1, _MAXIMUM_PAGE_SIZE)
    return make_tasks_document(list_tasks(call.connection, limit))


def _read_task(call: _Call) -> Document:
    _check_names(call.query, set())
    return make_task_document(read_task(call.connection, call.path["task_id"]))


def _read_connection(call: _Call) -> Document:
    _check_names(call.query, set())
    return make_connection_document(read_connection(call.connection, call.path["connection_id"]))


def _connect(call: _Call) -> Document:
    """Ask the worker for a link to Bluesky's page, where the owner gives it the right to block."""
    _check_names(call.body, set())
    if call.web_settings is None or not call.web_settings.can_connect:
        raise ConnectUnavailableError(
            "this website cannot connect the account. Run `bluesky-blocker sign-in` instead"
        )
    connection_id = request_connection(call.connection, call.clock.now())
    return make_connection_document(read_connection(call.connection, connection_id))


def _read_items(call: _Call) -> Document:
    query = call.query
    _check_names(query, {"status", "excluded", "followed", "tie", "after", "limit"})
    job_id = call.path["job_id"]
    is_followed = _read_choice(query, "followed", {"true": True, "false": False})
    page = read_item_page(
        call.connection,
        job_id,
        ItemFilter(
            status=_read_choice(query, "status", {value.value: value for value in ItemStatus}),
            exclusion=_read_choice(query, "excluded", {value.value: value for value in Exclusion}),
            is_followed=is_followed,
            tie=_read_choice(query, "tie", {value.value: value for value in TieKind}),
        ),
        cursor=_read_number(query, "after", 0, 0, None),
        limit=_read_number(query, "limit", _DEFAULT_PAGE_SIZE, 1, _MAXIMUM_PAGE_SIZE),
    )
    return make_items_document(job_id, page)


def _read_posts(call: _Call) -> Document:
    _check_names(call.query, set())
    job_id = call.path["job_id"]
    return make_posts_document(job_id, list_job_posts(call.connection, job_id))


def _preview(call: _Call) -> Document:
    return _add_task(call, _make_request(operations.PreviewRequest, call.body))


def _collect(call: _Call) -> Document:
    return _add_task(call, _make_request(operations.CollectRequest, call.body))


def _collect_posts(call: _Call) -> Document:
    urls = call.body.get("urls")
    if not isinstance(urls, list) or not urls or not all(isinstance(url, str) for url in urls):
        raise CandidatesError("urls must be a list with at least one post address")
    rest = {name: value for name, value in call.body.items() if name != "urls"}
    return _add_task(call, _make_request(operations.CollectPostsRequest, rest, urls=tuple(urls)))


def _start(call: _Call) -> Document:
    return _add_task(call, _make_request(operations.StartRequest, call.body, **call.path))


def _resume(call: _Call) -> Document:
    return _add_task(call, _make_request(operations.ResumeRequest, call.body, **call.path))


def _revert(call: _Call) -> Document:
    return _add_task(call, _make_request(operations.RevertRequest, call.body, **call.path))


def _rerun(call: _Call) -> Document:
    return _add_task(call, _make_request(operations.RerunRequest, call.body, **call.path))


def _add_task(call: _Call, request: operations.Request) -> Document:
    task_id = add_task(call.connection, request, call.clock.now())
    return make_task_document(read_task(call.connection, task_id))


def _choose(call: _Call) -> Document:
    choices: dict[object, Choice | None] = {choice.value: choice for choice in Choice}
    choices[None] = None
    _check_names(call.body, {"dids", "choice"})
    dids, choice = call.body.get("dids"), call.body.get("choice", "")
    if not isinstance(dids, list) or not dids or not all(isinstance(did, str) for did in dids):
        raise CandidatesError("dids must be a list with at least one DID")
    if not isinstance(choice, (str, type(None))) or choice not in choices:
        raise CandidatesError("choice must be selected, deselected, or null")
    job_id = call.path["job_id"]
    summary = set_choices(call.connection, job_id, set(dids), choices[choice])
    return make_choice_document(summary, find_items(call.connection, job_id, set(dids)))


def _cancel(call: _Call) -> Document:
    _check_names(call.body, {"only_preview"})
    only_preview = call.body.get("only_preview", False)
    if not isinstance(only_preview, bool):
        raise CandidatesError("only_preview has the wrong type")
    job_id = call.path["job_id"]
    status = cancel_job(call.connection, job_id, call.clock.now(), only_preview=only_preview)
    return make_job_status_document(job_id, status)


# Requests


def _open_ledger(settings: Settings, clock: Clock) -> "closing[sqlite3.Connection]":
    return closing(open_ledger(settings.data_directory / LEDGER_FILE, clock.now()))


def _carry_out(
    settings: Settings,
    web_settings: WebSettings | None,
    clock: Clock,
    handle: _Handler,
    request: Request,
    body: bytes,
) -> Document:
    """Run a handler with its own connection, because each request runs in some thread.

    A large body takes a while to parse, so that also happens in the thread.
    """
    members = _parse_body(body)
    if request.method == "POST":
        # Without this, a revert with `?post_url=...` would undo the whole job.
        _check_names(request.query_params, set())
    else:
        _check_names(members, set())
    with _open_ledger(settings, clock) as connection:
        call = _Call(
            connection=connection,
            settings=settings,
            web_settings=web_settings,
            clock=clock,
            path=request.path_params,
            query=request.query_params,
            body=members,
        )
        try:
            return handle(call)
        except OverflowError as error:
            # SQLite has no numbers above 64 bits.
            raise CandidatesError("a number is too large") from error


async def _read_body(request: Request) -> bytes:
    body = bytearray()
    async for part in request.stream():
        body += part
        if len(body) > MAXIMUM_BODY_SIZE:
            raise HTTPException(413, f"the body has more than {MAXIMUM_BODY_SIZE:,} bytes")
    return bytes(body)


def _parse_body(body: bytes) -> Document:
    """Read a JSON object. An empty body stands for an empty object."""
    try:
        document = json.loads(body) if body else {}
    except (ValueError, RecursionError) as error:
        raise CandidatesError("the body is not valid JSON") from error
    if not isinstance(document, dict):
        raise CandidatesError("the body must be a JSON object")
    return document


def _make_request(request_type: type[_T], body: Document, **path: Any) -> _T:
    """Make an operation's request from the members of a body and the numbers in the address.

    An unknown member is refused, because it can be a misspelled one that protects an account.

    Raises CandidatesError.
    """
    members = {field.name: field for field in fields(request_type) if field.name not in path}  # type: ignore[arg-type]
    types = get_type_hints(request_type)
    _check_names(body, members.keys())
    for name, member in members.items():
        if name not in body:
            if member.default is MISSING:
                raise CandidatesError(f"{name} is missing")
            continue
        value = body[name]
        # In Python, true and false are numbers too.
        is_misplaced_boolean = isinstance(value, bool) and types[name] is not bool
        if is_misplaced_boolean or not isinstance(value, types[name]):
            raise CandidatesError(f"{name} has the wrong type")
    return request_type(**body, **path)


def _check_names(given: Mapping[str, object], allowed: AbstractSet[str]) -> None:
    unknown_names = sorted(name for name in given if name not in allowed)
    if unknown_names:
        name = unknown_names[0]
        raise CandidatesError(f"{name if is_storable(name) else 'a member'} is not known here")


def _read_number(
    query: Mapping[str, str], name: str, default: int, minimum: int, maximum: int | None
) -> int:
    text = query.get(name)
    if text is None:
        return default
    # Without this, int() also takes spaces, signs, and underscores.
    number = int(text) if text.isascii() and text.isdigit() and len(text) < 20 else -1
    if number < minimum or (maximum is not None and number > maximum):
        limit = "" if maximum is None else f" to {maximum:,}"
        raise CandidatesError(f"{name} must be a number from {minimum}{limit}")
    return number


def _read_choice(query: Mapping[str, str], name: str, values: Mapping[str, _T]) -> _T | None:
    text = query.get(name)
    if text is None:
        return None
    if text not in values:
        raise CandidatesError(f"{name} must be one of {', '.join(values)}")
    return values[text]


# Answers


async def _answer_health(_: Request) -> Response:
    return _make_response({"status": "ok"}, HTTPStatus.OK)


def _answer_user_error(_: Request, error: Exception) -> Response:
    document = make_error_document(error)
    status = _STATUS_BY_ERROR.get(str(document["name"]), HTTPStatus.INTERNAL_SERVER_ERROR)
    return _make_response({"error": document}, status)


def _answer_http_error(_: Request, error: Exception) -> Response:
    assert isinstance(error, HTTPException)
    response = _make_http_error(error.status_code, error.detail)
    response.headers.update(error.headers or {})
    return response


def _answer_unexpected_error(_: Request, __: Exception) -> Response:
    # Starlette raises the error again after this answer, so that its traceback is in the log.
    return _make_http_error(HTTPStatus.INTERNAL_SERVER_ERROR, "the service has a fault")


def _make_unauthorized_answer() -> Response:
    answer = _make_http_error(HTTPStatus.UNAUTHORIZED, "a valid token is necessary")
    answer.headers["WWW-Authenticate"] = "Bearer"
    return answer


def _make_http_error(status: int, message: str) -> Response:
    return _make_response(
        {"error": {"name": _NAME_BY_STATUS.get(status, "http_error"), "message": message}}, status
    )


def _make_response(document: Document, status: int) -> Response:
    # In ASCII, because a message can repeat text that is not valid Unicode.
    return Response(
        json.dumps(document),
        status,
        headers={"Cache-Control": "no-store"},
        media_type="application/json",
    )
