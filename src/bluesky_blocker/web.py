"""The HTTP API of the website, which bots use too.

It answers with the documents and the error names of the command line. It reads and writes only
the ledger, and never sends a request to Bluesky. Work that needs the account becomes a task for
the worker, and the answer is that task.

Only this module needs the `web` extra.
"""

import json
import sqlite3
from collections.abc import Callable, Mapping
from collections.abc import Set as AbstractSet
from contextlib import closing
from dataclasses import MISSING, dataclass, fields
from http import HTTPStatus
from typing import Any, TypeVar, get_type_hints

import uvicorn
from starlette.applications import Starlette
from starlette.concurrency import run_in_threadpool
from starlette.exceptions import HTTPException
from starlette.middleware import Middleware
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route
from starlette.types import ASGIApp, Receive, Scope, Send

from bluesky_blocker import operations
from bluesky_blocker.api_tokens import is_valid_token
from bluesky_blocker.candidates import CandidatesError, is_storable
from bluesky_blocker.clock import Clock, SystemClock
from bluesky_blocker.config import Settings
from bluesky_blocker.documents import (
    Document,
    make_count_document,
    make_items_document,
    make_job_status_document,
    make_status_document,
)
from bluesky_blocker.errors import USER_ERRORS, make_error_document
from bluesky_blocker.exclusions import Choice, Exclusion
from bluesky_blocker.jobs import ItemFilter, cancel_job, read_item_page, set_choices
from bluesky_blocker.ledger import ItemStatus, open_ledger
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

# This path says only that the service answers, for the check of a container.
HEALTH_PATH = "/health"

# A candidates file with 10,000 accounts has a few megabytes.
MAXIMUM_BODY_SIZE = 20_000_000
_DEFAULT_PAGE_SIZE = 100
_MAXIMUM_PAGE_SIZE = 1_000
_DEFAULT_TASK_COUNT = 20

_STATUS_BY_ERROR = {
    "unknown_task": HTTPStatus.NOT_FOUND,
    "unknown_job": HTTPStatus.NOT_FOUND,
    "unknown_account": HTTPStatus.NOT_FOUND,
    "wrong_job_state": HTTPStatus.CONFLICT,
    "job_refused": HTTPStatus.CONFLICT,
    "invalid_input": HTTPStatus.BAD_REQUEST,
    "ledger_unavailable": HTTPStatus.SERVICE_UNAVAILABLE,
}
# The errors that only HTTP has. A program can rely on these names, like those in `errors.py`.
_NAME_BY_STATUS = {
    401: "unauthorized",
    404: "unknown_address",
    405: "wrong_method",
    413: "body_too_large",
    500: "internal_error",
}

_T = TypeVar("_T")


@dataclass(frozen=True, kw_only=True)
class _Call:
    """One request, with what its handler needs."""

    connection: sqlite3.Connection
    settings: Settings
    clock: Clock
    path: Mapping[str, Any]
    query: Mapping[str, str]
    body: Document


_Handler = Callable[[_Call], Document]


def run_web(settings: Settings, host: str, port: int) -> None:
    """Answer requests until the process is stopped.

    Raises LedgerError or sqlite3.OperationalError at once if the ledger cannot be used.
    """
    clock = SystemClock()
    open_ledger(settings.data_directory / LEDGER_FILE, clock.now()).close()
    uvicorn.run(
        make_app(settings, clock),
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


def make_app(settings: Settings, clock: Clock) -> Starlette:
    """Return the service as an ASGI application."""

    def add_route(method: str, path: str, handle: _Handler, status: int = HTTPStatus.OK) -> Route:
        async def answer(request: Request) -> Response:
            body = _parse_body(await _read_body(request)) if method == "POST" else {}
            document = await run_in_threadpool(_carry_out, settings, clock, handle, request, body)
            return _make_response(document, status)

        return Route(path, answer, methods=[method])

    task = HTTPStatus.ACCEPTED
    return Starlette(
        routes=[
            Route(HEALTH_PATH, _answer_health, methods=["GET"]),
            add_route("GET", "/api/status", _read_status),
            add_route("GET", "/api/tasks", _read_tasks),
            add_route("GET", "/api/tasks/{task_id:int}", _read_task),
            add_route("GET", "/api/jobs/{job_id:int}", _read_job),
            add_route("GET", "/api/jobs/{job_id:int}/items", _read_items),
            add_route("POST", "/api/previews", _preview, task),
            add_route("POST", "/api/collections", _collect, task),
            add_route("POST", "/api/jobs/{job_id:int}/choices", _choose),
            add_route("POST", "/api/jobs/{job_id:int}/start", _start, task),
            add_route("POST", "/api/jobs/{job_id:int}/cancel", _cancel),
            add_route("POST", "/api/jobs/{job_id:int}/resume", _resume, task),
            add_route("POST", "/api/jobs/{job_id:int}/revert", _revert, task),
        ],
        # Outside the routes, so that a new route cannot forget it.
        middleware=[Middleware(_TokenGuard, settings=settings, clock=clock)],
        exception_handlers={
            HTTPException: _answer_http_error,
            Exception: _answer_unexpected_error,
            **dict.fromkeys(USER_ERRORS, _answer_user_error),
        },
    )


class _TokenGuard:
    """Refuses every request without a valid token, except the one for the health."""

    def __init__(self, app: ASGIApp, settings: Settings, clock: Clock) -> None:
        self._app = app
        self._settings = settings
        self._clock = clock

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        assert scope["type"] == "http"
        request = Request(scope)
        if scope["path"] != HEALTH_PATH:
            scheme, _, token = request.headers.get("Authorization", "").partition(" ")
            try:
                is_allowed = scheme.lower() == "bearer" and await run_in_threadpool(
                    self._is_valid, token.strip()
                )
            except USER_ERRORS as error:
                await _answer_user_error(request, error)(scope, receive, send)
                return
            if not is_allowed:
                refusal = _make_http_error(HTTPStatus.UNAUTHORIZED, "a valid token is necessary")
                refusal.headers["WWW-Authenticate"] = "Bearer"
                await refusal(scope, receive, send)
                return
        await self._app(scope, receive, send)

    def _is_valid(self, token: str) -> bool:
        path = self._settings.data_directory / LEDGER_FILE
        with closing(open_ledger(path, self._clock.now())) as connection:
            return is_valid_token(connection, token)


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


def _read_items(call: _Call) -> Document:
    query = call.query
    _check_names(query, {"status", "excluded", "followed", "after", "limit"})
    job_id = call.path["job_id"]
    is_followed = _read_choice(query, "followed", {"true": True, "false": False})
    page = read_item_page(
        call.connection,
        job_id,
        ItemFilter(
            status=_read_choice(query, "status", {value.value: value for value in ItemStatus}),
            exclusion=_read_choice(query, "excluded", {value.value: value for value in Exclusion}),
            is_followed=is_followed,
        ),
        cursor=_read_number(query, "after", 0, 0, None),
        limit=_read_number(query, "limit", _DEFAULT_PAGE_SIZE, 1, _MAXIMUM_PAGE_SIZE),
    )
    return make_items_document(job_id, page)


def _preview(call: _Call) -> Document:
    return _add_task(call, _make_request(operations.PreviewRequest, call.body))


def _collect(call: _Call) -> Document:
    return _add_task(call, _make_request(operations.CollectRequest, call.body))


def _start(call: _Call) -> Document:
    return _add_task(call, _make_request(operations.StartRequest, call.body, **call.path))


def _resume(call: _Call) -> Document:
    return _add_task(call, _make_request(operations.ResumeRequest, call.body, **call.path))


def _revert(call: _Call) -> Document:
    return _add_task(call, _make_request(operations.RevertRequest, call.body, **call.path))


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
    summary = set_choices(call.connection, call.path["job_id"], set(dids), choices[choice])
    return make_count_document(summary)


def _cancel(call: _Call) -> Document:
    _check_names(call.body, set())
    job_id = call.path["job_id"]
    status = cancel_job(call.connection, job_id, call.clock.now())
    return make_job_status_document(job_id, status)


# Requests


def _carry_out(
    settings: Settings, clock: Clock, handle: _Handler, request: Request, body: Document
) -> Document:
    """Run a handler with its own connection, because each request runs in some thread."""
    with closing(open_ledger(settings.data_directory / LEDGER_FILE, clock.now())) as connection:
        call = _Call(
            connection=connection,
            settings=settings,
            clock=clock,
            path=request.path_params,
            query=request.query_params,
            body=body,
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


def _make_http_error(status: int, message: str) -> Response:
    return _make_response(
        {"error": {"name": _NAME_BY_STATUS.get(status, "http_error"), "message": message}}, status
    )


def _make_response(document: Document, status: int) -> Response:
    return JSONResponse(document, status, headers={"Cache-Control": "no-store"})
