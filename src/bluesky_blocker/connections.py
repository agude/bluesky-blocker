"""Connect the ledger's account from a browser, without giving the website any right to it.

The website and the worker talk through the ledger. The website asks for a connection. The worker
answers with a link to Bluesky's page, and the browser goes there and comes back with a code. The
website passes on the end of that address, and the worker exchanges the code for a session.

The code in the ledger is of no use to anybody else. It works once and for minutes, and only with
the keys and the verifier, which never leave the worker.
"""

import json
import logging
import sqlite3
import traceback
from collections.abc import Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import StrEnum
from pathlib import Path
from threading import Event, Thread

from bluesky_blocker.account_connection import find_owner, save_session
from bluesky_blocker.clock import Clock, to_microseconds
from bluesky_blocker.config import CONNECT_CLIENT_ID_VARIABLE, WebSettings
from bluesky_blocker.errors import USER_ERRORS, UnknownConnectionError, make_error_document
from bluesky_blocker.identity import find_pds
from bluesky_blocker.ledger import open_ledger, transaction
from bluesky_blocker.oauth import (
    WRITING_SCOPE,
    OAuthClient,
    PendingSignIn,
    SignInError,
    finish_sign_in,
    make_local_client,
    read_code,
    start_sign_in,
)
from bluesky_blocker.session_file import SessionFile
from bluesky_blocker.xrpc import XrpcClient

_LOGGER = logging.getLogger(__name__)

CALLBACK_PATH = "/connect/callback"
# The time that the user has on Bluesky's pages.
CONNECTION_LIFETIME = timedelta(minutes=10)
# A person waits for the link, so the worker looks often.
_SECONDS_BETWEEN_LOOKS = 0.5
# Long enough for a request to end. After that, the process ends without the thread.
_SECONDS_TO_STOP = 5.0


class ConnectionStatus(StrEnum):
    """How far a connection is. The values are stored in the ledger.

    The worker acts on a connection that is requested or answered. A ready one waits for the user.
    """

    REQUESTED = "requested"
    READY = "ready"
    ANSWERED = "answered"
    DONE = "done"
    FAILED = "failed"


@dataclass(frozen=True, kw_only=True)
class Connection:
    """A connection as the website sees it. Only a ready one has a link."""

    connection_id: int
    status: ConnectionStatus
    link: str | None
    error: dict[str, object] | None


def make_connect_client(settings: WebSettings, session_file: SessionFile) -> OAuthClient:
    """Return the client that asks for the right to block. A public one gets its key.

    Raises SignInError if the settings name no public file for it.
    """
    redirect_uri = f"{settings.origin}{CALLBACK_PATH}"
    if settings.is_local:
        return make_local_client(redirect_uri, WRITING_SCOPE)
    if settings.connect_client_id is None:
        raise SignInError(f"{CONNECT_CLIENT_ID_VARIABLE} is not set, so use the command `sign-in`")
    return OAuthClient(
        client_id=settings.connect_client_id,
        redirect_uri=redirect_uri,
        scope=WRITING_SCOPE,
        key=session_file.get_client_key(),
    )


def describe_connect_client(client: OAuthClient) -> dict[str, object]:
    """Return the contents of the public file of a client with a key."""
    assert client.key is not None
    public_key = {
        **client.key.describe_public_part(),
        "kid": client.key.name,
        "alg": "ES256",
        "use": "sig",
    }
    return {
        "client_id": client.client_id,
        "client_name": "bluesky-blocker",
        "application_type": "web",
        "redirect_uris": [client.redirect_uri],
        "scope": client.scope,
        "response_types": ["code"],
        "grant_types": ["authorization_code", "refresh_token"],
        "token_endpoint_auth_method": "private_key_jwt",
        "token_endpoint_auth_signing_alg": "ES256",
        "dpop_bound_access_tokens": True,
        "jwks": {"keys": [public_key]},
    }


# The website's side


def request_connection(connection: sqlite3.Connection, now: datetime) -> int:
    """Ask the worker for a link, and return the ID of the connection.

    It replaces a connection that is not finished, because the user has started again.
    """
    with transaction(connection):
        _fail_unfinished(connection, "a newer connection has replaced this one")
        cursor = connection.execute(
            "INSERT INTO connections (status, created_at) VALUES ('requested', ?)",
            (to_microseconds(now),),
        )
    assert cursor.lastrowid is not None
    return cursor.lastrowid


def read_connection(connection: sqlite3.Connection, connection_id: int) -> Connection:
    """Return a connection. Raises UnknownConnectionError if there is no such connection."""
    row = connection.execute(
        "SELECT status, link, error FROM connections WHERE id = ?", (connection_id,)
    ).fetchone()
    if row is None:
        raise UnknownConnectionError(f"there is no connection {connection_id}")
    status, link, error = row
    return Connection(
        connection_id=connection_id,
        status=ConnectionStatus(status),
        link=link,
        error=None if error is None else json.loads(error),
    )


def answer_connection(connection: sqlite3.Connection, state: str, query: str) -> int | None:
    """Pass on the end of the address with which the browser came back.

    `state` is that in the address. Return the ID of the connection that it belongs to, or None if
    none waits for it. Each connection takes one answer.
    """
    with transaction(connection):
        row = connection.execute(
            "SELECT id FROM connections WHERE state = ? AND status = 'ready'", (state,)
        ).fetchone()
        if row is None:
            return None
        connection_id: int = row[0]
        connection.execute(
            "UPDATE connections SET status = 'answered', link = NULL, answer = ? WHERE id = ?",
            (query, connection_id),
        )
    return connection_id


def _fail_unfinished(connection: sqlite3.Connection, problem: str) -> None:
    connection.execute(
        """
        UPDATE connections SET status = 'failed', link = NULL, state = NULL, answer = NULL,
            error = ?
        WHERE status NOT IN ('done', 'failed')
        """,
        (json.dumps(make_error_document(SignInError(problem))),),
    )


# The worker's side


class ConnectionService:
    """Does the worker's part, in a thread of its own.

    The worker itself can be busy with a listing or wait hours for a rate limit, but a code is only
    good for minutes.
    """

    def __init__(
        self,
        ledger_path: Path,
        session_file: SessionFile,
        settings: WebSettings,
        client: XrpcClient,
        clock: Clock,
    ) -> None:
        self._ledger_path = ledger_path
        self._session_file = session_file
        self._settings = settings
        # Not the worker's, because a client is not made for several threads.
        self._client = client
        self._clock = clock
        self._must_stop = Event()
        self._pending: dict[int, PendingSignIn] = {}

    @contextmanager
    def running(self) -> Iterator[None]:
        """Run the thread during the block. The caller must have the worker's lock."""
        # Here and not in the thread, so that a failure ends the worker instead of only the thread.
        with closing(open_ledger(self._ledger_path, self._clock.now())) as connection:
            _fail_unfinished(connection, "the worker was started again. Start again too")
        thread = Thread(target=self._run, name="connections", daemon=True)
        thread.start()
        try:
            yield
        finally:
            self._must_stop.set()
            thread.join(_SECONDS_TO_STOP)

    def _run(self) -> None:
        with closing(open_ledger(self._ledger_path, self._clock.now())) as connection:
            while not self._must_stop.wait(_SECONDS_BETWEEN_LOOKS):
                try:
                    self.act(connection)
                except Exception as error:
                    # The jobs must go on, and the next connection can work. The message of an
                    # error can name the account, so the log has only its place.
                    place = "".join(traceback.format_tb(error.__traceback__))
                    _LOGGER.error("A connection met a %s:\n%s", type(error).__name__, place)

    def act(self, connection: sqlite3.Connection) -> None:
        """Do what the newest connection waits for, if anything."""
        row = connection.execute(
            """
            SELECT id, status, answer, created_at FROM connections
            WHERE status NOT IN ('done', 'failed')
            """
        ).fetchone()
        if row is None:
            self._pending.clear()
            return
        connection_id, status, answer, created_at = row
        try:
            if status == ConnectionStatus.REQUESTED:
                self._start(connection, connection_id)
            elif status == ConnectionStatus.ANSWERED:
                self._finish(connection, connection_id, answer)
            elif created_at <= to_microseconds(self._clock.now() - CONNECTION_LIFETIME):
                raise SignInError("nobody finished the sign-in in time")
        except USER_ERRORS as error:
            self._end(connection, connection_id, error)
            _LOGGER.info("The account was not connected")
        except Exception:
            self._end(connection, connection_id, SignInError("the worker has a fault"))
            raise

    def _start(self, connection: sqlite3.Connection, connection_id: int) -> None:
        oauth_client = make_connect_client(self._settings, self._session_file)
        account = find_owner(connection, self._client)
        pds = find_pds(self._client, account.did)
        pending = start_sign_in(self._client, self._clock, account, pds, oauth_client)
        self._pending = {connection_id: pending}
        # If the user has started again during the requests, this changes nothing.
        connection.execute(
            """
            UPDATE connections SET status = 'ready', link = ?, state = ?
            WHERE id = ? AND status = 'requested'
            """,
            (pending.link, pending.state, connection_id),
        )

    def _finish(self, connection: sqlite3.Connection, connection_id: int, answer: str) -> None:
        pending = self._pending.pop(connection_id, None)
        if pending is None:
            raise SignInError("the worker does not know this connection any more")
        code = read_code(pending, f"{pending.client.redirect_uri}?{answer}")
        session = finish_sign_in(self._client, self._clock, pending, code)
        save_session(connection, self._session_file, self._client, self._clock, session)
        self._end(connection, connection_id, None)
        _LOGGER.info("The account was connected from the website")

    def _end(
        self, connection: sqlite3.Connection, connection_id: int, error: Exception | None
    ) -> None:
        connection.execute(
            """
            UPDATE connections SET status = ?, link = NULL, state = NULL, answer = NULL, error = ?
            WHERE id = ? AND status NOT IN ('done', 'failed')
            """,
            (
                ConnectionStatus.DONE if error is None else ConnectionStatus.FAILED,
                None if error is None else json.dumps(make_error_document(error)),
                connection_id,
            ),
        )
