"""Let the owner of the ledger use the website in a browser, after a sign-in with Bluesky.

The sign-in only proves who the user is. The website gets no right to read or change the account,
and keeps no token of Bluesky. It gives the browser a secret of its own instead, of which the
ledger stores only a hash.
"""

import secrets
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta
from hashlib import sha256
from threading import Lock

from bluesky_blocker.clock import Clock, to_microseconds
from bluesky_blocker.config import WebSettings
from bluesky_blocker.identity import find_handle, find_pds
from bluesky_blocker.ledger import read_owner, transaction
from bluesky_blocker.oauth import (
    IDENTITY_SCOPE,
    Account,
    NotSignedInError,
    OAuthClient,
    PendingSignIn,
    SignInError,
    WrongAddressError,
    confirm_identity,
    make_local_client,
    read_code,
    start_sign_in,
)
from bluesky_blocker.xrpc import XrpcClient

CALLBACK_PATH = "/sign-in/callback"

# A browser has to sign in again after this time.
SESSION_LIFETIME = timedelta(days=30)
# The time that the user has on Bluesky's pages.
SIGN_IN_LIFETIME = timedelta(minutes=10)
# The time that a user who comes back waits for the sign-in of somebody else.
_LONGEST_WAIT = timedelta(seconds=10)
# Anybody who reaches the website can start a sign-in, so do not keep any number of them.
_MAXIMUM_PENDING_COUNT = 20


class SignInBusyError(SignInError):
    """Another sign-in is under way. The same request can succeed a moment later."""


def make_identity_client(settings: WebSettings) -> OAuthClient:
    """Return the client with which the website asks Bluesky who the user is."""
    redirect_uri = f"{settings.origin}{CALLBACK_PATH}"
    if settings.client_id is None:
        return make_local_client(redirect_uri, IDENTITY_SCOPE)
    return OAuthClient(
        client_id=settings.client_id, redirect_uri=redirect_uri, scope=IDENTITY_SCOPE
    )


def describe_identity_client(settings: WebSettings) -> dict[str, object]:
    """Return the contents of the public file that `client_id` is the address of."""
    client = make_identity_client(settings)
    return {
        "client_id": client.client_id,
        "client_name": "bluesky-blocker",
        "application_type": "web",
        "redirect_uris": [client.redirect_uri],
        "scope": client.scope,
        "response_types": ["code"],
        # Without a refresh token, because the session ends at once.
        "grant_types": ["authorization_code"],
        "token_endpoint_auth_method": "none",
        "dpop_bound_access_tokens": True,
    }


@dataclass(frozen=True, kw_only=True)
class _StartedSignIn:
    pending: PendingSignIn
    ends_at: datetime


class BrowserSignIns:
    """The sign-ins that wait for a user, each tied to one browser by a secret in a cookie.

    They are only in memory. After a restart of the website, the user starts again.
    """

    def __init__(self, settings: WebSettings, client: XrpcClient, clock: Clock) -> None:
        self._oauth_client = make_identity_client(settings)
        self._client = client
        self._clock = clock
        # For `_started`, and never held during a request.
        self._lock = Lock()
        # Held while Bluesky is asked, so one at a time. The client is not made for several threads,
        # and strangers must not use up the threads that the API needs too.
        self._client_lock = Lock()
        self._started: dict[str, _StartedSignIn] = {}

    def start(self, connection: sqlite3.Connection) -> tuple[str, str]:
        """Return a secret for the browser, and the link that it has to open.

        Raises NotSignedInError if the ledger has no account, because then nobody may come in.
        Raises SignInBusyError during the start of another sign-in. Raises SignInError,
        IdentityError, or XrpcError if Bluesky does not accept this one.
        """
        did = read_owner(connection)
        if did is None:
            raise NotSignedInError("the ledger has no account yet")
        with self._use_client(timedelta(0)):
            account = Account(did=did, handle=find_handle(self._client, did))
            pds = find_pds(self._client, did)
            pending = start_sign_in(self._client, self._clock, account, pds, self._oauth_client)
        secret = secrets.token_urlsafe(32)
        now = self._clock.now()
        with self._lock:
            waiting = [item for item in self._started.items() if item[1].ends_at > now]
            # The oldest come first.
            self._started = dict(waiting[-(_MAXIMUM_PENDING_COUNT - 1) :])
            self._started[secret] = _StartedSignIn(pending=pending, ends_at=now + SIGN_IN_LIFETIME)
        return secret, pending.link

    def finish(self, connection: sqlite3.Connection, secret: str, query: str) -> str:
        """Check the answer that came back with the browser, and return the secret of a session.

        `secret` is that of `start`, and `query` is the end of the address. Each sign-in can be
        finished only once.

        Raises SignInError if the answer does not belong to a sign-in of this browser, or if the
        user is not the owner. Raises SignInBusyError if another sign-in takes too long, and the
        browser can then ask again. Raises XrpcError if Bluesky does not confirm the user now.
        """
        with self._lock:
            started = self._started.get(secret)
        if started is None or started.ends_at <= self._clock.now():
            raise WrongAddressError("this browser has no sign-in that waits")
        pending = started.pending
        code = read_code(pending, f"{pending.client.redirect_uri}?{query}")
        with self._use_client(_LONGEST_WAIT):
            with self._lock:
                if self._started.pop(secret, None) is None:
                    raise WrongAddressError("this sign-in was used already")
            confirm_identity(self._client, self._clock, pending, code)
        return _start_session(connection, self._clock.now())

    @contextmanager
    def _use_client(self, longest_wait: timedelta) -> Iterator[None]:
        if not self._client_lock.acquire(timeout=longest_wait.total_seconds()):
            raise SignInBusyError("another sign-in is under way. Try again in a moment")
        try:
            yield
        finally:
            self._client_lock.release()


def is_valid_session(connection: sqlite3.Connection, secret: str, now: datetime) -> bool:
    """Say whether a secret belongs to a browser that is signed in."""
    row = connection.execute(
        "SELECT 1 FROM browser_sessions WHERE secret_hash = ? AND ends_at > ?",
        (_hash(secret), to_microseconds(now)),
    ).fetchone()
    return row is not None


def end_session(connection: sqlite3.Connection, secret: str) -> None:
    """Sign out one browser, if it is signed in."""
    connection.execute("DELETE FROM browser_sessions WHERE secret_hash = ?", (_hash(secret),))


def end_all_sessions(connection: sqlite3.Connection, now: datetime) -> int:
    """Sign out every browser, and return how many were signed in."""
    with transaction(connection):
        _delete_old_sessions(connection, now)
        return connection.execute("DELETE FROM browser_sessions").rowcount


def _start_session(connection: sqlite3.Connection, now: datetime) -> str:
    secret = secrets.token_urlsafe(32)
    with transaction(connection):
        _delete_old_sessions(connection, now)
        connection.execute(
            "INSERT INTO browser_sessions (secret_hash, ends_at) VALUES (?, ?)",
            (_hash(secret), to_microseconds(now + SESSION_LIFETIME)),
        )
    return secret


def _delete_old_sessions(connection: sqlite3.Connection, now: datetime) -> None:
    connection.execute("DELETE FROM browser_sessions WHERE ends_at <= ?", (to_microseconds(now),))


def _hash(secret: str) -> str:
    return sha256(secret.encode()).hexdigest()
