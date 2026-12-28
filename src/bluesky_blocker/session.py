"""Sign in to the ledger's account, and keep the session alive.

Only the worker uses this module, because Bluesky allows few sign-ins per day. Commands read
without signing in.

A session has two tokens. The access token goes with each write and lasts about two hours.
The refresh token gets the next pair of tokens without another sign-in.
"""

import json
import logging
from base64 import urlsafe_b64decode
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

from bluesky_blocker.clock import Clock
from bluesky_blocker.xrpc import UncertainError, XrpcClient, XrpcError

_LOGGER = logging.getLogger(__name__)

# Long enough to finish a write that starts just before.
_EXPIRY_MARGIN = timedelta(minutes=5)


class WrongAccountError(Exception):
    """The server signed in to another account than the ledger's."""


@dataclass(frozen=True, kw_only=True)
class _Tokens:
    """The tokens of a session. `expires_at` is None if the access token does not show it."""

    access: str = field(repr=False)
    refresh: str = field(repr=False)
    expires_at: datetime | None


class Session:
    """The session of one account. The tokens exist only in memory.

    It never waits. After a failure, the caller must wait before it asks for a token again,
    because each attempt can use a sign-in.
    """

    def __init__(
        self, client: XrpcClient, clock: Clock, *, pds: str, did: str, app_password: str
    ) -> None:
        self._client = client
        self._clock = clock
        self._pds = pds
        self._did = did
        self._app_password = app_password
        self._tokens: _Tokens | None = None
        self._is_access_token_refused = False

    def get_access_token(self) -> str:
        """Return a token for writes, and renew the session first if necessary.

        A new token is returned even if it seems to have expired, because the local clock can
        be wrong. If the server refuses the token, call `discard_access_token`.

        Each call signs in at most once. Raises XrpcError if the session cannot be renewed now.
        The limit in that error is for sign-ins, not for writes. Raises WrongAccountError if
        the session belongs to another account.
        """
        if self._tokens is None or self._is_access_token_refused or self._is_expiring(self._tokens):
            self._tokens = self._renew()
            self._is_access_token_refused = False
        return self._tokens.access

    def discard_access_token(self) -> None:
        """Renew the session at the next call, because the server refused the token."""
        self._is_access_token_refused = True

    def _is_expiring(self, tokens: _Tokens) -> bool:
        if tokens.expires_at is None:
            return False
        return self._clock.now() + _EXPIRY_MARGIN >= tokens.expires_at

    def _renew(self) -> _Tokens:
        if self._tokens is not None:
            try:
                return self._request_tokens(
                    "com.atproto.server.refreshSession", token=self._tokens.refresh
                )
            except XrpcError as error:
                _LOGGER.warning("Signing in again, because the refresh failed: %s", error)
        # The DID is a valid identifier, and unlike a handle it cannot move to another account.
        return self._request_tokens(
            "com.atproto.server.createSession",
            body={"identifier": self._did, "password": self._app_password},
        )

    def _request_tokens(
        self, method: str, *, body: Mapping[str, object] | None = None, token: str | None = None
    ) -> _Tokens:
        result = self._client.call_procedure(self._pds, method, body=body, token=token)
        access, refresh = result.body.get("accessJwt"), result.body.get("refreshJwt")
        if not isinstance(access, str) or not isinstance(refresh, str):
            raise UncertainError(f"{method}: the response has no tokens", result.limit)
        if result.body.get("did") != self._did:
            raise WrongAccountError(f"{method}: the session is not for {self._did}")
        return _Tokens(access=access, refresh=refresh, expires_at=_read_expiry(access))


def _read_expiry(token: str) -> datetime | None:
    """Read when a JSON Web Token expires, or return None if it does not say so.

    The signature is not checked. The time only decides when to renew the session.
    """
    try:
        _, payload, _ = token.split(".")
        # Tokens leave out the padding that the decoder needs.
        claims = json.loads(urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
        return datetime.fromtimestamp(claims["exp"], UTC)
    except (LookupError, TypeError, ValueError, OverflowError, OSError, RecursionError):
        return None
