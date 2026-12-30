"""The tokens of the programs that use the HTTP API.

A token gives every right that the API has. The ledger stores only its hash, which is enough to
check it. No salt or slow hash is necessary, because a token is random and not a word.
"""

import re
import secrets
import sqlite3
from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256

from bluesky_blocker.clock import from_microseconds, to_microseconds
from bluesky_blocker.ledger import transaction

# So that a person, or a program that looks for leaked secrets, can tell what it is.
_PREFIX = "bbt_"
_NAME_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}")


class TokenNameError(Exception):
    """A new token cannot have this name."""


class UnknownTokenError(Exception):
    """The ledger has no token with this name."""


@dataclass(frozen=True, kw_only=True)
class ApiToken:
    """A token as its owner sees it later. Nothing can show the token itself again."""

    name: str
    created_at: datetime


def create_token(connection: sqlite3.Connection, name: str, now: datetime) -> str:
    """Save a new token under a name, and return it.

    Raises TokenNameError if the name is not valid or is in use.
    """
    if not _NAME_PATTERN.fullmatch(name):
        raise TokenNameError(
            f"{name!r} is not a valid name. Use up to 64 letters, digits, dots, dashes, "
            "and underscores"
        )
    token = _PREFIX + secrets.token_urlsafe(32)
    with transaction(connection):
        if connection.execute("SELECT 1 FROM api_tokens WHERE name = ?", (name,)).fetchone():
            raise TokenNameError(f"there is already a token with the name {name}")
        connection.execute(
            "INSERT INTO api_tokens (name, token_hash, created_at) VALUES (?, ?, ?)",
            (name, _hash(token), to_microseconds(now)),
        )
    return token


def list_tokens(connection: sqlite3.Connection) -> list[ApiToken]:
    """Return every token, the oldest first."""
    rows = connection.execute("SELECT name, created_at FROM api_tokens ORDER BY created_at, name")
    return [ApiToken(name=name, created_at=from_microseconds(time)) for name, time in rows]


def revoke_token(connection: sqlite3.Connection, name: str) -> None:
    """Refuse a token from now on. Raises UnknownTokenError if no token has this name."""
    if connection.execute("DELETE FROM api_tokens WHERE name = ?", (name,)).rowcount == 0:
        raise UnknownTokenError(f"there is no token with the name {name}")


def is_valid_token(connection: sqlite3.Connection, token: str) -> bool:
    """Say whether a text is a token that was not revoked."""
    row = connection.execute(
        "SELECT 1 FROM api_tokens WHERE token_hash = ?", (_hash(token),)
    ).fetchone()
    return row is not None


def _hash(token: str) -> str:
    return sha256(token.encode()).hexdigest()
