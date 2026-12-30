"""Keep the OAuth session on disk, where the worker and the commands share it.

The file is not part of the ledger, because the ledger is copied to other computers. A refresh
token works once, and Bluesky ends the session if it sees one again. Whoever uses or replaces
the session must therefore hold the lock, and read the file after getting it.
"""

import fcntl
import json
import os
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from bluesky_blocker.clock import from_microseconds, to_microseconds
from bluesky_blocker.dpop import SessionKey
from bluesky_blocker.oauth import COMMAND_LINE_CLIENT, Account, OAuthClient, OAuthSession
from bluesky_blocker.xrpc import is_https_origin, is_token

SESSION_DIRECTORY = "oauth"
SESSION_FILE = "session.json"
CLIENT_KEY_FILE = "client-key.pem"
_LOCK_FILE = "session.lock"
_TEMPORARY_FILE = "session.tmp"
_FORMAT_VERSION = 2


class SessionFileError(Exception):
    """The saved sign-in cannot be read. A new sign-in replaces it."""


class SessionFile:
    """The saved session of a data directory. Only the user of this process can read it."""

    def __init__(self, data_directory: Path) -> None:
        self._directory = data_directory / SESSION_DIRECTORY

    @contextmanager
    def lock(self) -> Iterator[None]:
        """Wait until no other process uses the session, and keep them out."""
        self._directory.mkdir(mode=0o700, exist_ok=True)
        with (self._directory / _LOCK_FILE).open("a") as lock_file:
            fcntl.flock(lock_file, fcntl.LOCK_EX)
            yield

    def read(self) -> OAuthSession | None:
        """Return the session, or None if there is none.

        Reading alone needs no lock, because `write` replaces the file in one step.

        Raises SessionFileError, without the contents, if the file is damaged.
        """
        try:
            text = (self._directory / SESSION_FILE).read_text(encoding="ascii")
        except FileNotFoundError:
            return None
        except UnicodeDecodeError:
            text = ""
        session = _parse_session(text, self.read_client_key)
        if session is None:
            raise SessionFileError(f"{self._directory / SESSION_FILE} is damaged. Sign in again")
        return session

    def read_version(self) -> tuple[int, int] | None:
        """Return a value that changes when the file is replaced, or None if there is no file."""
        try:
            status = (self._directory / SESSION_FILE).stat()
        except FileNotFoundError:
            return None
        return status.st_ino, status.st_mtime_ns

    def write(self, session: OAuthSession) -> None:
        """Save the session, and return only when a power failure cannot lose it."""
        self._write_text(SESSION_FILE, json.dumps(_describe_session(session)))

    def read_client_key(self) -> SessionKey | None:
        """Return the key of the client with which the website connects the account, or None.

        Raises SessionFileError, without the contents, if the file is damaged.
        """
        path = self._directory / CLIENT_KEY_FILE
        try:
            return SessionKey.from_pem(path.read_text(encoding="ascii"))
        except FileNotFoundError:
            return None
        except ValueError:
            pass
        raise SessionFileError(f"{path} is damaged")

    def get_client_key(self) -> SessionKey:
        """Return the key of the client, and make it first if there is none.

        Every session of the client needs the same key, so nothing ever replaces it.
        """
        with self.lock():
            key = self.read_client_key()
            if key is None:
                key = SessionKey.generate()
                self._write_text(CLIENT_KEY_FILE, key.to_pem())
        return key

    def _write_text(self, name: str, text: str) -> None:
        """Replace a file in one step. The caller holds the lock."""
        temporary_path = self._directory / _TEMPORARY_FILE
        # An interrupted write can leave this file.
        temporary_path.unlink(missing_ok=True)
        descriptor = os.open(temporary_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(descriptor, "w", encoding="ascii") as file:
            file.write(text)
            file.flush()
            os.fsync(file.fileno())
        temporary_path.replace(self._directory / name)
        self._sync_directory()

    def delete(self) -> None:
        """Forget the session, if there is one."""
        (self._directory / SESSION_FILE).unlink(missing_ok=True)
        self._sync_directory()

    def _sync_directory(self) -> None:
        descriptor = os.open(self._directory, os.O_RDONLY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)


def _describe_session(session: OAuthSession) -> dict[str, object]:
    return {
        "version": _FORMAT_VERSION,
        "did": session.account.did,
        "handle": session.account.handle,
        "issuer": session.issuer,
        "key": session.key.to_pem(),
        "access_token": session.access_token,
        "refresh_token": session.refresh_token,
        "access_expires_at": to_microseconds(session.access_expires_at),
        "started_at": to_microseconds(session.started_at),
        "ended_at": None if session.ended_at is None else to_microseconds(session.ended_at),
        "client_id": session.client.client_id,
        "redirect_uri": session.client.redirect_uri,
        "scope": session.client.scope,
        "has_client_key": session.client.key is not None,
    }


def _parse_session(
    text: str, read_client_key: Callable[[], SessionKey | None]
) -> OAuthSession | None:
    # The caller raises after this returns, because the errors here can hold the text.
    try:
        values = json.loads(text)
        # Before version 2, only the command line could sign in.
        if values["version"] not in (1, _FORMAT_VERSION):
            return None
        client = COMMAND_LINE_CLIENT
        if values["version"] == _FORMAT_VERSION:
            client = _parse_client(values, read_client_key)
        ended_at = values["ended_at"]
        if not (
            isinstance(values["did"], str)
            and isinstance(values["handle"], str)
            and is_https_origin(values["issuer"])
            and is_token(values["access_token"])
            and is_token(values["refresh_token"])
        ):
            return None
        return OAuthSession(
            account=Account(did=values["did"], handle=values["handle"]),
            issuer=values["issuer"],
            key=SessionKey.from_pem(values["key"]),
            access_token=values["access_token"],
            refresh_token=values["refresh_token"],
            access_expires_at=from_microseconds(values["access_expires_at"]),
            started_at=from_microseconds(values["started_at"]),
            client=client,
            ended_at=None if ended_at is None else from_microseconds(ended_at),
        )
    except (ValueError, LookupError, TypeError, AttributeError, OverflowError):
        return None


def _parse_client(
    values: dict[str, Any], read_client_key: Callable[[], SessionKey | None]
) -> OAuthClient:
    """Raises ValueError if a part is missing. Without its key, a session is of no use."""
    texts = [values["client_id"], values["redirect_uri"], values["scope"]]
    if not all(isinstance(text, str) for text in texts):
        raise ValueError("a client has another type")
    key = None
    if values["has_client_key"]:
        key = read_client_key()
        if key is None:
            raise ValueError("the key of the client is gone")
    client_id, redirect_uri, scope = texts
    return OAuthClient(client_id=client_id, redirect_uri=redirect_uri, scope=scope, key=key)
