"""Keep the OAuth session on disk, where the worker and the commands share it.

The file is not part of the ledger, because the ledger is copied to other computers. A refresh
token works once, and Bluesky ends the session if it sees one again. Whoever uses or replaces
the session must therefore hold the lock, and read the file after getting it.
"""

import fcntl
import json
import os
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from bluesky_blocker.clock import from_microseconds, to_microseconds
from bluesky_blocker.dpop import SessionKey
from bluesky_blocker.oauth import Account, OAuthSession
from bluesky_blocker.xrpc import is_https_origin, is_token

SESSION_DIRECTORY = "oauth"
SESSION_FILE = "session.json"
_LOCK_FILE = "session.lock"
_TEMPORARY_FILE = "session.tmp"
_FORMAT_VERSION = 1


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
        session = _parse_session(text)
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
        temporary_path = self._directory / _TEMPORARY_FILE
        # An interrupted write can leave this file.
        temporary_path.unlink(missing_ok=True)
        descriptor = os.open(temporary_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(descriptor, "w", encoding="ascii") as file:
            json.dump(_describe_session(session), file)
            file.flush()
            os.fsync(file.fileno())
        temporary_path.replace(self._directory / SESSION_FILE)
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
    }


def _parse_session(text: str) -> OAuthSession | None:
    # The caller raises after this returns, because the errors here can hold the text.
    try:
        values = json.loads(text)
        if values["version"] != _FORMAT_VERSION:
            return None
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
            ended_at=None if ended_at is None else from_microseconds(ended_at),
        )
    except (ValueError, LookupError, TypeError, AttributeError, OverflowError):
        return None
