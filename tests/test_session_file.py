"""Tests for keeping the OAuth session on disk."""

import json
import multiprocessing
import stat
import traceback
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from bluesky_blocker.dpop import SessionKey
from bluesky_blocker.oauth import COMMAND_LINE_CLIENT, Account, OAuthSession
from bluesky_blocker.session_file import (
    SESSION_DIRECTORY,
    SESSION_FILE,
    SessionFile,
    SessionFileError,
)

NOW = datetime(2026, 1, 2, 3, 4, 5, 678_901, tzinfo=UTC)
SESSION = OAuthSession(
    account=Account(did="did:plc:owner", handle="owner.example"),
    issuer="https://auth.example",
    key=SessionKey.generate(),
    access_token="synthetic-access",
    refresh_token="synthetic-refresh",
    access_expires_at=NOW + timedelta(hours=1),
    started_at=NOW,
)


@pytest.fixture
def path(tmp_path: Path) -> Path:
    return tmp_path / SESSION_DIRECTORY / SESSION_FILE


@pytest.fixture
def session_file(tmp_path: Path) -> SessionFile:
    """Return the file of a directory where nobody has signed in."""
    return SessionFile(tmp_path)


def save(session_file: SessionFile, session: OAuthSession = SESSION) -> None:
    with session_file.lock():
        session_file.write(session)


def test_saved_session_is_read_back(session_file: SessionFile) -> None:
    save(session_file)

    saved = session_file.read()
    assert saved is not None
    assert saved.key.to_pem() == SESSION.key.to_pem()
    assert replace(saved, key=SESSION.key) == SESSION


def test_session_of_an_older_version_belongs_to_the_command_line(
    session_file: SessionFile, path: Path
) -> None:
    """After an upgrade, the user must not have to sign in again."""
    save(session_file)
    values = json.loads(path.read_text())
    for name in ("client_id", "redirect_uri", "scope", "has_client_key"):
        del values[name]
    path.write_text(json.dumps({**values, "version": 1}))

    saved = session_file.read()

    assert saved is not None
    assert saved.client == COMMAND_LINE_CLIENT
    assert saved.refresh_token == SESSION.refresh_token


def test_new_session_replaces_the_old_one(session_file: SessionFile) -> None:
    save(session_file)
    save(session_file, replace(SESSION, refresh_token="synthetic-refresh-2"))

    saved = session_file.read()
    assert saved is not None
    assert saved.refresh_token == "synthetic-refresh-2"


def test_no_session_before_the_first_sign_in(session_file: SessionFile, tmp_path: Path) -> None:
    assert session_file.read() is None
    assert list(tmp_path.iterdir()) == []


def test_deleted_session_is_gone(session_file: SessionFile) -> None:
    save(session_file)

    with session_file.lock():
        session_file.delete()
        session_file.delete()
    assert session_file.read() is None


def test_only_this_user_can_read_the_session(session_file: SessionFile, path: Path) -> None:
    save(session_file)

    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    assert stat.S_IMODE(path.parent.stat().st_mode) == 0o700


def test_interrupted_write_does_not_stop_the_next_one(
    session_file: SessionFile, path: Path
) -> None:
    save(session_file)
    path.with_name("session.tmp").write_text("half a sess", encoding="ascii")

    save(session_file)
    assert session_file.read() is not None


@pytest.mark.parametrize(
    "change",
    [
        lambda text: "",
        lambda text: text[: len(text) // 2],
        lambda text: "[]",
        lambda text: json.dumps({**json.loads(text), "version": 3}),
        lambda text: json.dumps({**json.loads(text), "key": "synthetic-key"}),
        lambda text: json.dumps({**json.loads(text), "started_at": None}),
        lambda text: json.dumps({**json.loads(text), "did": None}),
        lambda text: json.dumps({**json.loads(text), "handle": None}),
        lambda text: json.dumps({**json.loads(text), "issuer": "auth.example"}),
        lambda text: json.dumps({**json.loads(text), "access_token": None}),
        lambda text: json.dumps({**json.loads(text), "refresh_token": "two words"}),
        lambda text: text.replace("owner.example", "öwner.example"),
    ],
)
def test_damaged_session_is_an_error_without_its_contents(
    session_file: SessionFile, path: Path, change: object
) -> None:
    save(session_file)
    assert callable(change)
    path.write_text(change(path.read_text(encoding="ascii")), encoding="utf-8")

    with pytest.raises(SessionFileError, match="Sign in again") as error_info:
        session_file.read()
    report = "".join(traceback.format_exception(error_info.value))
    assert SESSION.refresh_token not in report
    assert "synthetic-key" not in report


def _save_other_session(directory: Path) -> None:
    save(SessionFile(directory), replace(SESSION, refresh_token="from-the-other-process"))


def test_lock_keeps_other_processes_out(session_file: SessionFile, tmp_path: Path) -> None:
    save(session_file)
    process = multiprocessing.get_context("spawn").Process(
        target=_save_other_session, args=(tmp_path,)
    )

    with session_file.lock():
        process.start()
        process.join(timeout=2)
        assert process.is_alive()
        saved = session_file.read()
        assert saved is not None
        assert saved.refresh_token == SESSION.refresh_token

    process.join(timeout=30)
    assert process.exitcode == 0
    saved = session_file.read()
    assert saved is not None
    assert saved.refresh_token == "from-the-other-process"
