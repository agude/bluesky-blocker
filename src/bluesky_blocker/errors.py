"""The errors that a caller can fix, each with a name that never changes.

A program decides by the name. The message is for people, and its wording can change.
"""

import sqlite3

from bluesky_blocker.api_tokens import TokenNameError, UnknownTokenError
from bluesky_blocker.candidates import CandidatesError
from bluesky_blocker.collection import NoAccountsError, PageNotFoundError, TooManyAccountsError
from bluesky_blocker.config import SettingsError
from bluesky_blocker.identity import IdentityError
from bluesky_blocker.jobs import (
    JobError,
    JobStateError,
    JobTooLargeError,
    UnexpectedCountError,
    UnknownAccountError,
    UnknownJobError,
)
from bluesky_blocker.ledger import LedgerError, UnknownTaskError
from bluesky_blocker.oauth import NotSignedInError, SignInError
from bluesky_blocker.rebuild import RebuildError
from bluesky_blocker.reverts import UnknownPostError
from bluesky_blocker.session_file import SessionFileError
from bluesky_blocker.xrpc import RateLimitedError, XrpcError


class NoTerminalError(Exception):
    """A command that needs a person was run without a terminal."""


class UnknownConnectionError(Exception):
    """The ledger has no connection with this ID."""


class ConnectUnavailableError(Exception):
    """The website has no client that could ask for the right to block."""


class WebNotInstalledError(Exception):
    """The package was installed without the parts that only the website needs."""


# A subclass comes before its base class, because the first match gives the name.
_NAMES: tuple[tuple[type[Exception], str], ...] = (
    (UnknownTaskError, "unknown_task"),
    (UnknownJobError, "unknown_job"),
    (UnknownAccountError, "unknown_account"),
    (UnknownTokenError, "unknown_token"),
    (UnknownConnectionError, "unknown_connection"),
    (UnknownPostError, "unknown_post"),
    (JobStateError, "wrong_job_state"),
    (UnexpectedCountError, "unexpected_count"),
    (JobTooLargeError, "job_too_large"),
    (RebuildError, "rebuild_refused"),
    (JobError, "job_refused"),
    (CandidatesError, "invalid_input"),
    (UnicodeDecodeError, "invalid_input"),
    (TokenNameError, "invalid_input"),
    (WebNotInstalledError, "web_not_installed"),
    (ConnectUnavailableError, "connect_unavailable"),
    (PageNotFoundError, "page_not_found"),
    (NoAccountsError, "no_accounts"),
    (TooManyAccountsError, "too_many_accounts"),
    (SettingsError, "invalid_settings"),
    (LedgerError, "wrong_ledger"),
    (sqlite3.OperationalError, "ledger_unavailable"),
    (IdentityError, "unknown_handle"),
    (NotSignedInError, "not_signed_in"),
    (SignInError, "sign_in_failed"),
    (SessionFileError, "sign_in_unreadable"),
    (NoTerminalError, "terminal_required"),
    (RateLimitedError, "rate_limited"),
    (XrpcError, "bluesky_unavailable"),
    (OSError, "file_unavailable"),
)

# Any other exception is a mistake in the program, and its traceback must show.
USER_ERRORS = tuple(error_type for error_type, _ in _NAMES)


def make_error_document(error: Exception) -> dict[str, object]:
    """Return the name and the message of one of the USER_ERRORS, and the numbers in it."""
    document: dict[str, object] = {"name": _find_name(error), "message": str(error)}
    match error:
        case UnexpectedCountError():
            document["expected_count"] = error.expected_count
            document["actual_count"] = error.actual_count
        case JobTooLargeError():
            document["actual_count"] = error.actual_count
            document["maximum_count"] = error.maximum_count
        case TooManyAccountsError():
            document["maximum_count"] = error.maximum_count
        case RateLimitedError(limit=limit) if limit is not None:
            document["retry_at"] = limit.reset_at.isoformat()
    return document


def _find_name(error: Exception) -> str:
    return next(name for error_type, name in _NAMES if isinstance(error, error_type))
