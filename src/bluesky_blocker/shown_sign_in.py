"""Show in the ledger who is signed in, for a website that must never see the tokens.

The session file decides what the worker may do. This is only a copy for people to read.
"""

import sqlite3

from bluesky_blocker.clock import from_microseconds, to_microseconds
from bluesky_blocker.ledger import read_owner
from bluesky_blocker.oauth import Account, SignIn
from bluesky_blocker.session_file import SessionFile, SessionFileError


def show_sign_in(connection: sqlite3.Connection, session_file: SessionFile) -> None:
    """Copy the sign-in of the session file to the ledger. A damaged file counts as no sign-in."""
    try:
        session = session_file.read()
    except SessionFileError:
        session = None
    values = (
        (None, None)
        if session is None
        else (session.account.handle, to_microseconds(session.ends_at))
    )
    # A change of the ledger wakes the worker, so write only what is new.
    connection.execute(
        """
        UPDATE ledger_meta SET sign_in_handle = ?1, sign_in_ends_at = ?2
        WHERE sign_in_handle IS NOT ?1 OR sign_in_ends_at IS NOT ?2
        """,
        values,
    )


def read_shown_sign_in(connection: sqlite3.Connection) -> SignIn | None:
    """Return the sign-in that the ledger shows, or None if nobody is signed in."""
    handle, ends_at = connection.execute(
        "SELECT sign_in_handle, sign_in_ends_at FROM ledger_meta"
    ).fetchone()
    did = read_owner(connection)
    if handle is None or did is None:
        return None
    return SignIn(account=Account(did=did, handle=handle), ends_at=from_microseconds(ends_at))
