"""Connect a ledger to its Bluesky account with OAuth, and disconnect it.

Only the text that the user reads and pastes is left to the caller.
"""

import sqlite3
from collections.abc import Callable
from contextlib import suppress

from bluesky_blocker.candidates import CandidatesError, normalize_account
from bluesky_blocker.clock import Clock
from bluesky_blocker.identity import IdentityError, find_handle, find_pds, resolve_handle
from bluesky_blocker.ledger import bind_owner, check_owner, read_owner
from bluesky_blocker.oauth import (
    Account,
    NotSignedInError,
    OAuthSession,
    PendingSignIn,
    SignInError,
    end_session,
    finish_sign_in,
    start_sign_in,
)
from bluesky_blocker.session_file import SessionFile, SessionFileError
from bluesky_blocker.shown_sign_in import show_sign_in
from bluesky_blocker.xrpc import XrpcClient, XrpcError


def connect_account(
    connection: sqlite3.Connection,
    session_file: SessionFile,
    client: XrpcClient,
    clock: Clock,
    name: str | None,
    ask_for_code: Callable[[PendingSignIn], str],
) -> OAuthSession:
    """Sign in, save the session in place of any earlier one, and give the ledger its account.

    `name` is a handle or a DID. It can be None once the ledger has an account.

    Raises LedgerError, before the user has to do anything, if the ledger belongs to another
    account. Raises SignInError, IdentityError, CandidatesError, or XrpcError if the sign-in
    fails, and then keeps the earlier session.
    """
    account = _find_account(connection, client, name)
    pending = start_sign_in(client, clock, account, find_pds(client, account.did))
    session = finish_sign_in(client, clock, pending, ask_for_code(pending))
    save_session(connection, session_file, client, clock, session)
    return session


def save_session(
    connection: sqlite3.Connection,
    session_file: SessionFile,
    client: XrpcClient,
    clock: Clock,
    session: OAuthSession,
) -> None:
    """Save a new session in place of any earlier one, and give the ledger its account.

    If that fails, end the new session. Raises LedgerError if the ledger has another account.
    """
    try:
        bind_owner(connection, session.account.did)
        with session_file.lock():
            earlier_session = _read_if_usable(session_file)
            session_file.write(session)
    except BaseException:
        # Nobody could end this session later, because it is not saved.
        _try_to_end(client, clock, session)
        raise
    show_sign_in(connection, session_file)
    if earlier_session is not None:
        _try_to_end(client, clock, earlier_session)


def disconnect_account(
    connection: sqlite3.Connection, session_file: SessionFile, client: XrpcClient, clock: Clock
) -> Account:
    """End the session at Bluesky, delete it, and return its account.

    The ledger still belongs to the account. Raises NotSignedInError if there is no session, and
    XrpcError or SignInError, and keeps the session, if Bluesky cannot end it.
    """
    with session_file.lock():
        session = session_file.read()
        if session is None:
            raise NotSignedInError("there is no sign-in to end")
        end_session(client, clock, session)
        session_file.delete()
    show_sign_in(connection, session_file)
    return session.account


def find_owner(connection: sqlite3.Connection, client: XrpcClient) -> Account:
    """Return the account of the ledger, with its handle of now.

    Raises NotSignedInError if the ledger has none yet, and IdentityError or XrpcError.
    """
    did = read_owner(connection)
    if did is None:
        raise NotSignedInError("the first sign-in needs the handle of your account")
    return Account(did=did, handle=find_handle(client, did))


def _find_account(connection: sqlite3.Connection, client: XrpcClient, name: str | None) -> Account:
    if name is None:
        return find_owner(connection, client)

    normalized = normalize_account(name)
    if normalized is None:
        raise CandidatesError(f"{name!r} is not a valid DID or handle")
    if ":" in normalized:
        account = Account(did=normalized, handle=find_handle(client, normalized))
    else:
        resolved_did = resolve_handle(client, normalized)
        if resolved_did is None:
            raise IdentityError(f"no account has the handle {normalized}")
        account = Account(did=resolved_did, handle=normalized)
    check_owner(connection, account.did)
    return account


def _read_if_usable(session_file: SessionFile) -> OAuthSession | None:
    try:
        return session_file.read()
    except SessionFileError:
        return None


def _try_to_end(client: XrpcClient, clock: Clock, session: OAuthSession) -> None:
    """End a session that nothing uses any more. If this fails, it ends by itself in time."""
    with suppress(XrpcError, SignInError):
        end_session(client, clock, session)
