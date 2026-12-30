"""Give the worker a token for each write, and keep the session of a sign-in alive.

The user signs in with a command. The worker shares the saved session with that command, so it
reads the file again each time, and a new sign-in works at once.
"""

from dataclasses import replace
from datetime import datetime, timedelta

from bluesky_blocker.clock import Clock
from bluesky_blocker.oauth import (
    OAuthSession,
    SessionEndedError,
    refresh_session,
)
from bluesky_blocker.session import Session
from bluesky_blocker.session_file import SessionFile, SessionFileError
from bluesky_blocker.xrpc import AccessToken, ProvenToken, XrpcClient

# Long enough to finish a write that starts just before.
_EXPIRY_MARGIN = timedelta(minutes=5)
# Often enough that an outage or a computer that is off for weeks does no harm.
_RENEWAL_INTERVAL = timedelta(days=7)


class SignInNeededError(Exception):
    """Only the user can give the worker access again. The message says how."""


class WriteAccess:
    """The right to write to the ledger's account, from the user's sign-in.

    An app password is used only while there is no sign-in. After a sign-in has ended, the
    worker must not go on in another way than the one that the user chose.
    """

    def __init__(
        self,
        session_file: SessionFile,
        client: XrpcClient,
        clock: Clock,
        did: str,
        password_session: Session | None,
    ) -> None:
        self._session_file = session_file
        self._client = client
        self._clock = clock
        self._did = did
        self._password_session = password_session
        self._last_token: str | None = None
        self._refused_token: str | None = None

    def require_sign_in(self) -> None:
        """Raise SignInNeededError if the next write would need a sign-in first.

        This sends no request, so a session that Bluesky has ended early can still pass.
        """
        session = self._read_session()
        if session is not None:
            self._check_session(session)

    def find_renewal_time(self) -> datetime | None:
        """Return when to renew the session although nothing has to be written, or None.

        Bluesky ends a long session that is not renewed for three months. A short one ends sooner
        than that anyway.
        """
        try:
            session = self._read_session()
            if session is None:
                return None
            self._check_session(session)
        except SignInNeededError:
            return None
        return None if session.client.key is None else session.access_expires_at + _RENEWAL_INTERVAL

    def get_access_token(self) -> AccessToken:
        """Return a token for one write, and renew the session first if necessary.

        Raises SignInNeededError if only the user can help. Raises XrpcError or SignInError, or
        WrongAccountError with an app password, if the session cannot be renewed now.
        """
        if self._read_session() is None:
            assert self._password_session is not None
            return self._password_session.get_access_token()

        with self._session_file.lock():
            # A sign-in or a sign-out can have changed the file before this got the lock.
            session = self._read_session()
            if session is None:
                raise SignInNeededError(_ask_for_sign_in("The sign-in was just ended"))
            self._check_session(session)
            if self._must_refresh(session):
                session = self._refresh(session)
        self._last_token = session.access_token
        return ProvenToken(
            text=session.access_token,
            prove=lambda url, nonce: session.key.prove(
                "POST", url, self._clock.now(), nonce=nonce, token=session.access_token
            ),
        )

    def discard_access_token(self) -> None:
        """Renew the session before the next write, because the server refused the last token."""
        self._refused_token = self._last_token
        if self._password_session is not None:
            self._password_session.discard_access_token()

    def _read_session(self) -> OAuthSession | None:
        """Return the saved session, or None if the app password has to do."""
        try:
            session = self._session_file.read()
        except SessionFileError as error:
            raise SignInNeededError(_ask_for_sign_in("The saved sign-in is damaged")) from error
        if session is None and self._password_session is None:
            raise SignInNeededError(_ask_for_sign_in("Nobody is signed in"))
        return session

    def _check_session(self, session: OAuthSession) -> None:
        if session.account.did != self._did:
            raise SignInNeededError(_ask_for_sign_in("The sign-in is for another account"))
        if session.ends_at <= self._clock.now():
            raise SignInNeededError(_ask_for_sign_in("The sign-in has ended"))

    def _must_refresh(self, session: OAuthSession) -> bool:
        # After a new sign-in, the refused token is not in the file any more.
        is_refused = session.access_token == self._refused_token
        return is_refused or session.access_expires_at <= self._clock.now() + _EXPIRY_MARGIN

    def _refresh(self, session: OAuthSession) -> OAuthSession:
        """Renew a session and save it. The caller holds the lock.

        If this process ends after Bluesky has answered and before the file is written, the
        session is lost, because its refresh token works only once.
        """
        try:
            session = refresh_session(self._client, self._clock, session)
        except SessionEndedError as error:
            self._session_file.write(replace(session, ended_at=self._clock.now()))
            raise SignInNeededError(_ask_for_sign_in("Bluesky has ended the sign-in")) from error
        self._session_file.write(session)
        return session


def _ask_for_sign_in(problem: str) -> str:
    return f"{problem}. Run `bluesky-blocker sign-in` to continue"
