"""Sign in to Bluesky with OAuth, without ever seeing a password.

The user approves the sign-in on Bluesky's own page. The browser then goes to an address on the
user's own computer, where nothing answers, and the user passes that address on. It holds a
code, which is of no use to anyone else, because only this program has the key and the verifier
of the sign-in.

There are three clients. The command line needs no public file, but its sessions last two weeks at
most. The website has one client that only proves who the user is, and one that asks for the right
to block. The second has a key, and its sessions last two years.
"""

import secrets
from contextlib import suppress
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from hashlib import sha256
from typing import Any, TypedDict
from urllib.parse import parse_qs, quote, urlencode, urlsplit

from bluesky_blocker.clock import Clock
from bluesky_blocker.dpop import SessionKey, encode_base64url
from bluesky_blocker.repository import BLOCK_COLLECTION
from bluesky_blocker.xrpc import (
    RejectedError,
    XrpcClient,
    XrpcError,
    XrpcResult,
    is_https_origin,
    is_https_url,
    is_token,
)

# The server ignores the port when it compares an address with the client ID. An unusual port
# makes it unlikely that another program answers, and reads the code.
CALLBACK = "http://127.0.0.1:18472/callback"

# This one only proves who the user is.
IDENTITY_SCOPE = "atproto"
_BLOCK_PERMISSION = f"repo:{BLOCK_COLLECTION}"
# Bluesky does not say when a session ends. These are SESSION_LIFETIME and SESSION_LIFETIME_EXTENDED
# in its oauth-provider package, for a client without and with a key of its own.
_SESSION_LIFETIME = timedelta(weeks=2)
_LONG_SESSION_LIFETIME = timedelta(days=2 * 365)
_CLIENT_PROOF_TYPE = "urn:ietf:params:oauth:client-assertion-type:jwt-bearer"


@dataclass(frozen=True, kw_only=True)
class OAuthClient:
    """How this program shows itself to Bluesky, and what it asks for.

    `redirect_uri` is the address to which the browser goes after the sign-in. Only a client with a
    public file can have a key.
    """

    client_id: str
    redirect_uri: str
    scope: str
    key: SessionKey | None = field(default=None, repr=False)


def make_local_client(redirect_uri: str, scope: str) -> OAuthClient:
    """Return a client that needs no public file, but only works with an address on 127.0.0.1."""
    parts = urlsplit(redirect_uri)
    declared_uri = f"{parts.scheme}://{parts.hostname}{parts.path}"
    query = urlencode({"redirect_uri": declared_uri, "scope": scope}, quote_via=quote)
    return OAuthClient(
        client_id=f"http://localhost?{query}", redirect_uri=redirect_uri, scope=scope
    )


WRITING_SCOPE = f"{IDENTITY_SCOPE} {_BLOCK_PERMISSION}"
# The client of the command line. Its tokens never leave this computer.
COMMAND_LINE_CLIENT = make_local_client(CALLBACK, WRITING_SCOPE)


class SignInError(Exception):
    """A sign-in cannot be completed. No message holds a code, a token, or a key."""


class WrongAddressError(SignInError):
    """The text is not the address of this sign-in. The right address can still follow."""


class SessionEndedError(SignInError):
    """Bluesky does not renew the session any more. Only a new sign-in helps."""


class NotSignedInError(SignInError):
    """There is no sign-in."""


@dataclass(frozen=True, kw_only=True)
class Account:
    """The account that is to be signed in."""

    did: str
    handle: str


@dataclass(frozen=True, kw_only=True)
class SignIn:
    """Who is signed in and until when, without the tokens. It is of no use after `ends_at`."""

    account: Account
    ends_at: datetime


@dataclass(frozen=True, kw_only=True)
class OAuthSession:
    """The right to create and delete blocks of an account, until the session ends."""

    account: Account
    # The origin of the server that made the tokens.
    issuer: str
    key: SessionKey = field(repr=False)
    access_token: str = field(repr=False)
    refresh_token: str = field(repr=False)
    access_expires_at: datetime
    started_at: datetime
    # Only the client that began the session can renew it.
    client: OAuthClient = COMMAND_LINE_CLIENT
    # Set if Bluesky refused to renew the session, for example because the user ended it there.
    ended_at: datetime | None = None

    @property
    def ends_at(self) -> datetime:
        """The time from which the user has to sign in again, whatever the program does."""
        lifetime = _SESSION_LIFETIME if self.client.key is None else _LONG_SESSION_LIFETIME
        return self.ended_at or self.started_at + lifetime

    @property
    def sign_in(self) -> SignIn:
        """What everybody may know about this session."""
        return SignIn(account=self.account, ends_at=self.ends_at)


@dataclass(frozen=True, kw_only=True)
class PendingSignIn:
    """A sign-in that waits for the user, who has to open `link`."""

    account: Account
    client: OAuthClient
    link: str
    server: "_Server" = field(repr=False)
    key: SessionKey = field(repr=False)
    verifier: str = field(repr=False)
    state: str = field(repr=False)


@dataclass(frozen=True, kw_only=True)
class _Server:
    """The server that signs in the users of a PDS, and its addresses."""

    issuer: str
    request_url: str
    page_url: str
    token_url: str
    revocation_url: str


def start_sign_in(
    client: XrpcClient,
    clock: Clock,
    account: Account,
    pds: str,
    oauth_client: OAuthClient = COMMAND_LINE_CLIENT,
) -> PendingSignIn:
    """Ask Bluesky for a sign-in, and return the link that the user has to open.

    Raises XrpcError if a request fails, and SignInError if the PDS has no usable OAuth server.
    """
    server = _fetch_server(client, _find_issuer(client, pds))
    key = SessionKey.generate()
    verifier = secrets.token_urlsafe(48)
    state = secrets.token_urlsafe(24)
    request = {
        "response_type": "code",
        "redirect_uri": oauth_client.redirect_uri,
        "scope": oauth_client.scope,
        "state": state,
        "code_challenge": encode_base64url(sha256(verifier.encode("ascii")).digest()),
        "code_challenge_method": "S256",
        "login_hint": account.handle,
    }
    answer = _post(client, clock, server, server.request_url, request, oauth_client, key)
    request_uri = answer.body.get("request_uri")
    if not isinstance(request_uri, str):
        raise SignInError(f"{server.issuer} did not accept the sign-in")
    query = urlencode(
        {"client_id": oauth_client.client_id, "request_uri": request_uri}, quote_via=quote
    )
    return PendingSignIn(
        account=account,
        client=oauth_client,
        link=f"{server.page_url}?{query}",
        server=server,
        key=key,
        verifier=verifier,
        state=state,
    )


def read_code(pending: PendingSignIn, address: str) -> str:
    """Return the code in the address that the browser went to after the sign-in.

    Raises WrongAddressError if it is not that address, and SignInError if the user or Bluesky
    refused the sign-in.
    """
    address = address.strip().strip("'\"<>").strip()
    beginning = f"{pending.client.redirect_uri}?"
    if not address.startswith(beginning):
        raise WrongAddressError(f"that is not the whole address, which starts with {beginning}")
    values = parse_qs(urlsplit(address).query)
    # An address without a state was cut off, or is not from Bluesky.
    states, issuers = values.get("state", []), values.get("iss", [])
    if len(states) != 1 or len(issuers) != 1:
        raise WrongAddressError("that address is not complete")
    if not secrets.compare_digest(states[0].encode(), pending.state.encode()):
        raise WrongAddressError("that address belongs to another sign-in, not to this link")
    if issuers[0] != pending.server.issuer:
        raise SignInError("the answer is not from the server that was asked")
    if values.get("error") == ["access_denied"]:
        raise SignInError("the sign-in was refused on Bluesky's page")
    if "error" in values:
        raise SignInError("Bluesky could not complete the sign-in")
    codes = values.get("code", [])
    if len(codes) != 1:
        raise WrongAddressError("that address is not complete")
    return codes[0]


def finish_sign_in(
    client: XrpcClient, clock: Clock, pending: PendingSignIn, code: str
) -> OAuthSession:
    """Exchange the code for a session, and check that it is the one that was asked for.

    Raises SignInError if the code is refused, or if the session is for another account or may
    not change blocks. Such a session is ended first. Raises XrpcError if a request fails.
    """
    # The session can only start later than this, so it never seems to last longer than it does.
    now = clock.now()
    answer = _exchange_code(client, clock, pending, code)
    session = OAuthSession(
        account=pending.account,
        issuer=pending.server.issuer,
        key=pending.key,
        started_at=now,
        client=pending.client,
        **_read_tokens(answer, now),
    )
    problem = _find_problem(pending.account, answer)
    if problem is not None:
        _revoke(client, clock, pending.server, session)
        raise SignInError(problem)
    return session


def confirm_identity(client: XrpcClient, clock: Clock, pending: PendingSignIn, code: str) -> None:
    """Exchange the code only to learn who signed in, and end the session at once.

    Raises SignInError if the code is refused, or if it was not the account of `pending`. Raises
    XrpcError if the exchange fails.
    """
    answer = _exchange_code(client, clock, pending, code)
    # Ending the session with either token ends it for both.
    token = answer.get("refresh_token") or answer.get("access_token")
    if is_token(token):
        # Nobody has the token after this, so a failure does not matter.
        with suppress(XrpcError):
            _revoke_token(client, clock, pending.server, pending.client, token, pending.key)
    scope = answer.get("scope")
    if not isinstance(scope, str) or IDENTITY_SCOPE not in scope.split():
        raise SignInError("Bluesky did not confirm who signed in")
    if answer.get("sub") != pending.account.did:
        raise SignInError("the sign-in was for another account")


def _exchange_code(
    client: XrpcClient, clock: Clock, pending: PendingSignIn, code: str
) -> dict[str, Any]:
    request = {
        "grant_type": "authorization_code",
        "code": code,
        "redirect_uri": pending.client.redirect_uri,
        "code_verifier": pending.verifier,
    }
    try:
        server = pending.server
        return _post(
            client, clock, server, server.token_url, request, pending.client, pending.key
        ).body
    except RejectedError as error:
        if error.name != "invalid_grant":
            raise
        raise SignInError("Bluesky refused the code, because it is too old or was used") from error


def refresh_session(client: XrpcClient, clock: Clock, session: OAuthSession) -> OAuthSession:
    """Get new tokens for a session. The old ones must not be used again, whatever happens.

    Save the result before anything else, because the refresh token of `session` works once.

    Raises SessionEndedError if Bluesky has ended the session. Raises XrpcError or SignInError
    if the tokens cannot be renewed now. If Bluesky did carry out that request, the next one
    raises SessionEndedError.
    """
    server = _fetch_server(client, session.issuer)
    now = clock.now()
    request = {"grant_type": "refresh_token", "refresh_token": session.refresh_token}
    try:
        answer = _post(
            client, clock, server, server.token_url, request, session.client, session.key
        ).body
    except RejectedError as error:
        if error.name != "invalid_grant":
            raise
        raise SessionEndedError("Bluesky does not renew the sign-in") from error
    problem = _find_problem(session.account, answer)
    if problem is not None:
        raise SignInError(problem)
    return replace(session, **_read_tokens(answer, now))


def end_session(client: XrpcClient, clock: Clock, session: OAuthSession) -> None:
    """Make Bluesky refuse the tokens of a session. It can have ended already.

    Raises XrpcError if a request fails, and SignInError if the server cannot do this.
    """
    _revoke(client, clock, _fetch_server(client, session.issuer), session)


def _find_problem(account: Account, answer: dict[str, Any]) -> str | None:
    """Say why a session is not the one that was asked for, or return None."""
    if answer.get("sub") != account.did:
        return f"the sign-in was for another account than {account.handle}"
    # Bluesky accepts a request for any permission, and leaves out those that it does not grant.
    scope = answer.get("scope")
    if not isinstance(scope, str) or not {"atproto", _BLOCK_PERMISSION} <= set(scope.split()):
        return "Bluesky did not give the permission to create and delete blocks"
    return None


class _Tokens(TypedDict):
    """The members of a session that change when it is renewed."""

    access_token: str
    refresh_token: str
    access_expires_at: datetime


def _read_tokens(answer: dict[str, Any], requested_at: datetime) -> _Tokens:
    access_token, refresh_token = answer.get("access_token"), answer.get("refresh_token")
    lifetime = answer.get("expires_in")
    if (
        not is_token(access_token)
        or not is_token(refresh_token)
        or not isinstance(lifetime, int)
        or answer.get("token_type") != "DPoP"
    ):
        raise SignInError("Bluesky's answer has no usable tokens")
    return {
        "access_token": access_token,
        "refresh_token": refresh_token,
        "access_expires_at": requested_at + timedelta(seconds=lifetime),
    }


def _revoke(client: XrpcClient, clock: Clock, server: _Server, session: OAuthSession) -> None:
    _revoke_token(client, clock, server, session.client, session.refresh_token, session.key)


def _revoke_token(
    client: XrpcClient,
    clock: Clock,
    server: _Server,
    oauth_client: OAuthClient,
    token: str,
    key: SessionKey,
) -> None:
    _post(client, clock, server, server.revocation_url, {"token": token}, oauth_client, key)


def _find_issuer(client: XrpcClient, pds: str) -> str:
    """Return the origin of the server that signs in the users of a PDS."""
    body = client.fetch_document(pds, "/.well-known/oauth-protected-resource").body
    issuers = body.get("authorization_servers")
    if (
        not isinstance(issuers, list)
        or len(issuers) != 1
        or not isinstance(issuers[0], str)
        or not is_https_origin(issuers[0])
    ):
        raise SignInError(f"{pds} does not name one server for sign-ins")
    return issuers[0]


def _fetch_server(client: XrpcClient, issuer: str) -> _Server:
    body = client.fetch_document(issuer, "/.well-known/oauth-authorization-server").body
    # Otherwise, a server could pass on the addresses of another one.
    if body.get("issuer") != issuer:
        raise SignInError(f"the sign-in server {issuer} gives another name for itself")

    def read_url(name: str) -> str:
        url = body.get(name)
        if not isinstance(url, str) or not is_https_url(url):
            raise SignInError(f"the sign-in server {issuer} has no usable {name}")
        return url

    return _Server(
        issuer=issuer,
        request_url=read_url("pushed_authorization_request_endpoint"),
        page_url=read_url("authorization_endpoint"),
        token_url=read_url("token_endpoint"),
        revocation_url=read_url("revocation_endpoint"),
    )


def _post(
    client: XrpcClient,
    clock: Clock,
    server: _Server,
    url: str,
    form: dict[str, str],
    oauth_client: OAuthClient,
    key: SessionKey,
) -> XrpcResult:
    """Send a form as a client. `key` is that of the session, and not that of the client."""

    def make_form() -> dict[str, str]:
        client_id = oauth_client.client_id
        if oauth_client.key is None:
            return {**form, "client_id": client_id}
        proof = oauth_client.key.vouch_for_client(client_id, server.issuer, clock.now())
        return {
            **form,
            "client_id": client_id,
            "client_assertion_type": _CLIENT_PROOF_TYPE,
            "client_assertion": proof,
        }

    return client.post_form(
        url, make_form, prove=lambda nonce: key.prove("POST", url, clock.now(), nonce=nonce)
    )
