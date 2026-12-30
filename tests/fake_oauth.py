"""The OAuth server of the fake PDS, which refuses what the real one refuses.

A request that breaks the rules of the protocol gets an error, as from the real server. One
that the fake does not model raises an ordinary exception.
"""

import json
from base64 import urlsafe_b64decode, urlsafe_b64encode
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from hashlib import sha256
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, parse_qsl, urlencode, urlsplit

import httpx
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ec import (
    ECDSA,
    SECP256R1,
    EllipticCurvePublicNumbers,
)
from cryptography.hazmat.primitives.asymmetric.utils import encode_dss_signature
from cryptography.hazmat.primitives.hashes import SHA256
from fake_clock import FakeClock
from fake_pds import FakeBluesky

from bluesky_blocker.oauth import Account, finish_sign_in, read_code, start_sign_in
from bluesky_blocker.session_file import SessionFile
from bluesky_blocker.xrpc import XrpcClient

_REFUSED_TOKEN = "synthetic-refused-token"


@dataclass(kw_only=True)
class _Session:
    """The tokens of one sign-in. Only the newest ones work."""

    key: str
    scope: str
    can_refresh: bool
    access_token: str = ""
    access_expires_at: datetime | None = None
    refresh_token: str = ""


@dataclass(kw_only=True)
class _SignIn:
    form: dict[str, str]
    key: str
    is_code_used: bool = False


class FakeOAuthServer:
    """Signs in the owner of a FakeBluesky, and serves it to the same client."""

    issuer = "https://auth.example"

    def __init__(self, bluesky: FakeBluesky, clock: FakeClock) -> None:
        self.bluesky = bluesky
        bluesky.handler = self.handle
        # Every form that arrived with a good proof, with the last part of its address.
        self.forms: list[tuple[str, dict[str, str]]] = []
        # Members that replace those of the next tokens, or remove them if they are None.
        self.token_changes: dict[str, object] = {}
        # Members that replace those of the server's metadata, or remove them if they are None.
        self.metadata_changes: dict[str, object] = {}
        self.resource: dict[str, object] = {"authorization_servers": [self.issuer]}
        # Answers to the next forms by the last part of the address, in place of the right ones.
        self.answers: dict[str, httpx.Response] = {}
        # The public files of clients, by their addresses.
        self.client_files: dict[str, dict[str, Any]] = {}
        # Runs before each form is carried out, with the last part of its address.
        self.before_form: Callable[[str], object] = lambda name: None
        # The last parts of the addresses whose next answer is lost, after the form was carried out.
        self.lost_answers: set[str] = set()

        self._clock = clock
        self._nonce = "nonce-1"
        self._used_proofs: set[str] = set()
        self._sign_ins: list[_SignIn] = []
        self._token_count = 0
        self._sessions: list[_Session] = []
        self._used_refresh_tokens: dict[str, _Session] = {}

    @property
    def live_refresh_tokens(self) -> list[str]:
        """The refresh token of each session that has not ended."""
        return [session.refresh_token for session in self._sessions]

    @property
    def live_session_count(self) -> int:
        """The number of sessions that have not ended, also those without a refresh token."""
        return len(self._sessions)

    def expire_access(self) -> None:
        """Refuse every access token issued so far, although the sessions go on."""
        for session in self._sessions:
            session.access_expires_at = self._clock.now()

    def end_all_sessions(self) -> None:
        """Do what happens when the user removes the program in Bluesky's settings."""
        self._sessions.clear()

    def make_client(self) -> XrpcClient:
        """Return a new client, as after a restart."""
        return XrpcClient(self._clock, httpx.MockTransport(self.handle))

    def save_session(self, directory: Path) -> None:
        """Sign in the owner, and save the session as a command did more than an hour ago.

        Its access token has expired, so a worker has to renew the session before it writes.
        """
        client = self.make_client()
        account = Account(did=self.bluesky.did, handle=self.bluesky.handle)
        pending = start_sign_in(client, self._clock, account, self.bluesky.origin)
        code = read_code(pending, self.approve(pending.link))
        session = finish_sign_in(client, self._clock, pending, code)
        session_file = SessionFile(directory)
        with session_file.lock():
            session_file.write(replace(session, access_expires_at=self._clock.now()))

    def change_nonce(self) -> None:
        """Refuse the nonce that clients have, as the real server does every few minutes."""
        self._nonce = f"nonce-{int(self._nonce.removeprefix('nonce-')) + 1}"

    def approve(self, link: str, **changes: str | None) -> str:
        """Do what the browser does after the user approves, and return its address.

        `changes` replaces or removes values in that address.
        """
        parts = urlsplit(link)
        assert f"{parts.scheme}://{parts.netloc}{parts.path}" == f"{self.issuer}/authorize"
        query = dict(parse_qsl(parts.query, strict_parsing=True))
        index = int(query["request_uri"].removeprefix("urn:request:"))
        form = self._sign_ins[index].form
        assert query["client_id"] == form["client_id"]
        values: dict[str, str | None] = {
            "iss": self.issuer,
            "state": form["state"],
            "code": f"code-{index}",
            **changes,
        }
        kept_values = {name: value for name, value in values.items() if value is not None}
        return f"{form['redirect_uri']}?{urlencode(kept_values)}"

    def handle(self, request: httpx.Request) -> httpx.Response:
        address = str(request.url)
        if address == f"{self.bluesky.origin}/.well-known/oauth-protected-resource":
            return httpx.Response(200, json=self.resource)
        if request.headers.get("Authorization", "").startswith("DPoP "):
            response = self._answer_write(request)
            response.headers["DPoP-Nonce"] = self._nonce
            return response
        if not address.startswith(f"{self.issuer}/"):
            return self.bluesky._handle(request)
        if address == f"{self.issuer}/.well-known/oauth-authorization-server":
            return httpx.Response(200, json=self._describe())
        response = self._answer_form(request)
        name = request.url.path.removeprefix("/")
        if name in self.lost_answers and response.is_success:
            self.lost_answers.remove(name)
            raise httpx.ReadTimeout("synthetic timeout")
        response.headers["DPoP-Nonce"] = self._nonce
        return response

    def _answer_write(self, request: httpx.Request) -> httpx.Response:
        """Check the token and its proof, and let the PDS carry out the request."""
        assert str(request.url).startswith(self.bluesky.origin)
        token = request.headers["Authorization"].removeprefix("DPoP ")
        claims, key = _read_proof(request.headers["DPoP"])
        if claims.get("nonce") != self._nonce:
            challenge = {"WWW-Authenticate": 'DPoP error="use_dpop_nonce"'}
            return httpx.Response(401, json={"error": "AuthMissing"}, headers=challenge)
        self._check_proof(claims, request)
        assert claims["ath"] == urlsafe_b64encode(sha256(token.encode()).digest()).decode().rstrip(
            "="
        )
        now = self._clock.now()
        is_accepted = any(
            session.access_token == token
            and session.key == key
            and session.access_expires_at is not None
            and session.access_expires_at > now
            for session in self._sessions
        )
        # The PDS gets a request with a refused token too, so that tests can see it.
        pds_token = self.bluesky.issue_token().text if is_accepted else _REFUSED_TOKEN
        headers = {
            name: value
            for name, value in request.headers.items()
            if name.lower() not in ("authorization", "dpop")
        }
        response = self.bluesky._handle(
            httpx.Request(
                request.method,
                request.url,
                headers={**headers, "Authorization": f"DPoP {pds_token}"},
                content=request.content,
                extensions=request.extensions,
            )
        )
        # Any other answer is a fault that a test asked for.
        if not is_accepted and b"InvalidToken" in response.content:
            return httpx.Response(401, json={"error": "invalid_token"})
        return response

    def _check_proof(self, claims: dict[str, Any], request: httpx.Request) -> None:
        assert claims["htm"] == "POST"
        assert claims["htu"] == str(request.url)
        assert claims["iat"] == int(self._clock.now().timestamp())
        assert claims["jti"] not in self._used_proofs
        self._used_proofs.add(claims["jti"])

    def _describe(self) -> dict[str, object]:
        return _change(
            {
                "issuer": self.issuer,
                "pushed_authorization_request_endpoint": f"{self.issuer}/par",
                "authorization_endpoint": f"{self.issuer}/authorize",
                "token_endpoint": f"{self.issuer}/token",
                "revocation_endpoint": f"{self.issuer}/revoke",
            },
            self.metadata_changes,
        )

    def _answer_form(self, request: httpx.Request) -> httpx.Response:
        assert request.method == "POST"
        name = request.url.path.removeprefix("/")
        if name in self.answers:
            return self.answers.pop(name)
        claims, key = _read_proof(request.headers["DPoP"])
        form = dict(parse_qsl(request.content.decode(), strict_parsing=True))
        # Before the nonce, so that a proof of the client that is sent twice is noticed.
        if not self._is_client(form, session_key=key):
            return _refuse("invalid_client")
        if claims.get("nonce") != self._nonce:
            return _refuse("use_dpop_nonce")
        self._check_proof(claims, request)

        self.before_form(name)
        self.forms.append((name, form))
        match name:
            case "par":
                return self._accept_request(form, key)
            case "token":
                if form["grant_type"] == "refresh_token":
                    return self.bluesky.answer_refresh(request, lambda: self._refresh(form, key))
                return self._exchange_code(form, key)
            case "revoke":
                self._sessions = [
                    session
                    for session in self._sessions
                    if form["token"] not in (session.refresh_token, session.access_token)
                    or session.key != key
                ]
                return httpx.Response(200)
        raise AssertionError(f"the fake does not serve {request.url}")

    def _accept_request(self, form: dict[str, str], key: str) -> httpx.Response:
        client = self._describe_client(form["client_id"])
        redirect_uri = form["redirect_uri"]
        if client["application_type"] == "native":
            # The server compares everything except the port.
            redirect = urlsplit(redirect_uri)
            redirect_uri = f"{redirect.scheme}://{redirect.hostname}{redirect.path}"
        if redirect_uri not in client["redirect_uris"]:
            return _refuse("invalid_request")
        if not set(form["scope"].split()) <= set(client["scope"].split()):
            return _refuse("invalid_scope")
        assert form["response_type"] == "code"
        assert form["code_challenge_method"] == "S256"
        self._sign_ins.append(_SignIn(form=form, key=key))
        uri = f"urn:request:{len(self._sign_ins) - 1}"
        return httpx.Response(201, json={"request_uri": uri, "expires_in": 299})

    def _is_client(self, form: dict[str, str], *, session_key: str) -> bool:
        """Check the proof of a client with a key, as the real server does."""
        client = self._describe_client(form["client_id"])
        if client["token_endpoint_auth_method"] == "none":
            assert "client_assertion" not in form
            return True
        assert client["token_endpoint_auth_signing_alg"] == "ES256"
        assert form["client_assertion_type"] == (
            "urn:ietf:params:oauth:client-assertion-type:jwt-bearer"
        )
        header = json.loads(_decode(form["client_assertion"].split(".")[0]))
        keys = {public_key["kid"]: public_key for public_key in client["jwks"]["keys"]}
        if header["kid"] not in keys:
            return False
        jwk = {name: keys[header["kid"]][name] for name in ("kty", "crv", "x", "y")}
        # One key must not serve both purposes.
        assert json.dumps(jwk, sort_keys=True) != session_key
        claims = _read_signed(form["client_assertion"], jwk)
        time = int(self._clock.now().timestamp())
        assert claims["iss"] == claims["sub"] == form["client_id"]
        assert claims["aud"] == self.issuer
        assert claims["iat"] == time < claims["exp"] <= time + 60
        assert claims["jti"] not in self._used_proofs
        self._used_proofs.add(claims["jti"])
        return True

    def _describe_client(self, client_id: str) -> dict[str, Any]:
        """Return the public file of a client, or what the server assumes about a local one."""
        if client_id in self.client_files:
            client = self.client_files[client_id]
            assert client["client_id"] == client_id
            assert client["dpop_bound_access_tokens"] is True
            assert client["token_endpoint_auth_method"] in ("none", "private_key_jwt")
            assert "code" in client["response_types"]
            assert "authorization_code" in client["grant_types"]
            assert all(uri.startswith("https://") for uri in client["redirect_uris"])
            return client
        parts = urlsplit(client_id)
        assert f"{parts.scheme}://{parts.netloc}{parts.path}" == "http://localhost"
        declared = parse_qs(parts.query, strict_parsing=True)
        assert all(uri.startswith("http://127.0.0.1/") for uri in declared["redirect_uri"])
        return {
            "application_type": "native",
            "token_endpoint_auth_method": "none",
            "redirect_uris": declared["redirect_uri"],
            "scope": declared["scope"][0],
            "grant_types": ["authorization_code", "refresh_token"],
        }

    def _exchange_code(self, form: dict[str, str], key: str) -> httpx.Response:
        assert form["grant_type"] == "authorization_code"
        number = form["code"].removeprefix("code-")
        if not number.isdecimal() or int(number) >= len(self._sign_ins):
            return _refuse("invalid_grant")
        sign_in = self._sign_ins[int(number)]
        challenge = urlsafe_b64encode(sha256(form["code_verifier"].encode()).digest())
        is_same_client = (
            sign_in.key == key
            and sign_in.form["client_id"] == form["client_id"]
            and sign_in.form["redirect_uri"] == form["redirect_uri"]
            and sign_in.form["code_challenge"] == challenge.decode().rstrip("=")
        )
        if sign_in.is_code_used or not is_same_client:
            return _refuse("invalid_grant")
        sign_in.is_code_used = True

        client = self._describe_client(form["client_id"])
        session = _Session(
            key=key,
            scope=sign_in.form["scope"],
            can_refresh="refresh_token" in client["grant_types"],
        )
        self._sessions.append(session)
        return self._issue_tokens(session)

    def _refresh(self, form: dict[str, str], key: str) -> httpx.Response:
        """Renew a session, or end it if its refresh token was used before."""
        token = form["refresh_token"]
        if token in self._used_refresh_tokens:
            replayed_session = self._used_refresh_tokens[token]
            self._sessions = [item for item in self._sessions if item is not replayed_session]
            return _refuse("invalid_grant")
        for session in self._sessions:
            if (session.refresh_token, session.key) == (token, key):
                self._used_refresh_tokens[token] = session
                return self._issue_tokens(session)
        return _refuse("invalid_grant")

    def _issue_tokens(self, session: _Session) -> httpx.Response:
        self._token_count += 1
        session.access_token = f"synthetic-access-{self._token_count}"
        session.access_expires_at = self._clock.now() + timedelta(seconds=3_599)
        session.refresh_token = f"synthetic-refresh-{self._token_count}"
        tokens = {
            "access_token": session.access_token,
            "refresh_token": session.refresh_token if session.can_refresh else None,
            "token_type": "DPoP",
            "expires_in": 3_599,
            "sub": self.bluesky.did,
            "scope": session.scope,
        }
        return httpx.Response(200, json=_change(tokens, self.token_changes))


def sign_in_earlier(bluesky: FakeBluesky, clock: FakeClock, directory: Path) -> None:
    """Give a server its OAuth server, and save a session for the workers of a directory."""
    FakeOAuthServer(bluesky, clock).save_session(directory)


def _change(values: dict[str, Any], changes: dict[str, object]) -> dict[str, object]:
    return {name: value for name, value in {**values, **changes}.items() if value is not None}


def _refuse(name: str) -> httpx.Response:
    return httpx.Response(400, json={"error": name, "error_description": "synthetic"})


def _read_proof(proof: str) -> tuple[dict[str, Any], str]:
    """Check the signature of a DPoP proof with the key in it. Return its claims and the key."""
    header = json.loads(_decode(proof.split(".")[0]))
    assert (header["typ"], header["alg"]) == ("dpop+jwt", "ES256")
    jwk = header["jwk"]
    assert set(jwk) == {"kty", "crv", "x", "y"}, "the proof must not hold the private key"
    return _read_signed(proof, jwk), json.dumps(jwk, sort_keys=True)


def _read_signed(text: str, jwk: dict[str, str]) -> dict[str, Any]:
    """Return the claims of a signed token, whose signature must fit the key."""
    header_text, claims_text, signature_text = text.split(".")
    assert json.loads(_decode(header_text))["alg"] == "ES256"
    x, y = (int.from_bytes(_decode(jwk[name]), "big") for name in ("x", "y"))
    signature = _decode(signature_text)
    assert len(signature) == 64
    r, s = (int.from_bytes(half, "big") for half in (signature[:32], signature[32:]))
    try:
        EllipticCurvePublicNumbers(x, y, SECP256R1()).public_key().verify(
            encode_dss_signature(r, s), f"{header_text}.{claims_text}".encode(), ECDSA(SHA256())
        )
    except InvalidSignature:
        raise AssertionError("the proof has a wrong signature") from None
    claims = json.loads(_decode(claims_text))
    assert isinstance(claims, dict)
    return claims


def _decode(text: str) -> bytes:
    assert "=" not in text
    return urlsafe_b64decode(text + "=" * (-len(text) % 4))
