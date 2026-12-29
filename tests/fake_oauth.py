"""The OAuth server of the fake PDS, which refuses what the real one refuses.

A request that breaks the rules of the protocol gets an error, as from the real server. One
that the fake does not model raises an ordinary exception.
"""

import json
from base64 import urlsafe_b64decode, urlsafe_b64encode
from dataclasses import dataclass
from hashlib import sha256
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

from bluesky_blocker.xrpc import XrpcClient

_KNOWN_PERMISSIONS = {"atproto", "repo:app.bsky.graph.block"}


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
        # Every form that arrived with a good proof, with the last part of its address.
        self.forms: list[tuple[str, dict[str, str]]] = []
        # Members that replace those of the next tokens, or remove them if they are None.
        self.token_changes: dict[str, object] = {}
        # Members that replace those of the server's metadata, or remove them if they are None.
        self.metadata_changes: dict[str, object] = {}
        self.resource: dict[str, object] = {"authorization_servers": [self.issuer]}
        # Answers to the next forms by the last part of the address, in place of the right ones.
        self.answers: dict[str, httpx.Response] = {}
        self.live_refresh_tokens: dict[str, str] = {}

        self._clock = clock
        self._nonce = "nonce-1"
        self._used_proofs: set[str] = set()
        self._sign_ins: list[_SignIn] = []
        self._token_count = 0

    def make_client(self) -> XrpcClient:
        """Return a new client, as after a restart."""
        return XrpcClient(self._clock, httpx.MockTransport(self.handle))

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
        if not address.startswith(f"{self.issuer}/"):
            return self.bluesky._handle(request)
        if address == f"{self.issuer}/.well-known/oauth-authorization-server":
            return httpx.Response(200, json=self._describe())
        response = self._answer_form(request)
        response.headers["DPoP-Nonce"] = self._nonce
        return response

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
        if claims.get("nonce") != self._nonce:
            return _refuse("use_dpop_nonce")
        assert claims["htm"] == "POST"
        assert claims["htu"] == str(request.url)
        assert claims["iat"] == int(self._clock.now().timestamp())
        assert claims["jti"] not in self._used_proofs
        self._used_proofs.add(claims["jti"])

        form = dict(parse_qsl(request.content.decode(), strict_parsing=True))
        self.forms.append((name, form))
        match name:
            case "par":
                return self._accept_request(form, key)
            case "token":
                return self._exchange_code(form, key)
            case "revoke":
                if self.live_refresh_tokens.get(form["token"]) == key:
                    del self.live_refresh_tokens[form["token"]]
                return httpx.Response(200)
        raise AssertionError(f"the fake does not serve {request.url}")

    def _accept_request(self, form: dict[str, str], key: str) -> httpx.Response:
        client = urlsplit(form["client_id"])
        assert f"{client.scheme}://{client.netloc}{client.path}" == "http://localhost"
        declared = parse_qs(client.query, strict_parsing=True)
        redirect = urlsplit(form["redirect_uri"])
        # The server compares everything except the port.
        if f"http://{redirect.hostname}{redirect.path}" not in declared["redirect_uri"]:
            return _refuse("invalid_request")
        if not set(form["scope"].split()) <= set(declared["scope"][0].split()):
            return _refuse("invalid_scope")
        assert form["response_type"] == "code"
        assert form["code_challenge_method"] == "S256"
        self._sign_ins.append(_SignIn(form=form, key=key))
        uri = f"urn:request:{len(self._sign_ins) - 1}"
        return httpx.Response(201, json={"request_uri": uri, "expires_in": 299})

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

        self._token_count += 1
        refresh_token = f"synthetic-refresh-{self._token_count}"
        self.live_refresh_tokens[refresh_token] = key
        granted = [part for part in sign_in.form["scope"].split() if part in _KNOWN_PERMISSIONS]
        tokens = {
            "access_token": f"synthetic-access-{self._token_count}",
            "refresh_token": refresh_token,
            "token_type": "DPoP",
            "expires_in": 3_599,
            "sub": self.bluesky.did,
            "scope": " ".join(granted),
        }
        return httpx.Response(200, json=_change(tokens, self.token_changes))


def _change(values: dict[str, Any], changes: dict[str, object]) -> dict[str, object]:
    return {name: value for name, value in {**values, **changes}.items() if value is not None}


def _refuse(name: str) -> httpx.Response:
    return httpx.Response(400, json={"error": name, "error_description": "synthetic"})


def _read_proof(proof: str) -> tuple[dict[str, Any], str]:
    """Check the signature of a DPoP proof with the key in it. Return its claims and the key."""
    header_text, claims_text, signature_text = proof.split(".")
    header = json.loads(_decode(header_text))
    assert (header["typ"], header["alg"]) == ("dpop+jwt", "ES256")
    jwk = header["jwk"]
    assert set(jwk) == {"kty", "crv", "x", "y"}, "the proof must not hold the private key"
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
    return json.loads(_decode(claims_text)), json.dumps(jwk, sort_keys=True)


def _decode(text: str) -> bytes:
    assert "=" not in text
    return urlsafe_b64decode(text + "=" * (-len(text) % 4))
