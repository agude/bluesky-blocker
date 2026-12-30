"""Prove that a request comes from the holder of a key.

Bluesky ties the tokens of an OAuth session to a key that the client made (DPoP, RFC 9449). Each
request has its own signed proof, so a stolen token is of no use without the key.

A client can also have a key of its own, for all of its sessions (RFC 7523). Bluesky finds the
public part of it in the client's public file, and lets the sessions last much longer.
"""

import json
import secrets
from base64 import urlsafe_b64encode
from datetime import datetime
from hashlib import sha256

from cryptography.hazmat.primitives.asymmetric.ec import (
    ECDSA,
    SECP256R1,
    EllipticCurvePrivateKey,
    generate_private_key,
)
from cryptography.hazmat.primitives.asymmetric.utils import decode_dss_signature
from cryptography.hazmat.primitives.hashes import SHA256
from cryptography.hazmat.primitives.serialization import (
    Encoding,
    NoEncryption,
    PrivateFormat,
    load_pem_private_key,
)

# The size of each number of a P-256 key or signature.
_NUMBER_SIZE = 32
_CLIENT_PROOF_SECONDS = 60


class SessionKey:
    """The private key of one session, or of a client. Its text never shows the key."""

    def __init__(self, private_key: EllipticCurvePrivateKey) -> None:
        self._private_key = private_key

    @classmethod
    def generate(cls) -> "SessionKey":
        """Make a new key. Each sign-in needs its own."""
        return cls(generate_private_key(SECP256R1()))

    @classmethod
    def from_pem(cls, pem: str) -> "SessionKey":
        """Read a key that `to_pem` wrote. Raises ValueError, without the text, if it is not one."""
        try:
            key = load_pem_private_key(pem.encode("ascii"), password=None)
        except (ValueError, TypeError):
            key = None
        # Raise only after the except block, because the first error can hold the text.
        if not isinstance(key, EllipticCurvePrivateKey) or not isinstance(key.curve, SECP256R1):
            raise ValueError("the text is not a P-256 private key")
        return cls(key)

    def to_pem(self) -> str:
        """Return the key as text, without encryption."""
        pem = self._private_key.private_bytes(Encoding.PEM, PrivateFormat.PKCS8, NoEncryption())
        return pem.decode("ascii")

    def prove(
        self, method: str, url: str, now: datetime, *, nonce: str | None, token: str | None = None
    ) -> str:
        """Return the value of the DPoP header for one request, which nothing may send again.

        `nonce` is the last one that the server sent, and `token` is the access token that goes
        with the request.
        """
        claims: dict[str, object] = {
            "jti": secrets.token_urlsafe(16),
            "htm": method,
            "htu": url,
            "iat": int(now.timestamp()),
        }
        if nonce is not None:
            claims["nonce"] = nonce
        if token is not None:
            claims["ath"] = encode_base64url(sha256(token.encode("ascii")).digest())
        return self._sign({"typ": "dpop+jwt", "jwk": self.describe_public_part()}, claims)

    def vouch_for_client(self, client_id: str, issuer: str, now: datetime) -> str:
        """Return the proof that a request comes from the client with this key.

        `issuer` is the server that the proof is for. It takes each proof only once, and only for a
        minute.
        """
        time = int(now.timestamp())
        claims: dict[str, object] = {
            "iss": client_id,
            "sub": client_id,
            "aud": issuer,
            "jti": secrets.token_urlsafe(16),
            "iat": time,
            "exp": time + _CLIENT_PROOF_SECONDS,
        }
        return self._sign({"typ": "JWT", "kid": self.name}, claims)

    @property
    def name(self) -> str:
        """The name of the key in a client's public file, made from its public part (RFC 7638)."""
        text = json.dumps(self.describe_public_part(), sort_keys=True, separators=(",", ":"))
        return encode_base64url(sha256(text.encode("ascii")).digest())

    def _sign(self, header: dict[str, object], claims: dict[str, object]) -> str:
        signed_text = f"{_encode_json({**header, 'alg': 'ES256'})}.{_encode_json(claims)}"
        signature = self._private_key.sign(signed_text.encode("ascii"), ECDSA(SHA256()))
        r, s = decode_dss_signature(signature)
        return f"{signed_text}.{encode_base64url(_to_bytes(r) + _to_bytes(s))}"

    def describe_public_part(self) -> dict[str, str]:
        """Return the public part of the key as a JSON Web Key, which anybody may see."""
        numbers = self._private_key.public_key().public_numbers()
        return {
            "kty": "EC",
            "crv": "P-256",
            "x": encode_base64url(_to_bytes(numbers.x)),
            "y": encode_base64url(_to_bytes(numbers.y)),
        }


def encode_base64url(data: bytes) -> str:
    """Encode bytes the way that web tokens do, without padding."""
    return urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _encode_json(value: object) -> str:
    return encode_base64url(json.dumps(value).encode("ascii"))


def _to_bytes(number: int) -> bytes:
    return number.to_bytes(_NUMBER_SIZE, "big")
