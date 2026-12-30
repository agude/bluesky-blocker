"""Send requests to Bluesky, and decide what each result proves.

XRPC is Bluesky's API over HTTP. A query reads, and a procedure writes or signs in.

The error that a write raises decides whether the write may be sent again. Any result that
does not prove what happened raises UncertainError.

Only this module uses httpx. The text of an httpx error can quote a request header, and the
error holds the whole request, so none of them reaches a caller.
"""

import json
import re
from collections import defaultdict, deque
from collections.abc import Callable, Mapping, Sequence
from contextlib import closing
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from functools import partial
from http import HTTPStatus
from typing import Any, TypeGuard
from urllib.parse import urlsplit

import httpx

from bluesky_blocker import __version__
from bluesky_blocker.clock import Clock
from bluesky_blocker.limits import LimitHeaders

# For each of: connecting, sending, and every wait for more of the response.
_TIMEOUT_SECONDS = 30

# At most this many reads from one server in any window. A PDS allows 1,200 per minute, and this
# is half of that, because the user's own apps share the limit. Most tasks need fewer reads than
# this in all, so they never wait. The window is short, because a worker that has to stop finishes
# its wait first.
MAXIMUM_READS = 20
READ_WINDOW = timedelta(seconds=2)

# The parameters of a query. One with several values appears several times in the address.
Parameters = Mapping[str, str | int | Sequence[str]]

_DEFAULT_RATE_LIMIT_WAIT = timedelta(minutes=10)
# If the local clock is ahead, the reported reset time can already have passed.
_MINIMUM_RATE_LIMIT_WAIT = timedelta(minutes=1)

_TOKEN_ERROR_NAMES = frozenset({"ExpiredToken", "InvalidToken"})
# The proof of a request needs the server's newest nonce. This error comes with one.
_NONCE_ERROR_NAME = "use_dpop_nonce"

_HOST = r"[A-Za-z0-9-]{1,63}(?:\.[A-Za-z0-9-]{1,63})*"
_ORIGIN = rf"https://{_HOST}(?::[0-9]{{1,5}})?"
_ORIGIN_PATTERN = re.compile(_ORIGIN)
_URL_PATTERN = re.compile(rf"{_ORIGIN}/[A-Za-z0-9._~/-]*")
# Visible ASCII. httpx quotes a header value with any other character in its error.
_TOKEN_PATTERN = re.compile(r"[!-~]+")
# Error names go into messages, so other text, which could repeat the request, is not a name.
_ERROR_NAME_PATTERN = re.compile(r"[A-Za-z0-9_]{1,64}")
# As a time, 11 digits of seconds reach past the year 5000 but still fit in a datetime.
_WHOLE_NUMBER_PATTERN = re.compile(r"[0-9]{1,11}")


class XrpcError(Exception):
    """A request had no usable result.

    `limit` is None if no response arrived or the response had no valid limit headers.
    """

    def __init__(self, problem: str, limit: LimitHeaders | None) -> None:
        super().__init__(problem)
        self.limit = limit


class RateLimitedError(XrpcError):
    """Bluesky refused the request because of a rate limit, and wrote nothing.

    `limit` is always set, with 0 points remaining and the time to wait for.
    """


class ExpiredTokenError(XrpcError):
    """Bluesky refused the token, and wrote nothing. The records are not the problem."""


class RejectedError(XrpcError):
    """A 4xx response, which proves that this request wrote nothing.

    It does not prove that an earlier copy of the same request wrote nothing.

    `name` is the XRPC error, such as RecordNotFound. It is None only for a read, if the
    response had none.
    `message` is the server's explanation, or None if it gave none. It is always None for a
    procedure, because it could repeat the token or the body.
    """

    def __init__(
        self,
        problem: str,
        limit: LimitHeaders | None,
        *,
        status: int,
        name: str | None,
        message: str | None,
    ) -> None:
        super().__init__(problem, limit)
        self.status = status
        self.name = name
        self.message = message


class UncertainError(XrpcError):
    """The result is unknown. Bluesky may have carried out the request, or may do so later."""


@dataclass(frozen=True, kw_only=True)
class XrpcResult:
    """The JSON object in a successful response, and the rate limit sent with it."""

    # The result of a sign-in contains tokens.
    body: dict[str, Any] = field(repr=False)
    limit: LimitHeaders | None


@dataclass(frozen=True, kw_only=True)
class ProvenToken:
    """An access token that works only with a proof for each request (DPoP).

    `prove` returns the proof for the address of a POST request and the server's last nonce,
    which is None before the first one.
    """

    text: str = field(repr=False)
    prove: Callable[[str, str | None], str] = field(repr=False)


# A plain token works for whoever has it.
AccessToken = str | ProvenToken


class XrpcClient:
    """Sends one request at a time, and limits how many reads each server gets.

    Each method takes an origin, such as https://pds.example, and raises ValueError if it is
    not one. Every other failure raises a subclass of XrpcError.
    """

    def __init__(self, clock: Clock, transport: httpx.BaseTransport | None = None) -> None:
        """Use the network, or a transport that replaces it in tests."""
        self._clock = clock
        # When each server got its latest reads, by origin.
        self._read_times: defaultdict[str, deque[datetime]] = defaultdict(
            partial(deque, maxlen=MAXIMUM_READS)
        )
        # The last nonce of each server, by origin.
        self._nonces: dict[str, str] = {}
        self._http = httpx.Client(
            headers={"User-Agent": f"bluesky-blocker/{__version__}"},
            timeout=_TIMEOUT_SECONDS,
            # A redirect could send the token and the body to another host.
            follow_redirects=False,
            transport=transport,
        )

    def query(self, origin: str, method: str, parameters: Parameters) -> XrpcResult:
        """Read with an XRPC method, without signing in."""
        return self._read(origin, f"/xrpc/{method}", parameters)

    def fetch_document(self, origin: str, path: str) -> XrpcResult:
        """Read a JSON object that is not behind an XRPC method, such as a DID document."""
        return self._read(origin, path, parameters=None)

    def call_procedure(
        self,
        origin: str,
        method: str,
        *,
        body: Mapping[str, object] | None = None,
        token: AccessToken | None = None,
    ) -> XrpcResult:
        """Call an XRPC method that can change something. Procedures do not count as reads.

        Raises ValueError, without the token, if the token is not visible ASCII.
        """
        _check_origin(origin)
        url = f"{origin}/xrpc/{method}"
        headers = {}
        if token is not None:
            text = token.text if isinstance(token, ProvenToken) else token
            if not is_token(text):
                raise ValueError("the token is empty or has a character other than visible ASCII")
            scheme = "DPoP" if isinstance(token, ProvenToken) else "Bearer"
            headers["Authorization"] = f"{scheme} {text}"
        content = None
        if body is not None:
            headers["Content-Type"] = "application/json"
            # httpx would write the body as UTF-8. If that failed, its error would hold the body.
            content = json.dumps(body).encode("ascii")

        def build_request(proof: Mapping[str, str]) -> httpx.Request:
            return self._http.build_request(
                "POST", url, headers={**headers, **proof}, content=content
            )

        if isinstance(token, ProvenToken):
            answer = self._exchange_with_proof(url, partial(token.prove, url), build_request)
            return _interpret_response(answer.response, answer.target, answer.limit)
        return self._send(build_request({}))

    def post_form(
        self,
        url: str,
        make_form: Callable[[], Mapping[str, str]],
        *,
        prove: Callable[[str | None], str],
    ) -> XrpcResult:
        """Send a form to an OAuth server, which can answer without a body.

        `make_form` runs again if the request has to be sent again, because a server can take a
        proof in the form only once.

        `prove` returns the DPoP header for the server's last nonce, or for None if there was
        none.
        """
        if not is_https_url(url):
            raise ValueError(f"{url!r} is not an https address without a query")
        answer = self._exchange_with_proof(
            url,
            prove,
            lambda proof: self._http.build_request("POST", url, headers=proof, data=make_form()),
        )
        if answer.response.status_code in (HTTPStatus.OK, HTTPStatus.CREATED):
            return XrpcResult(body=_parse_object(answer.response.content) or {}, limit=answer.limit)
        return _interpret_response(answer.response, answer.target, answer.limit)

    def _exchange_with_proof(
        self,
        url: str,
        prove: Callable[[str | None], str],
        build_request: Callable[[Mapping[str, str]], httpx.Request],
    ) -> "_Answer":
        """Send a request with a proof, and once more if the server refused only its nonce.

        The server checks the nonce before it does anything or charges any points. Each server
        changes its nonce every few minutes, so this happens often.
        """
        parts = urlsplit(url)
        origin = f"{parts.scheme}://{parts.netloc}"

        def exchange() -> "_Answer":
            answer = self._exchange(build_request({"DPoP": prove(self._nonces.get(origin))}))
            nonce = answer.response.headers.get("DPoP-Nonce")
            if is_token(nonce):
                self._nonces[origin] = nonce
            return answer

        answer = exchange()
        return exchange() if answer.is_nonce_refused else answer

    def _read(self, origin: str, path: str, parameters: Parameters | None) -> XrpcResult:
        _check_origin(origin)
        self._wait_to_read(origin)
        return self._send(self._http.build_request("GET", f"{origin}{path}", params=parameters))

    def _wait_to_read(self, origin: str) -> None:
        times = self._read_times[origin]
        if len(times) == MAXIMUM_READS:
            wait = times[0] + READ_WINDOW - self._clock.now()
            if wait > READ_WINDOW:
                # The clock was set back. After one window, none of these reads counts any more.
                times.clear()
                wait = READ_WINDOW
            if wait > timedelta(0):
                self._clock.sleep(wait.total_seconds())
        # This pushes out the oldest time.
        times.append(self._clock.now())

    def _send(self, request: httpx.Request) -> XrpcResult:
        answer = self._exchange(request)
        return _interpret_response(answer.response, answer.target, answer.limit)

    def _exchange(self, request: httpx.Request) -> "_Answer":
        """Return a complete response, or raise UncertainError."""
        # The query names accounts, so errors leave it out.
        target = f"{request.method} {request.url.copy_with(query=None)}"
        response: httpx.Response | None = None
        failure: str | None = None
        try:
            # Streaming keeps the headers if the connection fails in the body.
            with closing(self._http.send(request, stream=True)) as response:
                response.read()
        except httpx.HTTPError as error:
            failure = type(error).__name__

        # Raise only after the except block. An error raised inside it would hold the httpx
        # error, even with `from None`.
        if response is None:
            raise UncertainError(f"{target}: {failure}", limit=None)
        limit = _read_limit(response, self._clock.now())
        if failure is not None:
            raise UncertainError(f"{target}: {failure}", limit)
        return _Answer(response=response, target=target, limit=limit)


@dataclass(frozen=True, kw_only=True)
class _Answer:
    """A complete response, with a name for its request that can go into a message."""

    response: httpx.Response = field(repr=False)
    target: str
    limit: LimitHeaders | None

    @property
    def is_nonce_refused(self) -> bool:
        """Whether the server refused only the nonce, and so did nothing."""
        if not 400 <= self.response.status_code < 500:
            return False
        # An OAuth server gives the reason in the body, and a PDS can give it in this header.
        challenge = self.response.headers.get("WWW-Authenticate", "")
        name = _read_error_name(_parse_object(self.response.content))
        return name == _NONCE_ERROR_NAME or f'error="{_NONCE_ERROR_NAME}"' in challenge


def is_token(value: object) -> TypeGuard[str]:
    """Return whether a value is text that can go into a header, such as a token."""
    return isinstance(value, str) and _TOKEN_PATTERN.fullmatch(value) is not None


def is_https_url(url: str) -> bool:
    """Return whether a URL is https with a host and a plain path, and has no query."""
    return _URL_PATTERN.fullmatch(url) is not None


def is_https_origin(url: str) -> bool:
    """Return whether a URL is https with a host, an optional port, and nothing else."""
    return _ORIGIN_PATTERN.fullmatch(url) is not None


def _check_origin(origin: str) -> None:
    if not is_https_origin(origin):
        raise ValueError(f"{origin!r} is not an https address without a path")


def _interpret_response(
    response: httpx.Response, target: str, limit: LimitHeaders | None
) -> XrpcResult:
    """Return the result of a complete response, or raise the error that it proves."""
    status = response.status_code
    body = _parse_object(response.content)
    if status == HTTPStatus.OK:
        if body is None:
            raise UncertainError(f"{target}: HTTP {status} without a JSON object", limit)
        return XrpcResult(body=body, limit=limit)

    name = _read_error_name(body)
    problem = f"{target}: HTTP {status}" + (f" {name}" if name else "")
    if status == HTTPStatus.TOO_MANY_REQUESTS:
        raise RateLimitedError(problem, limit)
    # A 408 is a timeout, although its number is in the range of rejections.
    if status == HTTPStatus.REQUEST_TIMEOUT or not 400 <= status < 500:
        raise UncertainError(problem, limit)
    is_token_refused = (
        status == HTTPStatus.UNAUTHORIZED and "Authorization" in response.request.headers
    )
    if is_token_refused or name in _TOKEN_ERROR_NAMES:
        raise ExpiredTokenError(problem, limit)

    is_read = response.request.method == "GET"
    # A PDS names all its errors, so this response is from something else, such as a proxy.
    if name is None and not is_read:
        raise UncertainError(problem, limit)
    message = body.get("message") if body and is_read else None
    raise RejectedError(
        problem,
        limit,
        status=status,
        name=name,
        message=message if isinstance(message, str) else None,
    )


def _parse_object(content: bytes) -> dict[str, Any] | None:
    """Return the JSON object, or None if the content is anything else.

    The JSON error is dropped, because it holds the content, which can include tokens.
    """
    try:
        value = json.loads(content)
    except (ValueError, RecursionError):
        return None
    return value if isinstance(value, dict) else None


def _read_error_name(body: dict[str, Any] | None) -> str | None:
    name = body.get("error") if body else None
    if isinstance(name, str) and _ERROR_NAME_PATTERN.fullmatch(name):
        return name
    return None


def _read_limit(response: httpx.Response, now: datetime) -> LimitHeaders | None:
    """Read the limit headers, or return None if they are incomplete.

    A 429 always has a limit, because the next request has to wait for something.
    """
    remaining = _parse_whole_number(response.headers.get("RateLimit-Remaining"))
    reset_seconds = _parse_whole_number(response.headers.get("RateLimit-Reset"))
    reset_at = None if reset_seconds is None else datetime.fromtimestamp(reset_seconds, UTC)

    if response.status_code == HTTPStatus.TOO_MANY_REQUESTS:
        retry_at = _parse_retry_time(response.headers.get("Retry-After"), now)
        reported_times = [time for time in (reset_at, retry_at) if time is not None]
        reset_at = max(reported_times, default=now + _DEFAULT_RATE_LIMIT_WAIT)
        return LimitHeaders(remaining=0, reset_at=max(reset_at, now + _MINIMUM_RATE_LIMIT_WAIT))
    if remaining is None or reset_at is None:
        return None
    return LimitHeaders(remaining=remaining, reset_at=reset_at)


def _parse_retry_time(text: str | None, now: datetime) -> datetime | None:
    """Read a Retry-After header, which has a number of seconds or an HTTP date."""
    if text is None:
        return None
    seconds = _parse_whole_number(text)
    if seconds is not None:
        return now + timedelta(seconds=seconds)
    try:
        retry_at = parsedate_to_datetime(text)
    except (ValueError, OverflowError):
        return None
    # Every HTTP date is in UTC, but one of the old formats does not say so.
    return retry_at if retry_at.tzinfo else retry_at.replace(tzinfo=UTC)


def _parse_whole_number(text: str | None) -> int | None:
    if text is None or not _WHOLE_NUMBER_PATTERN.fullmatch(text):
        return None
    return int(text)
