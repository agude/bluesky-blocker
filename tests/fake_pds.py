"""A PDS for tests, which holds one account in memory and answers as the real server does.

A request that the fake does not model raises an ordinary exception. The test then fails,
instead of handling the mistake as an outage.
"""

import json
import re
from base64 import urlsafe_b64encode
from bisect import bisect_left, insort
from collections import defaultdict, deque
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from enum import Enum, auto
from typing import Any

import httpx
from fake_app_view import FakeAppView
from fake_clock import FakeClock

from bluesky_blocker.tid import next_record_key
from bluesky_blocker.xrpc import XrpcClient, XrpcError

BLOCK = "app.bsky.graph.block"
FOLLOW = "app.bsky.graph.follow"

# How long a read takes. The first one of a test takes no time, so that a test can expect it, and
# neither does a write.
_READ_SECONDS = 0.2

_CREATE = "com.atproto.repo.applyWrites#create"
_DELETE = "com.atproto.repo.applyWrites#delete"
_POINTS = {_CREATE: 3, _DELETE: 1}
_MAXIMUM_WRITES = 200
_DEFAULT_PAGE_SIZE = 50
_MAXIMUM_PAGE_SIZE = 100

_ACCESS_TOKEN_LIFETIME = timedelta(hours=2)
_REFRESH_TOKEN_LIFETIME = timedelta(days=90)
_SIGN_INS_PER_FIVE_MINUTES = 30
_SIGN_INS_PER_DAY = 300

_APP_VIEW_PREFIX = "https://public.api.bsky.app/xrpc/app.bsky."
_HANDLE_RESOLVER = "https://public.api.bsky.app/xrpc/com.atproto.identity.resolveHandle"

# Any DID method is valid here, because the server accepts more than the service does.
_DID_PATTERN = re.compile(r"did:[a-z]+:[A-Za-z0-9._:%-]*[A-Za-z0-9._-]")
_TIME_PATTERN = re.compile(
    r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})", re.ASCII
)


class Fault(Enum):
    """What goes wrong with one request. The client learns nothing about the result.

    A held request reaches the server only when the test calls `carry_out_held_request`.
    """

    DROP_REQUEST = auto()
    DROP_RESPONSE = auto()
    HOLD_REQUEST = auto()


@dataclass(frozen=True, kw_only=True)
class ReceivedRequest:
    """One request that a client sent, whatever happened to it."""

    time: datetime
    verb: str
    method: str
    parameters: dict[str, str]
    body: dict[str, Any]
    token: str | None = field(repr=False)


def make_token(claims: object) -> str:
    """Return a JSON Web Token with these claims, and a signature that is not valid."""
    parts = [
        urlsafe_b64encode(json.dumps(part).encode()).decode().rstrip("=")
        for part in ({"typ": "JWT"}, claims)
    ]
    return ".".join([*parts, "synthetic-signature"])


def give_up(error: XrpcError, failure_count: int) -> None:
    """End a listing at its first failed page, instead of waiting to read the page again."""
    raise error


class FakePds:
    """The PDS of one account.

    Tests can change the records directly at any time, as if the user did so in an app. Those
    changes use no points. To act between two requests of one call, set `before_request`. It
    runs before each request is carried out, and a fault that it queues applies to that request.
    """

    origin = "https://pds.example"
    did = "did:plc:owner"

    def __init__(
        self, clock: FakeClock, *, hourly_limit: int = 5_000, daily_limit: int = 35_000
    ) -> None:
        self.requests: list[ReceivedRequest] = []
        self.held_requests: list[ReceivedRequest] = []
        self.before_request: Callable[[ReceivedRequest], None] | None = None
        # Accounts with a valid DID whose block records the server refuses.
        self.refused_subjects: set[str] = set()
        # Change it to refuse every later sign-in with the old password.
        self.app_password = "synthetic-app-password"

        self._clock = clock
        self._collections: defaultdict[str, _Collection] = defaultdict(_Collection)
        # The hour comes first, because the server reports it if both limits are exceeded.
        self._write_windows = (
            _Window(hourly_limit, timedelta(hours=1)),
            _Window(daily_limit, timedelta(hours=24)),
        )
        self._sign_in_windows = (
            _Window(_SIGN_INS_PER_FIVE_MINUTES, timedelta(minutes=5)),
            _Window(_SIGN_INS_PER_DAY, timedelta(hours=24)),
        )
        self._faults: deque[Fault | httpx.Response] = deque()
        self._token_count = 0
        # When each token stops working.
        self._access_tokens: dict[str, datetime] = {}
        self._refresh_tokens: dict[str, datetime] = {}
        self._last_manual_key: str | None = None
        self._has_read = False

    def make_client(self) -> XrpcClient:
        """Return a new client, as after a restart, that is connected to this PDS."""
        return XrpcClient(self._clock, httpx.MockTransport(self._take_time))

    @property
    def blocks(self) -> dict[str, str]:
        """The live block records, as a map from each key to the blocked DID."""
        return {key: value["subject"] for key, value in self.read_records(BLOCK).items()}

    def read_records(self, collection: str) -> dict[str, dict[str, Any]]:
        """Return the live records of a collection by key."""
        return dict(self._collections[collection].records)

    def block(self, did: str) -> str:
        """Block an account as if by hand, and return the key of the new record."""
        return self._add_manual_record(BLOCK, did)

    def follow(self, did: str) -> str:
        """Follow an account as if by hand, and return the key of the new record."""
        return self._add_manual_record(FOLLOW, did)

    def add_record(self, collection: str, key: str, value: dict[str, Any]) -> None:
        """Add a record with a chosen key, which must be new."""
        self._collections[collection].add(key, value)

    def delete_record(self, collection: str, key: str) -> None:
        """Delete a record, which must exist, as if by hand."""
        self._collections[collection].delete(key)

    def fail_next(self, *faults: Fault | httpx.Response) -> None:
        """Queue one fault for each of the next requests.

        A response is sent to the client as it is, and the request is not carried out.
        """
        self._faults.extend(faults)

    def carry_out_held_request(self, index: int = 0) -> httpx.Response:
        """Let a held request arrive now, and return the response that no client receives."""
        return self._carry_out(self.held_requests.pop(index))

    def issue_token(self) -> str:
        """Return a new access token, as a sign-in would."""
        return self._issue_token(self._access_tokens, _ACCESS_TOKEN_LIFETIME)

    def expire_tokens(self) -> None:
        """Refuse every access token issued so far, even if its own expiry time is later."""
        self._access_tokens = dict.fromkeys(self._access_tokens, self._clock.now())

    def expire_refresh_tokens(self) -> None:
        """Refuse every refresh token issued so far, even if its own expiry time is later."""
        self._refresh_tokens = dict.fromkeys(self._refresh_tokens, self._clock.now())

    def _issue_token(self, expiry_times: dict[str, datetime], lifetime: timedelta) -> str:
        self._token_count += 1
        expires_at = self._clock.now() + lifetime
        token = make_token({"jti": str(self._token_count), "exp": int(expires_at.timestamp())})
        expiry_times[token] = expires_at
        return token

    def _add_manual_record(self, collection: str, did: str) -> str:
        now = self._clock.now()
        key = next_record_key(now, self._last_manual_key)
        # The last two characters identify the clock that made the key. The service uses 22, so
        # a record made by hand at the same time never has a key of the service.
        key = f"{key[:-2]}zz"
        self._last_manual_key = key
        created_at = now.isoformat(timespec="milliseconds").replace("+00:00", "Z")
        self.add_record(
            collection, key, {"$type": collection, "subject": did, "createdAt": created_at}
        )
        return key

    def _take_time(self, request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            if self._has_read:
                self._clock.sleep(_READ_SECONDS)
            self._has_read = True
        return self._handle(request)

    def _handle(self, request: httpx.Request) -> httpx.Response:
        received = self._parse_request(request)
        self.requests.append(received)
        if self.before_request is not None:
            self.before_request(received)

        fault = self._faults.popleft() if self._faults else None
        if isinstance(fault, httpx.Response):
            return fault
        if fault is Fault.DROP_REQUEST:
            raise httpx.ConnectError("synthetic failure")
        if fault is Fault.HOLD_REQUEST:
            self.held_requests.append(received)
        else:
            response = self._carry_out(received)
            if fault is None:
                return response
        # The client gives up only after its whole timeout.
        self._clock.sleep(request.extensions["timeout"]["read"])
        raise httpx.ReadTimeout("synthetic timeout")

    def _parse_request(self, request: httpx.Request) -> ReceivedRequest:
        address = str(request.url.copy_with(query=None))
        prefix = f"{self.origin}/xrpc/"
        assert address.startswith(prefix), f"the fake PDS is not at {address}"
        authorization = request.headers.get("Authorization")
        return ReceivedRequest(
            time=self._clock.now(),
            verb=request.method,
            method=address.removeprefix(prefix),
            parameters=dict(request.url.params),
            body=json.loads(request.content) if request.content else {},
            token=authorization.removeprefix("Bearer ") if authorization else None,
        )

    def _carry_out(self, request: ReceivedRequest) -> httpx.Response:
        routes = {
            ("GET", "com.atproto.repo.getRecord"): self._get_record,
            ("GET", "com.atproto.repo.listRecords"): self._list_records,
            ("POST", "com.atproto.repo.applyWrites"): self._apply_writes,
            ("POST", "com.atproto.server.createSession"): self._create_session,
            ("POST", "com.atproto.server.refreshSession"): self._refresh_session,
        }
        return routes[request.verb, request.method](request)

    def _get_record(self, request: ReceivedRequest) -> httpx.Response:
        repo, collection, key = (
            request.parameters[name] for name in ("repo", "collection", "rkey")
        )
        if repo != self.did:
            return _make_error(400, "InvalidRequest", f"Could not find repo: {repo}")
        value = self._collections[collection].records.get(key)
        if value is None:
            uri = self._make_uri(collection, key)
            return _make_error(400, "RecordNotFound", f"Could not locate record: {uri}")
        return httpx.Response(200, json=self._describe_record(collection, key, value))

    def _list_records(self, request: ReceivedRequest) -> httpx.Response:
        unknown = request.parameters.keys() - {"repo", "collection", "limit", "cursor"}
        assert not unknown, f"the fake PDS does not support {unknown}"
        repo, collection = request.parameters["repo"], request.parameters["collection"]
        if repo != self.did:
            return _make_error(400, "InvalidRequest", f"Could not find repo: {repo}")
        limit = int(request.parameters.get("limit", _DEFAULT_PAGE_SIZE))
        if not 1 <= limit <= _MAXIMUM_PAGE_SIZE:
            return _make_error(400, "InvalidRequest", f"limit is {limit}")

        page = self._collections[collection].read_page(limit, request.parameters.get("cursor"))
        body: dict[str, Any] = {
            "records": [self._describe_record(collection, key, value) for key, value in page]
        }
        # The last page with records has a cursor too, so only an empty page ends a listing.
        if page:
            body["cursor"] = page[-1][0]
        return httpx.Response(200, json=body)

    def _apply_writes(self, request: ReceivedRequest) -> httpx.Response:
        """Check the token, then the limits, and then the writes, in the order of the server."""
        refusal = self._refuse_token(request.token, self._access_tokens)
        if refusal is not None:
            return refusal

        writes = request.body["writes"]
        points = sum(_POINTS[write["$type"]] for write in writes)
        headers, is_exceeded = self._use_points(self._write_windows, points)
        if is_exceeded:
            return _make_error(429, "RateLimitExceeded", "Rate Limit Exceeded", headers)

        problem = self._find_problem(request.body["repo"], writes)
        if problem is not None:
            return _make_error(400, "InvalidRequest", problem, headers)
        if not self._write_all_or_nothing(writes):
            return _make_error(500, "InternalServerError", "Internal Server Error", headers)
        results = [self._describe_result(write) for write in writes]
        return httpx.Response(200, headers=headers, json={"results": results})

    def _create_session(self, request: ReceivedRequest) -> httpx.Response:
        """Sign in. A refused sign-in counts toward the limits too."""
        headers, is_exceeded = self._use_points(self._sign_in_windows, 1)
        if is_exceeded:
            return _make_error(429, "RateLimitExceeded", "Rate Limit Exceeded", headers)
        if request.body != {"identifier": self.did, "password": self.app_password}:
            message = "Invalid identifier or password"
            return _make_error(401, "AuthenticationRequired", message, headers)
        return httpx.Response(200, headers=headers, json=self._open_session())

    def _refresh_session(self, request: ReceivedRequest) -> httpx.Response:
        """Exchange a refresh token for new tokens. It works only once."""
        refusal = self._refuse_token(request.token, self._refresh_tokens)
        if refusal is not None:
            return refusal
        assert request.token is not None
        self._refresh_tokens[request.token] = self._clock.now()
        return httpx.Response(200, json=self._open_session())

    def _open_session(self) -> dict[str, str]:
        return {
            "did": self.did,
            "accessJwt": self.issue_token(),
            "refreshJwt": self._issue_token(self._refresh_tokens, _REFRESH_TOKEN_LIFETIME),
        }

    def _refuse_token(
        self, token: str | None, expiry_times: dict[str, datetime]
    ) -> httpx.Response | None:
        """Return the error for a token that does not work, or None if it does."""
        if token is None:
            return _make_error(401, "AuthMissing", "Authentication Required")
        if token not in expiry_times:
            return _make_error(400, "InvalidToken", "Token could not be verified")
        if self._clock.now() >= expiry_times[token]:
            return _make_error(400, "ExpiredToken", "Token has expired")
        return None

    def _use_points(
        self, windows: tuple["_Window", ...], points: int
    ) -> tuple[dict[str, str], bool]:
        """Charge every window. Return the limit headers, and whether a limit is exceeded.

        The headers describe only the window with the fewest points left, as on the server.
        """
        for window in windows:
            window.use(points, self._clock.now())
        tightest = min(windows, key=lambda window: (not window.is_exceeded, window.remaining))
        headers = {
            "RateLimit-Limit": str(tightest.limit),
            "RateLimit-Remaining": str(tightest.remaining),
            # Rounded down, so the window can last up to a second longer than reported.
            "RateLimit-Reset": str(int(tightest.ends_at.timestamp())),
            "RateLimit-Policy": f"{tightest.limit};w={int(tightest.length.total_seconds())}",
        }
        return headers, tightest.is_exceeded

    def _find_problem(self, repo: str, writes: list[dict[str, Any]]) -> str | None:
        """Return why the server refuses to try a batch, or None if it tries."""
        if repo != self.did:
            return f"Could not find repo: {repo}"
        if len(writes) > _MAXIMUM_WRITES:
            return f"Too many writes. Max: {_MAXIMUM_WRITES}"
        for write in writes:
            if write["$type"] == _CREATE and not self._is_valid_record(write):
                return f"Invalid {write['collection']} record"
        return None

    def _is_valid_record(self, write: dict[str, Any]) -> bool:
        value = write["value"]
        # The real server adds a missing $type. The service must not depend on that.
        return (
            value.get("$type") == write["collection"]
            and _DID_PATTERN.fullmatch(value.get("subject", "")) is not None
            and _TIME_PATTERN.fullmatch(value.get("createdAt", "")) is not None
            and value["subject"] not in self.refused_subjects
        )

    def _write_all_or_nothing(self, writes: list[dict[str, Any]]) -> bool:
        """Carry out a batch, or change nothing and return False if any write is impossible."""
        # Whether each record exists after the writes checked so far.
        exists: dict[tuple[str, str], bool] = {}
        for write in writes:
            collection, key = write["collection"], write["rkey"]
            is_create = write["$type"] == _CREATE
            is_present = key in self._collections[collection].records
            if exists.get((collection, key), is_present) == is_create:
                return False
            exists[collection, key] = is_create

        for write in writes:
            if write["$type"] == _CREATE:
                self.add_record(write["collection"], write["rkey"], write["value"])
            else:
                self.delete_record(write["collection"], write["rkey"])
        return True

    def _describe_result(self, write: dict[str, Any]) -> dict[str, str]:
        result = {"$type": f"{write['$type']}Result"}
        if write["$type"] == _CREATE:
            result["uri"] = self._make_uri(write["collection"], write["rkey"])
        return result

    def _describe_record(self, collection: str, key: str, value: dict[str, Any]) -> dict[str, Any]:
        return {"uri": self._make_uri(collection, key), "cid": "synthetic-cid", "value": value}

    def _make_uri(self, collection: str, key: str) -> str:
        return f"at://{self.did}/{collection}/{key}"


class FakeBluesky(FakePds):
    """The PDS, and the public services that lead from the account's handle to it."""

    handle = "owner.example"

    def __init__(self, clock: FakeClock) -> None:
        super().__init__(clock)
        # The account that the handle belongs to, or None if it belongs to nobody.
        self.handle_did: str | None = self.did
        # Other handles, each mapped to its DID, or to None if nobody has the handle.
        self.other_handles: dict[str, str | None] = {}
        # The posts, profiles, and lists that anybody can read.
        self.app_view = FakeAppView()
        self.app_view.read_blocks = lambda owner_did: self.blocks if owner_did == self.did else {}
        self.lookup_times: list[datetime] = []
        # The answers to the next lookups, in place of the right ones.
        self.lookup_answers: deque[httpx.Response] = deque()

    def _handle(self, request: httpx.Request) -> httpx.Response:
        address = str(request.url)
        if address.startswith(self.origin):
            return super()._handle(request)
        if address.startswith(_APP_VIEW_PREFIX):
            handles = {self.handle: self.handle_did, **self.other_handles}
            self.app_view.handles |= {it: did for it, did in handles.items() if did is not None}
            return self.app_view.handle(request)
        self.lookup_times.append(self._clock.now())
        handle_prefix = f"{_HANDLE_RESOLVER}?handle="
        if address == f"https://plc.directory/{self.did}":
            right_answer = self._describe_account()
        elif address.startswith(handle_prefix):
            right_answer = self._resolve_handle(address.removeprefix(handle_prefix))
        else:
            raise AssertionError(f"the fake does not serve {address}")
        return self.lookup_answers.popleft() if self.lookup_answers else right_answer

    def _resolve_handle(self, handle: str) -> httpx.Response:
        did = self.handle_did if handle == self.handle else self.other_handles[handle]
        if did is None:
            return _make_error(400, "InvalidRequest", "Unable to resolve handle")
        return httpx.Response(200, json={"did": did})

    def _describe_account(self) -> httpx.Response:
        service = {
            "id": "#atproto_pds",
            "type": "AtprotoPersonalDataServer",
            "serviceEndpoint": self.origin,
        }
        names = [f"at://{self.handle}"]
        return httpx.Response(
            200, json={"id": self.did, "alsoKnownAs": names, "service": [service]}
        )


class _Collection:
    """The records of one type. The keys are also in a sorted list, so that paging is fast."""

    def __init__(self) -> None:
        self.records: dict[str, dict[str, Any]] = {}
        self._sorted_keys: list[str] = []

    def add(self, key: str, value: dict[str, Any]) -> None:
        assert key not in self.records, f"{key} already exists"
        self.records[key] = value
        insort(self._sorted_keys, key)

    def delete(self, key: str) -> None:
        del self.records[key]
        del self._sorted_keys[bisect_left(self._sorted_keys, key)]

    def read_page(self, limit: int, cursor: str | None) -> list[tuple[str, dict[str, Any]]]:
        """Return the records with the greatest keys below the cursor, newest first."""
        end = len(self._sorted_keys) if cursor is None else bisect_left(self._sorted_keys, cursor)
        keys = self._sorted_keys[max(0, end - limit) : end]
        return [(key, self.records[key]) for key in reversed(keys)]


class _Window:
    """A rate limit that starts at the first request after its previous window ended.

    It does not roll. A request uses its points even if it exceeds the limit.
    """

    def __init__(self, limit: int, length: timedelta) -> None:
        self.limit = limit
        self.length = length
        self.ends_at = datetime.min.replace(tzinfo=UTC)
        self._used_points = 0

    def use(self, points: int, now: datetime) -> None:
        if now >= self.ends_at:
            self.ends_at = now + self.length
            self._used_points = 0
        self._used_points += points

    @property
    def is_exceeded(self) -> bool:
        return self._used_points > self.limit

    @property
    def remaining(self) -> int:
        return max(0, self.limit - self._used_points)


def _make_error(
    status: int, name: str, message: str, headers: dict[str, str] | None = None
) -> httpx.Response:
    return httpx.Response(status, headers=headers, json={"error": name, "message": message})
