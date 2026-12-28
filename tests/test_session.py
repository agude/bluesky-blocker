"""Tests for signing in, and for the delays between attempts."""

import logging
import traceback
from collections.abc import Callable, Sequence
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from fake_clock import FakeClock
from fake_pds import FakePds, Fault, make_token

from bluesky_blocker.repository import BlockCreate, Repository
from bluesky_blocker.retry import choose_retry_delay
from bluesky_blocker.session import Session, WrongAccountError
from bluesky_blocker.xrpc import (
    ExpiredTokenError,
    RateLimitedError,
    RejectedError,
    UncertainError,
    XrpcError,
)

NOW = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
MINUTE = timedelta(minutes=1)
HOUR = timedelta(hours=1)
DAY = timedelta(hours=24)
ACCESS_TOKEN_LIFETIME = 2 * HOUR

ALICE = "did:plc:alice"
FIRST_KEY = "3bbbbbbbbbbbb"

SIGN_IN = "com.atproto.server.createSession"
REFRESH = "com.atproto.server.refreshSession"


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock(NOW)


@pytest.fixture
def pds(clock: FakeClock) -> FakePds:
    return FakePds(clock)


def open_session(pds: FakePds, clock: FakeClock, app_password: str | None = None) -> Session:
    """Return a session that has not signed in yet, with the right password by default."""
    return Session(
        pds.make_client(),
        clock,
        pds=pds.origin,
        did=pds.did,
        app_password=app_password or pds.app_password,
    )


def read_methods(pds: FakePds) -> list[str]:
    return [request.method for request in pds.requests]


def is_accepted(pds: FakePds, token: str) -> bool:
    """Return whether the server lets a token write."""
    try:
        Repository(pds.make_client(), pds.origin, pds.did).apply_writes([], token)
    except ExpiredTokenError:
        return False
    return True


def test_session_refreshes_before_expiry(pds: FakePds, clock: FakeClock) -> None:
    session = open_session(pds, clock)
    first_token = session.get_access_token()

    clock.time = NOW + ACCESS_TOKEN_LIFETIME / 2
    assert session.get_access_token() == first_token

    clock.time = NOW + ACCESS_TOKEN_LIFETIME - MINUTE
    second_token = session.get_access_token()

    assert read_methods(pds) == [SIGN_IN, REFRESH]
    clock.time = NOW + ACCESS_TOKEN_LIFETIME
    assert not is_accepted(pds, first_token)
    assert is_accepted(pds, second_token)


@pytest.mark.parametrize(
    "break_refresh",
    [
        pytest.param(lambda pds: pds.expire_refresh_tokens(), id="refresh-token-expired"),
        pytest.param(lambda pds: pds.fail_next(httpx.Response(500)), id="server-error"),
        pytest.param(lambda pds: pds.fail_next(Fault.DROP_RESPONSE), id="response-dropped"),
        pytest.param(lambda pds: pds.fail_next(httpx.Response(200, json={})), id="malformed"),
    ],
)
def test_failed_refresh_signs_in_again(
    pds: FakePds, clock: FakeClock, break_refresh: Callable[[FakePds], None]
) -> None:
    session = open_session(pds, clock)
    session.get_access_token()
    clock.time += ACCESS_TOKEN_LIFETIME
    break_refresh(pds)

    token = session.get_access_token()

    assert read_methods(pds) == [SIGN_IN, REFRESH, SIGN_IN]
    assert is_accepted(pds, token)


def count_most_in_window(times: Sequence[datetime], length: timedelta) -> int:
    """Return the most times that fall in any window of this length."""
    return max(sum(start <= time < start + length for time in times) for start in times)


def test_refused_sign_in_backs_off_below_the_daily_limit(pds: FakePds, clock: FakeClock) -> None:
    session = open_session(pds, clock, app_password="synthetic-wrong-password")
    failure_count = 0

    while clock.time < NOW + 2 * DAY:
        # A RateLimitedError here would mean that the fake PDS counted too many sign-ins.
        with pytest.raises(RejectedError, match="AuthenticationRequired"):
            session.get_access_token()
        failure_count += 1
        clock.sleep(choose_retry_delay(failure_count).total_seconds())

    sign_in_times = [request.time for request in pds.requests]
    assert set(read_methods(pds)) == {SIGN_IN}
    assert count_most_in_window(sign_in_times, 5 * MINUTE) <= 30
    assert count_most_in_window(sign_in_times, DAY) <= 300


def test_retry_delay_doubles_from_ten_seconds_to_ten_minutes() -> None:
    delays = [choose_retry_delay(failure_count).total_seconds() for failure_count in range(1, 9)]

    assert delays == [10, 20, 40, 80, 160, 320, 600, 600]
    # An outage has no limit on the number of failures.
    assert choose_retry_delay(100_000) == 10 * MINUTE


def test_refused_token_is_renewed_although_the_clock_shows_time_left(pds: FakePds) -> None:
    # The local clock is behind, so the token never seems to expire.
    session = open_session(pds, FakeClock(NOW - DAY))
    refused_token = session.get_access_token()
    pds.expire_tokens()
    assert session.get_access_token() == refused_token

    session.discard_access_token()
    token = session.get_access_token()

    assert is_accepted(pds, token)
    assert session.get_access_token() == token
    assert read_methods(pds).count(REFRESH) == 1


def test_new_token_is_used_although_it_seems_to_have_expired(pds: FakePds) -> None:
    # The local clock is ahead, so every token seems to have expired.
    session = open_session(pds, FakeClock(NOW + DAY))

    token = session.get_access_token()

    assert read_methods(pds) == [SIGN_IN]
    assert is_accepted(pds, token)


@pytest.mark.parametrize(
    "token",
    [
        "synthetic-opaque-token",
        "synthetic.opaque.token",
        make_token({}),
        make_token([]),
        make_token({"exp": "soon"}),
        make_token({"exp": 10**400}),
        make_token({"exp": float("nan")}),
    ],
)
def test_token_without_a_readable_expiry_is_kept(
    pds: FakePds, clock: FakeClock, token: str
) -> None:
    pds.fail_next(
        httpx.Response(200, json={"did": pds.did, "accessJwt": token, "refreshJwt": "synthetic"})
    )
    session = open_session(pds, clock)
    session.get_access_token()
    clock.time += 365 * DAY

    assert session.get_access_token() == token
    assert read_methods(pds) == [SIGN_IN]


def test_session_survives_an_outage(pds: FakePds, clock: FakeClock) -> None:
    session = open_session(pds, clock)
    session.get_access_token()
    session.discard_access_token()
    pds.fail_next(httpx.Response(503), httpx.Response(503))
    with pytest.raises(UncertainError):
        session.get_access_token()

    token = session.get_access_token()

    # The refresh token still works, so the outage costs only one sign-in.
    assert read_methods(pds) == [SIGN_IN, REFRESH, SIGN_IN, REFRESH]
    assert is_accepted(pds, token)


def test_session_of_another_account_is_refused(pds: FakePds, clock: FakeClock) -> None:
    other_session = {"did": ALICE, "accessJwt": "synthetic", "refreshJwt": "synthetic"}
    session = open_session(pds, clock)

    pds.fail_next(httpx.Response(200, json=other_session))
    with pytest.raises(WrongAccountError):
        session.get_access_token()

    assert is_accepted(pds, session.get_access_token())
    session.discard_access_token()
    pds.fail_next(httpx.Response(200, json=other_session))
    with pytest.raises(WrongAccountError):
        session.get_access_token()


@pytest.mark.parametrize(
    "body",
    [
        {},
        {"did": FakePds.did, "accessJwt": "synthetic"},
        {"did": FakePds.did, "refreshJwt": "synthetic"},
        {"did": FakePds.did, "accessJwt": 7, "refreshJwt": "synthetic"},
    ],
)
def test_response_without_tokens_is_uncertain(
    pds: FakePds, clock: FakeClock, body: dict[str, object]
) -> None:
    pds.fail_next(httpx.Response(200, json=body))

    with pytest.raises(UncertainError):
        open_session(pds, clock).get_access_token()


def test_session_never_shows_its_secrets(
    pds: FakePds, clock: FakeClock, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    session = open_session(pds, clock)
    tokens = [session.get_access_token()]
    session.discard_access_token()
    tokens.append(session.get_access_token())
    session.discard_access_token()
    pds.expire_refresh_tokens()
    password, pds.app_password = pds.app_password, "synthetic-new-password"

    with pytest.raises(XrpcError) as caught:
        session.get_access_token()

    assert "refresh failed" in caplog.text
    # Both refresh tokens were sent, the second one in the last attempt.
    tokens += [request.token for request in pds.requests if request.token is not None]
    visible_text = "".join([*traceback.format_exception(caught.value), repr(session), caplog.text])
    assert len(set(tokens)) == 4
    for secret in (*tokens, password):
        assert secret not in visible_text


# The fake PDS


def test_fake_pds_limits_sign_ins(pds: FakePds, clock: FakeClock) -> None:
    for _ in range(30):
        open_session(pds, clock).get_access_token()

    with pytest.raises(RateLimitedError):
        open_session(pds, clock).get_access_token()

    clock.time += 5 * MINUTE
    open_session(pds, clock).get_access_token()


def test_fake_pds_refresh_token_works_once_and_cannot_write(pds: FakePds, clock: FakeClock) -> None:
    session = open_session(pds, clock)
    session.get_access_token()
    session.discard_access_token()
    session.get_access_token()
    [refresh_token] = [request.token for request in pds.requests if request.method == REFRESH]
    assert refresh_token is not None

    with pytest.raises(ExpiredTokenError, match="ExpiredToken"):
        pds.make_client().call_procedure(pds.origin, REFRESH, token=refresh_token)
    with pytest.raises(ExpiredTokenError, match="InvalidToken"):
        Repository(pds.make_client(), pds.origin, pds.did).apply_writes(
            [BlockCreate(key=FIRST_KEY, subject_did=ALICE, created_at="2026-01-02T03:04:05.000Z")],
            refresh_token,
        )
