"""Tests for the names of the errors that a caller can fix."""

from datetime import UTC, datetime
from itertools import combinations

from bluesky_blocker.errors import USER_ERRORS, make_error_document
from bluesky_blocker.limits import LimitHeaders
from bluesky_blocker.xrpc import RateLimitedError, UncertainError

RESET_AT = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)


def test_no_error_is_hidden_by_its_base_class() -> None:
    assert not [
        (earlier, later)
        for earlier, later in combinations(USER_ERRORS, 2)
        if issubclass(later, earlier)
    ]


def test_rate_limit_says_when_to_try_again() -> None:
    error = RateLimitedError("refused", LimitHeaders(remaining=0, reset_at=RESET_AT))

    assert make_error_document(error) == {
        "name": "rate_limited",
        "message": "refused",
        "retry_at": "2026-01-02T03:04:05+00:00",
    }


def test_subclass_without_a_name_uses_the_name_of_its_base_class() -> None:
    assert make_error_document(UncertainError("lost", None))["name"] == "bluesky_unavailable"
