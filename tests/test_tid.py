"""Tests for generating record keys."""

import re
from datetime import UTC, datetime, timedelta
from itertools import pairwise

import pytest
from hypothesis import given
from hypothesis import strategies as st

from bluesky_blocker.tid import next_record_key, read_key_time

NOW = datetime(2026, 1, 2, 3, 4, 5, 678_901, tzinfo=UTC)
MICROSECOND = timedelta(microseconds=1)

# From the AT Protocol TID specification. The first character is limited because
# the top bit of the 64-bit value is always 0.
TID_PATTERN = re.compile(r"[234567abcdefghij][234567abcdefghijklmnopqrstuvwxyz]{12}")
TID_DIGITS_TO_BASE_32 = str.maketrans(
    "234567abcdefghijklmnopqrstuvwxyz", "0123456789abcdefghijklmnopqrstuv"
)
LARGEST_TID = "jzzzzzzzzzzzz"

# Small offsets make the clock repeat or go back by less than one batch of keys.
# Large ones move it by up to about 30 years.
clock_readings = st.builds(
    lambda offset: NOW + offset * MICROSECOND,
    st.integers(-3, 3) | st.integers(-(10**15), 10**15),
)


def read_timestamp(key: str) -> datetime:
    """Decode the time in a key without using the code under test."""
    value = int(key.translate(TID_DIGITS_TO_BASE_32), 32)
    return datetime(1970, 1, 1, tzinfo=UTC) + (value >> 10) * MICROSECOND


@given(readings=st.lists(clock_readings, min_size=2))
def test_keys_sort_in_creation_order(readings: list[datetime]) -> None:
    keys = [next_record_key(readings[0], None)]
    for now in readings[1:]:
        keys.append(next_record_key(now, keys[-1]))

    assert all(earlier < later for earlier, later in pairwise(keys))


@pytest.mark.parametrize(
    "clock_change",
    [
        pytest.param(timedelta(0), id="repeats"),
        pytest.param(-MICROSECOND, id="one-microsecond-back"),
        pytest.param(timedelta(days=-365), id="one-year-back"),
    ],
)
def test_key_follows_the_last_key_when_the_clock_goes_back(clock_change: timedelta) -> None:
    last_key = next_record_key(NOW, None)

    key = next_record_key(NOW + clock_change, last_key)

    assert key > last_key


def test_key_holds_the_current_time_when_the_clock_has_passed_the_last_key() -> None:
    last_key = next_record_key(NOW, None)
    later = NOW + timedelta(hours=1)

    assert read_timestamp(next_record_key(later, last_key)) == later


def test_key_follows_a_last_key_from_another_generator() -> None:
    # The largest key for its microsecond, because its clock identifier is all ones.
    last_key = next_record_key(NOW, None)[:-2] + "zz"

    assert next_record_key(NOW, last_key) > last_key


@pytest.mark.parametrize(
    "now",
    [pytest.param(NOW, id="recent"), pytest.param(datetime(1970, 1, 1, tzinfo=UTC), id="epoch")],
)
def test_key_matches_the_tid_format(now: datetime) -> None:
    key = next_record_key(now, None)

    assert TID_PATTERN.fullmatch(key)
    assert read_timestamp(key) == now


@pytest.mark.parametrize(
    "last_key",
    [
        pytest.param("", id="empty"),
        pytest.param("self", id="too-short"),
        pytest.param("3jzfcijpj2z21", id="invalid-character"),
        pytest.param("zzzzzzzzzzzzz", id="more-than-64-bits"),
    ],
)
def test_last_key_that_is_not_a_tid_is_rejected(last_key: str) -> None:
    with pytest.raises(ValueError, match="not a TID"):
        next_record_key(NOW, last_key)


def test_time_that_does_not_fit_in_a_tid_is_rejected() -> None:
    with pytest.raises(ValueError, match="does not fit"):
        next_record_key(NOW, LARGEST_TID)


@pytest.mark.parametrize(
    "now",
    [
        pytest.param(NOW, id="recent"),
        pytest.param(datetime(1970, 1, 1, tzinfo=UTC), id="epoch"),
        pytest.param(datetime(2100, 1, 1, tzinfo=UTC), id="far-future"),
    ],
)
def test_read_key_time_is_the_inverse_of_next_record_key(now: datetime) -> None:
    assert read_key_time(next_record_key(now, None)) == now


def test_read_key_time_of_a_key_after_the_last_is_one_microsecond_later() -> None:
    last_key = next_record_key(NOW, None)

    assert read_key_time(next_record_key(NOW, last_key)) == NOW + MICROSECOND


@pytest.mark.parametrize(
    "key",
    [
        pytest.param("", id="empty"),
        pytest.param("self", id="too-short"),
        pytest.param("3jzfcijpj2z21", id="invalid-character"),
        pytest.param("zzzzzzzzzzzzz", id="more-than-64-bits"),
    ],
)
def test_read_key_time_refuses_a_key_that_is_not_a_tid(key: str) -> None:
    with pytest.raises(ValueError, match="not a TID"):
        read_key_time(key)
