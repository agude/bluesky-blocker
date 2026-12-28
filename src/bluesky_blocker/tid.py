"""Record keys in the AT Protocol TID format.

A TID is a 64-bit integer: a 0 bit, 53 bits of microseconds since 1970 in UTC, and a
10-bit clock identifier. It is written as 13 base-32 digits whose alphabet is in ASCII
order, so keys sort as text in the order of their times.
"""

import re
from datetime import datetime

from bluesky_blocker.clock import from_microseconds, to_microseconds

_ALPHABET = "234567abcdefghijklmnopqrstuvwxyz"
_KEY_LENGTH = 13
_BITS_PER_CHARACTER = 5
_TIMESTAMP_BITS = 53
_CLOCK_IDENTIFIER_BITS = 10

# The first character is limited because the top bit of the integer is always 0.
_TID_PATTERN = re.compile(r"[2-7a-j][2-7a-z]{12}")


def next_record_key(now: datetime, last_key: str | None) -> str:
    """Return a key for the current time that sorts after the last key.

    If the clock has not passed the last key, the new key is one microsecond after it.
    The result depends only on the arguments. To continue after a restart, pass the
    greatest key in the ledger. Pass None only if the ledger has no keys.

    Raises ValueError if the last key is not a TID or no later TID exists.
    """
    timestamp = to_microseconds(now)
    if last_key is not None:
        timestamp = max(timestamp, _decode_timestamp(last_key) + 1)
    return _encode_timestamp(timestamp)


def read_key_time(key: str) -> datetime:
    """Return the time in a TID, in UTC.

    Raises ValueError if the key is not a TID.
    """
    return from_microseconds(_decode_timestamp(key))


def _decode_timestamp(key: str) -> int:
    if not _TID_PATTERN.fullmatch(key):
        raise ValueError(f"record key {key!r} is not a TID")
    value = 0
    for character in key:
        value = (value << _BITS_PER_CHARACTER) | _ALPHABET.index(character)
    return value >> _CLOCK_IDENTIFIER_BITS


def _encode_timestamp(timestamp: int) -> str:
    if not 0 <= timestamp < 1 << _TIMESTAMP_BITS:
        raise ValueError(f"time of {timestamp} microseconds since 1970 does not fit in a TID")
    # The clock identifier stays 0. It separates processes that create keys at the same
    # time, and only one worker creates keys for a ledger.
    value = timestamp << _CLOCK_IDENTIFIER_BITS
    characters = []
    for _ in range(_KEY_LENGTH):
        characters.append(_ALPHABET[value % len(_ALPHABET)])
        value //= len(_ALPHABET)
    return "".join(reversed(characters))
