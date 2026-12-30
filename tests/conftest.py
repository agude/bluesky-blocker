"""Fixtures for several test files."""

from datetime import UTC, datetime

import pytest

from bluesky_blocker.ties import TieReader


@pytest.fixture
def without_ties(monkeypatch: pytest.MonkeyPatch) -> None:
    """Let a waiting worker not read whom the user may know, for tests that count its requests.

    The tests of the ties are in test_ties.py. No tie changes what a worker blocks.
    """
    monkeypatch.setattr(TieReader, "find_next_time", lambda self: datetime.max.replace(tzinfo=UTC))
