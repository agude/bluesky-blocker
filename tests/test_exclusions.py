"""Tests for classifying excluded accounts."""

from collections.abc import Set as AbstractSet
from itertools import product

import pytest

from bluesky_blocker.exclusions import Choice, KnownAccounts, find_exclusion

OWNER = "did:plc:owner"
ALICE = "did:plc:alice"
NOBODY: frozenset[str] = frozenset()


def make_known_accounts(
    *,
    followed: AbstractSet[str] = NOBODY,
    target_authors: AbstractSet[str] = NOBODY,
    blocked: AbstractSet[str] = NOBODY,
) -> KnownAccounts:
    return KnownAccounts(
        owner_did=OWNER,
        followed_dids=followed,
        target_author_dids=target_authors,
        blocked_dids=blocked,
    )


def test_followed_account_is_never_blocked_without_override() -> None:
    known = make_known_accounts(followed={ALICE})

    assert find_exclusion(ALICE, None, known) == "following"
    assert find_exclusion(ALICE, Choice.SELECTED, known) is None


@pytest.mark.parametrize(
    ("did", "blocked", "expected"),
    [
        pytest.param(OWNER, NOBODY, "self", id="self"),
        pytest.param(ALICE, {ALICE}, "already_blocked", id="already-blocked"),
        pytest.param(None, NOBODY, "not_found", id="not-found"),
    ],
)
def test_override_does_not_apply_to_self_or_already_blocked(
    did: str | None, blocked: AbstractSet[str], expected: str
) -> None:
    known = make_known_accounts(blocked=blocked)

    assert find_exclusion(did, Choice.SELECTED, known) == expected


def test_already_blocked_is_the_last_reason() -> None:
    order = ["deselected", "self", "not_found", "following", "target_author", "already_blocked"]
    dids = [ALICE, OWNER, None]
    choices = [None, Choice.SELECTED, Choice.DESELECTED]
    everybody = {ALICE, OWNER}

    for did, choice, followed, target_authors, blocked in product(
        dids, choices, [NOBODY, everybody], [NOBODY, everybody], [NOBODY, everybody]
    ):
        is_overridden = choice == "selected"
        applies = {
            "deselected": choice == "deselected",
            "self": did == OWNER,
            "not_found": did is None,
            "following": did in followed and not is_overridden,
            "target_author": did in target_authors and not is_overridden,
            "already_blocked": did in blocked,
        }
        expected = next((reason for reason in order if applies[reason]), None)
        known = make_known_accounts(
            followed=followed, target_authors=target_authors, blocked=blocked
        )

        assert find_exclusion(did, choice, known) == expected, (did, choice, known)
