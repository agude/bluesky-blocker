"""Decide which accounts a block job must leave out, and why."""

from collections.abc import Set as AbstractSet
from dataclasses import dataclass
from enum import StrEnum


class Exclusion(StrEnum):
    """Why an account is left out. The values are stored in the ledger."""

    DESELECTED = "deselected"
    SELF = "self"
    NOT_FOUND = "not_found"
    FOLLOWING = "following"
    TARGET_AUTHOR = "target_author"
    ALREADY_BLOCKED = "already_blocked"


class Choice(StrEnum):
    """What the user chose for one account. The values are stored in the ledger."""

    SELECTED = "selected"
    DESELECTED = "deselected"


@dataclass(frozen=True, kw_only=True)
class KnownAccounts:
    """The accounts that a job may have to leave out."""

    owner_did: str
    followed_dids: AbstractSet[str]
    target_author_dids: AbstractSet[str]
    blocked_dids: AbstractSet[str]


def find_exclusion(
    did: str | None, choice: Choice | None, known: KnownAccounts
) -> Exclusion | None:
    """Return the first reason to leave an account out, or None to block it.

    The DID is None if the account's handle did not resolve. The choice is None if the
    user made none.

    `already_blocked` must stay last. A revert can hand a shared block to an account with
    that reason, so it must mean that nothing else keeps the account out.
    """
    if choice == Choice.DESELECTED:
        return Exclusion.DESELECTED
    if did == known.owner_did:
        return Exclusion.SELF
    if did is None:
        return Exclusion.NOT_FOUND
    if choice != Choice.SELECTED:
        if did in known.followed_dids:
            return Exclusion.FOLLOWING
        if did in known.target_author_dids:
            return Exclusion.TARGET_AUTHOR
    if did in known.blocked_dids:
        return Exclusion.ALREADY_BLOCKED
    return None
