"""Tests for preview jobs."""

import sqlite3
from collections.abc import Callable, Iterator, Mapping
from collections.abc import Set as AbstractSet
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import Barrier
from typing import Any

import pytest

from bluesky_blocker.candidates import (
    Account,
    Candidates,
    Post,
    Source,
    SourceKind,
    parse_candidates,
)
from bluesky_blocker.clock import to_microseconds
from bluesky_blocker.collection import parse_page_url
from bluesky_blocker.exclusions import Choice, Exclusion
from bluesky_blocker.jobs import (
    AccountLists,
    ItemFilter,
    JobError,
    JobStateError,
    JobTooLargeError,
    NamedAccount,
    RerunSource,
    UnexpectedCountError,
    UnknownAccountError,
    UnknownJobError,
    apply_new_exclusions,
    cancel_job,
    classify_items,
    find_did,
    find_rerunnable_job_ids,
    finish_cancellation,
    list_items,
    preview_accounts,
    preview_candidates,
    read_action,
    read_deselected_dids,
    read_item_page,
    read_rerun_source,
    resume_job,
    set_choices,
    start_job,
    summarize_job,
)
from bluesky_blocker.ledger import ItemStatus, JobAction, bind_owner, open_ledger, transaction
from bluesky_blocker.reverts import preview_revert

FIXTURE = Path(__file__).resolve().parent / "fixtures" / "candidates-v1.json"
NOW = datetime(2026, 1, 2, 3, 4, 5, 678_901, tzinfo=UTC)
LATER = NOW + timedelta(hours=1)

OWNER = "did:plc:owner"
ALICE = "did:plc:alice"
BOB = "did:plc:bob"
CAROL = "did:plc:carol"
DAVE = "did:web:dave.example"
TARGET = "did:plc:target"

ALICE_POST = "https://bsky.app/profile/did:plc:alice/post/3alicereply"
BOB_POST = "https://bsky.app/profile/did:plc:bob/post/3bobquote"

FIRST_KEY = "3aaaaaaaaaaaa"
SECOND_KEY = "3bbbbbbbbbbbb"

NOBODY: frozenset[str] = frozenset()
UNKNOWN_JOB = 99


def make_lists(
    *, followed: AbstractSet[str] = NOBODY, blocks: Mapping[str, str] | None = None
) -> AccountLists:
    return AccountLists(followed_dids=followed, block_records=blocks or {})


def read_fixture() -> Candidates:
    return parse_candidates(FIXTURE.read_text(encoding="utf-8"))


def preview_dids(
    connection: sqlite3.Connection, *dids: str, lists: AccountLists | None = None
) -> int:
    """Preview a plain list of DIDs, and return the job ID."""
    accounts = [NamedAccount(did=did) for did in dids]
    return preview_accounts(connection, accounts, lists or make_lists(), NOW).job_id


def classify_again(connection: sqlite3.Connection, job_id: int, lists: AccountLists) -> None:
    with transaction(connection):
        classify_items(connection, job_id, lists)


def read_outcomes(connection: sqlite3.Connection, job_id: int) -> dict[str | None, str]:
    """Return the exclusion of each skipped account, and the status of each other account."""
    return {item.did: item.exclusion or item.status for item in list_items(connection, job_id)}


def set_item_status(
    connection: sqlite3.Connection, job_id: int, status: str, key: str | None = None
) -> None:
    """Put every item of a job in a state that only the worker sets, as one batch."""
    batch = connection.execute(
        "INSERT INTO batches (job_id, sent_at, points) VALUES (?, 0, 3)", (job_id,)
    )
    connection.execute(
        "UPDATE items SET status = ?, rkey = ?, exclusion = NULL, batch_id = ? WHERE job_id = ?",
        (status, key, batch.lastrowid, job_id),
    )


def set_job_status(connection: sqlite3.Connection, job_id: int, status: str) -> None:
    """Put a job in a state without the transitions that lead to it."""
    connection.execute(
        "UPDATE jobs SET status = ?, started_at = ? WHERE id = ?",
        (status, None if status == "preview" else 0, job_id),
    )


def read_job(connection: sqlite3.Connection, job_id: int) -> dict[str, Any]:
    cursor = connection.execute("SELECT * FROM jobs WHERE id = ?", (job_id,))
    return dict(zip((name for name, *_ in cursor.description), cursor.fetchone(), strict=True))


def start(
    connection: sqlite3.Connection,
    job_id: int,
    *,
    expected_count: int = 1,
    lists: AccountLists | None = None,
    now: datetime = NOW,
) -> None:
    start_job(connection, job_id, lists or make_lists(), now, expected_count=expected_count)


def cancel(connection: sqlite3.Connection, job_id: int) -> None:
    cancel_job(connection, job_id, LATER)


def resume(connection: sqlite3.Connection, job_id: int, lists: AccountLists | None = None) -> None:
    resume_job(connection, job_id, lists or make_lists())


def fail_items(connection: sqlite3.Connection, *dids: str) -> None:
    """Mark accounts as rejected in every job."""
    connection.executemany(
        """
        UPDATE items SET status = 'failed', rkey = ?, error = 'InvalidRequest'
        WHERE subject_did = ?
        """,
        ((FIRST_KEY, did) for did in dids),
    )


@pytest.fixture
def ledger(tmp_path: Path) -> Iterator[sqlite3.Connection]:
    with closing(open_ledger(tmp_path / "state.db", NOW)) as connection:
        bind_owner(connection, OWNER)
        yield connection


def test_preview_records_every_source(ledger: sqlite3.Connection) -> None:
    # A second job with the same posts and accounts must not share or change the first one's.
    jobs = [preview_candidates(ledger, read_fixture(), make_lists(), NOW).job_id for _ in range(2)]

    for job_id in jobs:
        sources = ledger.execute(
            """
            SELECT items.subject_did, item_sources.kind, posts.url, posts.reason
            FROM item_sources
            JOIN items ON items.id = item_sources.item_id
            JOIN posts ON posts.id = item_sources.post_id
            WHERE items.job_id = ? AND posts.job_id = items.job_id
            """,
            (job_id,),
        ).fetchall()
        assert sorted(sources) == [
            (ALICE, "reply", ALICE_POST, "A synthetic reply to the target post."),
            (BOB, "like", ALICE_POST, "A synthetic reply to the target post."),
            (BOB, "quote", BOB_POST, "A synthetic quote of the target post."),
            (CAROL, "repost", BOB_POST, "A synthetic quote of the target post."),
            (DAVE, "like", ALICE_POST, "A synthetic reply to the target post."),
        ]


def test_choice_survives_reclassification(ledger: sqlite3.Connection) -> None:
    lists = make_lists(followed={ALICE})
    job_id = preview_dids(ledger, ALICE, BOB, lists=lists)
    assert read_outcomes(ledger, job_id) == {ALICE: "following", BOB: "pending"}

    set_choices(ledger, job_id, {ALICE}, Choice.SELECTED)
    set_choices(ledger, job_id, {BOB}, Choice.DESELECTED)
    chosen = {ALICE: "pending", BOB: "deselected"}
    assert read_outcomes(ledger, job_id) == chosen

    for reloaded_lists in (lists, make_lists(), make_lists(followed={ALICE, BOB})):
        classify_again(ledger, job_id, reloaded_lists)
        assert read_outcomes(ledger, job_id) == chosen


@pytest.mark.parametrize(
    ("status", "started_at"),
    [pytest.param("queued", 1, id="started"), pytest.param("cancelled", None, id="cancelled")],
)
def test_choice_is_refused_after_start(
    ledger: sqlite3.Connection, status: str, started_at: int | None
) -> None:
    job_id = preview_dids(ledger, ALICE)
    ledger.execute("UPDATE jobs SET status = ?, started_at = ?", (status, started_at))

    with pytest.raises(JobStateError, match=status):
        set_choices(ledger, job_id, {ALICE}, Choice.DESELECTED)

    assert read_outcomes(ledger, job_id) == {ALICE: "pending"}


def preview_named(connection: sqlite3.Connection, *accounts: NamedAccount) -> int:
    """Preview accounts that have handles, and return the job ID."""
    return preview_accounts(connection, accounts, make_lists(), NOW).job_id


def test_find_did_matches_a_handle_in_another_case(ledger: sqlite3.Connection) -> None:
    job_id = preview_named(ledger, NamedAccount(did=ALICE, handle="alice.example"))

    assert find_did(ledger, job_id, "Alice.Example") == ALICE


def test_find_did_reports_a_handle_that_the_job_does_not_have(ledger: sqlite3.Connection) -> None:
    job_id = preview_named(ledger, NamedAccount(did=ALICE, handle="alice.example"))

    with pytest.raises(UnknownAccountError, match=r"nobody\.example"):
        find_did(ledger, job_id, "nobody.example")


def test_find_did_reports_a_handle_that_did_not_resolve(ledger: sqlite3.Connection) -> None:
    job_id = preview_named(ledger, NamedAccount(handle="nobody.example"))

    with pytest.raises(UnknownAccountError) as error_info:
        find_did(ledger, job_id, "nobody.example")
    assert str(error_info.value) == "nobody.example did not resolve to an account"


def test_find_did_refuses_two_accounts_with_one_handle(ledger: sqlite3.Connection) -> None:
    job_id = preview_named(
        ledger,
        NamedAccount(did=ALICE, handle="shared.example"),
        NamedAccount(did=BOB, handle="shared.example"),
    )

    with pytest.raises(JobError) as error_info:
        find_did(ledger, job_id, "shared.example")
    assert not isinstance(error_info.value, UnknownAccountError)
    assert str(error_info.value) == (
        f"job {job_id} has two accounts with the handle shared.example. Use the DID instead"
    )


def test_find_did_reports_an_unknown_job(ledger: sqlite3.Connection) -> None:
    with pytest.raises(UnknownJobError, match=str(UNKNOWN_JOB)):
        find_did(ledger, UNKNOWN_JOB, "alice.example")


def test_read_action_tells_a_block_job_from_a_revert(ledger: sqlite3.Connection) -> None:
    block_job = preview_dids(ledger, ALICE)
    start_job(ledger, block_job, make_lists(), NOW, expected_count=1)
    cancel_job(ledger, block_job, NOW)
    revert_job = preview_revert(ledger, block_job, make_lists(), NOW, listing_began_at=NOW).job_id

    assert read_action(ledger, block_job) == JobAction.BLOCK
    assert read_action(ledger, revert_job) == JobAction.REVERT


def test_read_action_reports_an_unknown_job(ledger: sqlite3.Connection) -> None:
    with pytest.raises(UnknownJobError, match=str(UNKNOWN_JOB)):
        read_action(ledger, UNKNOWN_JOB)


def test_choice_reports_an_unknown_job_or_account(ledger: sqlite3.Connection) -> None:
    job_id = preview_dids(ledger, ALICE)
    preview_dids(ledger, BOB)

    with pytest.raises(UnknownJobError, match=str(UNKNOWN_JOB)):
        set_choices(ledger, UNKNOWN_JOB, {ALICE}, Choice.SELECTED)
    with pytest.raises(UnknownAccountError, match=BOB):
        set_choices(ledger, job_id, {BOB}, Choice.SELECTED)


def test_selecting_does_not_override_self_or_already_blocked(ledger: sqlite3.Connection) -> None:
    job_id = preview_dids(ledger, OWNER, ALICE, lists=make_lists(blocks={FIRST_KEY: ALICE}))

    for did in (OWNER, ALICE):
        set_choices(ledger, job_id, {did}, Choice.SELECTED)

    assert read_outcomes(ledger, job_id) == {OWNER: "self", ALICE: "already_blocked"}


@pytest.mark.parametrize("first_choice", [Choice.SELECTED, Choice.DESELECTED])
def test_choice_that_is_taken_back_leaves_no_trace(
    ledger: sqlite3.Connection, first_choice: Choice
) -> None:
    """Otherwise, a followed account would stay in the job after two clicks."""
    fixture = read_fixture()
    candidates = Candidates(
        rule=fixture.rule,
        target_author_dids=frozenset({ALICE}),
        posts=fixture.posts,
        accounts=fixture.accounts,
    )
    lists = make_lists(followed={BOB}, blocks={FIRST_KEY: CAROL})
    job_id = preview_candidates(ledger, candidates, lists, NOW).job_id
    before = list_items(ledger, job_id)
    assert read_outcomes(ledger, job_id) == {
        ALICE: "target_author",
        BOB: "following",
        CAROL: "already_blocked",
        DAVE: "pending",
    }
    everybody = {ALICE, BOB, CAROL, DAVE}

    changed = set_choices(ledger, job_id, everybody, first_choice)
    assert changed.accounts_to_block == (3 if first_choice == Choice.SELECTED else 0)
    summary = set_choices(ledger, job_id, everybody, None)

    assert summary.accounts_to_block == 1
    assert list_items(ledger, job_id) == before


def test_choice_for_many_accounts_is_made_for_all_or_none(ledger: sqlite3.Connection) -> None:
    job_id = preview_dids(ledger, ALICE, BOB, CAROL)
    other_job = preview_dids(ledger, ALICE, DAVE)

    with pytest.raises(UnknownAccountError, match=DAVE):
        set_choices(ledger, job_id, {ALICE, DAVE}, Choice.DESELECTED)
    assert read_outcomes(ledger, job_id) == {ALICE: "pending", BOB: "pending", CAROL: "pending"}

    summary = set_choices(ledger, job_id, {ALICE, CAROL}, Choice.DESELECTED)

    assert (summary.job_id, summary.accounts_to_block) == (job_id, 1)
    assert summary.excluded[Exclusion.DESELECTED] == 2
    assert read_outcomes(ledger, other_job) == {ALICE: "pending", DAVE: "pending"}
    start(ledger, job_id, expected_count=1)


def test_choice_is_refused_for_a_revert(ledger: sqlite3.Connection) -> None:
    block_job = preview_dids(ledger, ALICE)
    start(ledger, block_job)
    cancel(ledger, block_job)
    revert_job = preview_revert(ledger, block_job, make_lists(), NOW, listing_began_at=NOW).job_id

    with pytest.raises(JobError, match="revert"):
        set_choices(ledger, revert_job, set(), Choice.DESELECTED)


def test_accounts_are_read_in_pages(ledger: sqlite3.Connection) -> None:
    dids = [f"did:web:account-{n}.example" for n in range(5)]
    job_id = preview_dids(ledger, *dids)
    preview_dids(ledger, *dids)

    pending = ItemFilter(status=ItemStatus.PENDING)
    pages: list[list[str | None]] = []
    cursor = 0
    while True:
        page = read_item_page(ledger, job_id, pending, cursor=cursor, limit=2)
        pages.append([item.did for item in page.items])
        # An account that leaves the list must not shift the ones after it.
        set_choices(ledger, job_id, {dids[0]}, Choice.DESELECTED)
        if page.next_cursor is None:
            break
        cursor = page.next_cursor

    assert pages == [dids[0:2], dids[2:4], dids[4:]]
    assert read_item_page(ledger, job_id, pending, limit=4).next_cursor is None
    assert read_item_page(ledger, job_id, pending, limit=3).next_cursor is not None
    with pytest.raises(ValueError, match="at least 1"):
        read_item_page(ledger, job_id, pending, limit=0)


def test_accounts_are_read_by_status_reason_or_follow(ledger: sqlite3.Connection) -> None:
    lists = make_lists(followed={ALICE, BOB}, blocks={FIRST_KEY: CAROL})
    job_id = preview_dids(ledger, ALICE, BOB, CAROL, DAVE, lists=lists)
    set_choices(ledger, job_id, {ALICE}, Choice.SELECTED)

    def read(item_filter: ItemFilter) -> list[str | None]:
        return [item.did for item in read_item_page(ledger, job_id, item_filter).items]

    assert read(ItemFilter(status=ItemStatus.PENDING)) == [ALICE, DAVE]
    assert read(ItemFilter(exclusion=Exclusion.ALREADY_BLOCKED)) == [CAROL]
    assert read(ItemFilter(is_followed=True)) == [ALICE, BOB]
    assert read(ItemFilter(is_followed=True, status=ItemStatus.SKIPPED)) == [BOB]
    assert read(ItemFilter(is_followed=False)) == [CAROL, DAVE]


def test_accounts_are_classified_again_in_both_directions(ledger: sqlite3.Connection) -> None:
    job_id = preview_dids(ledger, ALICE, BOB, lists=make_lists(blocks={FIRST_KEY: ALICE}))
    assert read_outcomes(ledger, job_id) == {ALICE: "already_blocked", BOB: "pending"}

    classify_again(ledger, job_id, make_lists(followed={BOB}))

    assert read_outcomes(ledger, job_id) == {ALICE: "pending", BOB: "following"}


def test_target_author_stays_excluded_after_an_unfollow(ledger: sqlite3.Connection) -> None:
    fixture = read_fixture()
    candidates = Candidates(
        rule=fixture.rule,
        target_author_dids=frozenset({ALICE}),
        posts=fixture.posts,
        accounts=fixture.accounts,
    )
    job_id = preview_candidates(ledger, candidates, make_lists(followed={ALICE}), NOW).job_id
    assert read_outcomes(ledger, job_id)[ALICE] == "following"

    classify_again(ledger, job_id, make_lists())

    assert read_outcomes(ledger, job_id)[ALICE] == "target_author"


def test_applied_item_counts_as_blocked_when_the_listing_misses_it(
    ledger: sqlite3.Connection,
) -> None:
    earlier_job = preview_dids(ledger, ALICE)
    set_item_status(ledger, earlier_job, "applied", FIRST_KEY)

    job_id = preview_dids(ledger, ALICE, BOB)

    assert read_outcomes(ledger, job_id) == {ALICE: "already_blocked", BOB: "pending"}


@pytest.mark.parametrize(
    ("blocks", "expected"),
    [
        pytest.param({FIRST_KEY: ALICE}, "pending", id="only-the-reverted-record"),
        pytest.param(
            {FIRST_KEY: ALICE, SECOND_KEY: ALICE}, "already_blocked", id="another-record-too"
        ),
    ],
)
def test_listed_record_of_a_reverted_item_does_not_count_as_blocked(
    ledger: sqlite3.Connection, blocks: dict[str, str], expected: str
) -> None:
    earlier_job = preview_dids(ledger, ALICE)
    set_item_status(ledger, earlier_job, "reverted", FIRST_KEY)

    job_id = preview_dids(ledger, ALICE, lists=make_lists(blocks=blocks))

    assert read_outcomes(ledger, job_id) == {ALICE: expected}


@pytest.mark.parametrize("status", ["in_flight", "applied", "failed", "reverted"])
def test_classifying_leaves_sent_items_unchanged(ledger: sqlite3.Connection, status: str) -> None:
    job_id = preview_dids(ledger, ALICE)
    set_item_status(ledger, job_id, status, FIRST_KEY)

    classify_again(ledger, job_id, make_lists(followed={ALICE}, blocks={SECOND_KEY: ALICE}))

    assert read_outcomes(ledger, job_id) == {ALICE: status}


def test_classifying_one_job_leaves_others_unchanged(ledger: sqlite3.Connection) -> None:
    other_job = preview_dids(ledger, ALICE)
    job_id = preview_dids(ledger, ALICE)

    classify_again(ledger, job_id, make_lists(followed={ALICE}))

    assert read_outcomes(ledger, other_job) == {ALICE: "pending"}


def exclude_again(connection: sqlite3.Connection, lists: AccountLists) -> None:
    with transaction(connection):
        apply_new_exclusions(connection, lists, listing_began_at=NOW)


@pytest.mark.parametrize("status", ["queued", "running", "cancelling", "cancelled", "failed"])
def test_pending_items_of_a_started_job_are_excluded(
    ledger: sqlite3.Connection, status: str
) -> None:
    jobs = [preview_dids(ledger, ALICE, BOB, CAROL) for _ in range(2)]
    for job_id in jobs:
        set_job_status(ledger, job_id, status)

    exclude_again(ledger, make_lists(followed={ALICE}, blocks={FIRST_KEY: BOB}))

    for job_id in jobs:
        assert read_outcomes(ledger, job_id) == {
            ALICE: "following",
            BOB: "already_blocked",
            CAROL: "pending",
        }


@pytest.mark.parametrize("status", ["running", "cancelled", "completed"])
def test_blocked_account_that_is_followed_later_no_longer_waits_for_its_block(
    ledger: sqlite3.Connection, status: str
) -> None:
    # A revert hands a shared block to an item that is already_blocked, but never to others.
    blocks = {FIRST_KEY: ALICE, SECOND_KEY: BOB}
    job_id = preview_dids(ledger, ALICE, BOB, lists=make_lists(blocks=blocks))
    set_job_status(ledger, job_id, status)

    exclude_again(ledger, make_lists(followed={ALICE}, blocks=blocks))

    assert read_outcomes(ledger, job_id) == {ALICE: "following", BOB: "already_blocked"}


@pytest.mark.parametrize("status", ["running", "failed", "completed"])
def test_excluding_leaves_failed_items_unchanged(ledger: sqlite3.Connection, status: str) -> None:
    # The blocked account does change, so the job is not passed over.
    blocks = {SECOND_KEY: BOB}
    job_id = preview_dids(ledger, ALICE, BOB, lists=make_lists(blocks=blocks))
    fail_items(ledger, ALICE)
    set_job_status(ledger, job_id, status)
    failed_items = "SELECT * FROM items WHERE status = 'failed'"
    saved_items = ledger.execute(failed_items).fetchall()

    exclude_again(ledger, make_lists(followed={ALICE, BOB}, blocks=blocks))

    assert read_outcomes(ledger, job_id) == {ALICE: "failed", BOB: "following"}
    assert ledger.execute(failed_items).fetchall() == saved_items


def test_followed_account_that_is_unfollowed_later_stays_excluded(
    ledger: sqlite3.Connection,
) -> None:
    blocks = {FIRST_KEY: ALICE}
    job_id = preview_dids(ledger, ALICE, lists=make_lists(followed={ALICE}, blocks=blocks))
    set_job_status(ledger, job_id, "completed")

    exclude_again(ledger, make_lists(blocks=blocks))

    assert read_outcomes(ledger, job_id) == {ALICE: "following"}


def test_items_of_a_job_that_never_started_are_not_excluded(ledger: sqlite3.Connection) -> None:
    preview_job = preview_dids(ledger, ALICE)
    cancelled_job = preview_dids(ledger, ALICE)
    cancel(ledger, cancelled_job)

    exclude_again(ledger, make_lists(followed={ALICE}))

    assert read_outcomes(ledger, preview_job) == {ALICE: "pending"}
    assert read_outcomes(ledger, cancelled_job) == {ALICE: "pending"}


def test_excluding_never_returns_an_item_to_pending(ledger: sqlite3.Connection) -> None:
    lists = make_lists(followed={ALICE}, blocks={FIRST_KEY: BOB})
    job_id = preview_dids(ledger, ALICE, BOB, CAROL, lists=lists)
    set_job_status(ledger, job_id, "running")

    exclude_again(ledger, make_lists())

    assert read_outcomes(ledger, job_id) == {
        ALICE: "following",
        BOB: "already_blocked",
        CAROL: "pending",
    }


def test_excluding_keeps_a_selected_account(ledger: sqlite3.Connection) -> None:
    lists = make_lists(followed={ALICE})
    job_id = preview_dids(ledger, ALICE, lists=lists)
    set_choices(ledger, job_id, {ALICE}, Choice.SELECTED)
    start(ledger, job_id, lists=lists)

    exclude_again(ledger, lists)

    assert read_outcomes(ledger, job_id) == {ALICE: "pending"}


def test_unresolved_handle_is_listed_as_not_found(ledger: sqlite3.Connection) -> None:
    accounts = [
        NamedAccount(did=ALICE, handle="alice.example"),
        NamedAccount(handle="gone.example"),
        NamedAccount(handle="missing.test"),
    ]
    job_id = preview_accounts(ledger, accounts, make_lists(), NOW).job_id

    missing = list_items(ledger, job_id, Exclusion.NOT_FOUND)

    assert [(item.did, item.handle) for item in missing] == [
        (None, "gone.example"),
        (None, "missing.test"),
    ]
    assert len(list_items(ledger, job_id)) == len(accounts)


def test_summary_counts_accounts_by_outcome(ledger: sqlite3.Connection) -> None:
    lists = make_lists(followed={ALICE, BOB}, blocks={FIRST_KEY: CAROL})
    dids = [OWNER, ALICE, BOB, CAROL, DAVE, TARGET]
    accounts = [*(NamedAccount(did=did) for did in dids), NamedAccount(handle="gone.example")]

    summary = preview_accounts(ledger, accounts, lists, NOW)

    assert summary.accounts_to_block == 2
    assert summary.excluded == {
        "deselected": 0,
        "self": 1,
        "not_found": 1,
        "following": 2,
        "target_author": 0,
        "already_blocked": 1,
    }


def test_summary_lists_followed_accounts_that_were_selected(ledger: sqlite3.Connection) -> None:
    followed = {ALICE, BOB, TARGET}
    job_id = preview_dids(ledger, ALICE, BOB, CAROL, lists=make_lists(followed=followed))
    set_choices(ledger, job_id, {ALICE}, Choice.SELECTED)

    summary = summarize_job(ledger, job_id)

    assert [(item.did, item.status) for item in summary.followed] == [
        (ALICE, "pending"),
        (BOB, "skipped"),
    ]
    assert summary.accounts_to_block == 2


def test_included_followed_accounts_stay_in_the_job(ledger: sqlite3.Connection) -> None:
    followed = make_lists(followed={ALICE})
    accounts = [NamedAccount(did=ALICE), NamedAccount(did=BOB)]
    summary = preview_accounts(ledger, accounts, followed, NOW, include_followed=True)
    assert summary.accounts_to_block == 2
    assert [item.did for item in summary.followed] == [ALICE]

    start(ledger, summary.job_id, expected_count=2, lists=followed)
    exclude_again(ledger, followed)
    assert read_outcomes(ledger, summary.job_id) == {ALICE: "pending", BOB: "pending"}

    cancel(ledger, summary.job_id)
    resume(ledger, summary.job_id, followed)
    assert read_outcomes(ledger, summary.job_id) == {ALICE: "pending", BOB: "pending"}


def test_including_followed_accounts_does_not_cover_later_follows(
    ledger: sqlite3.Connection,
) -> None:
    accounts = [NamedAccount(did=ALICE), NamedAccount(did=BOB)]
    job_id = preview_accounts(
        ledger, accounts, make_lists(followed={ALICE}), NOW, include_followed=True
    ).job_id

    classify_again(ledger, job_id, make_lists(followed={ALICE, BOB}))

    assert read_outcomes(ledger, job_id) == {ALICE: "pending", BOB: "following"}


def test_including_followed_accounts_overrides_no_other_reason(
    ledger: sqlite3.Connection,
) -> None:
    fixture = read_fixture()
    candidates = Candidates(
        rule=fixture.rule,
        target_author_dids=frozenset({ALICE}),
        posts=fixture.posts,
        accounts=fixture.accounts,
    )
    lists = make_lists(followed={ALICE, BOB, CAROL}, blocks={FIRST_KEY: BOB})

    summary = preview_candidates(ledger, candidates, lists, NOW, include_followed=True)

    assert read_outcomes(ledger, summary.job_id) == {
        ALICE: "following",
        BOB: "already_blocked",
        CAROL: "pending",
        DAVE: "pending",
    }


def test_including_followed_accounts_leaves_other_jobs_alone(ledger: sqlite3.Connection) -> None:
    followed = make_lists(followed={ALICE})
    earlier_job = preview_dids(ledger, ALICE, lists=followed)

    preview_accounts(ledger, [NamedAccount(did=ALICE)], followed, NOW, include_followed=True)
    classify_again(ledger, earlier_job, followed)

    assert read_outcomes(ledger, earlier_job) == {ALICE: "following"}


def test_listing_an_unknown_job_is_an_error(ledger: sqlite3.Connection) -> None:
    with pytest.raises(UnknownJobError, match=str(UNKNOWN_JOB)):
        list_items(ledger, UNKNOWN_JOB)


def test_list_with_a_repeated_account_leaves_no_job(ledger: sqlite3.Connection) -> None:
    with pytest.raises(sqlite3.IntegrityError):
        preview_dids(ledger, ALICE, BOB, ALICE)

    assert ledger.execute("SELECT count(*) FROM jobs").fetchone() == (0,)


def test_preview_without_a_known_owner_leaves_no_job(tmp_path: Path) -> None:
    # Without the owner's DID, a file that names the owner would not be caught.
    with closing(open_ledger(tmp_path / "unowned.db", NOW)) as connection:
        with pytest.raises(RuntimeError, match="bind_owner"):
            preview_candidates(connection, read_fixture(), make_lists(), NOW)

        assert connection.execute("SELECT count(*) FROM jobs").fetchone() == (0,)


def test_start_refuses_an_unexpected_count(ledger: sqlite3.Connection) -> None:
    job_id = preview_dids(ledger, ALICE, BOB, CAROL)
    saved_job = read_job(ledger, job_id)

    with pytest.raises(UnexpectedCountError, match=r"\b2\b.*\b3\b") as raised:
        start(ledger, job_id, expected_count=3, lists=make_lists(followed={BOB}))

    assert (raised.value.expected_count, raised.value.actual_count) == (3, 2)

    assert read_job(ledger, job_id) == saved_job
    assert read_outcomes(ledger, job_id) == {
        ALICE: "pending",
        BOB: "following",
        CAROL: "pending",
    }


def test_job_above_the_maximum_stays_a_preview(ledger: sqlite3.Connection) -> None:
    job_id = preview_dids(ledger, ALICE, BOB, CAROL)

    with pytest.raises(JobTooLargeError) as raised:
        start_job(ledger, job_id, make_lists(), NOW, expected_count=3, maximum_count=2)

    assert (raised.value.actual_count, raised.value.maximum_count) == (3, 2)
    assert read_job(ledger, job_id)["status"] == "preview"
    start_job(ledger, job_id, make_lists(), NOW, expected_count=3, maximum_count=3)
    assert read_job(ledger, job_id)["status"] == "queued"


def test_job_above_the_maximum_starts_only_with_permission(ledger: sqlite3.Connection) -> None:
    job_id = preview_dids(ledger, ALICE, BOB, CAROL)

    with pytest.raises(UnexpectedCountError):
        start_job(
            ledger, job_id, make_lists(), NOW, expected_count=2, maximum_count=2, allow_large=True
        )
    start_job(
        ledger, job_id, make_lists(), NOW, expected_count=3, maximum_count=2, allow_large=True
    )

    job = read_job(ledger, job_id)
    assert (job["status"], job["allows_large"]) == ("queued", 1)


def test_jobs_started_at_the_same_time_get_different_created_at_values(
    ledger: sqlite3.Connection,
) -> None:
    jobs = [preview_dids(ledger, ALICE) for _ in range(3)]

    for job_id in jobs:
        start(ledger, job_id)

    assert [read_job(ledger, job_id)["record_created_at"] for job_id in jobs] == [
        "2026-01-02T03:04:05.678Z",
        "2026-01-02T03:04:05.679Z",
        "2026-01-02T03:04:05.680Z",
    ]


def test_start_returns_stale_already_blocked_items_to_pending(ledger: sqlite3.Connection) -> None:
    job_id = preview_dids(ledger, ALICE, lists=make_lists(blocks={FIRST_KEY: ALICE}))
    assert read_outcomes(ledger, job_id) == {ALICE: "already_blocked"}

    start(ledger, job_id, expected_count=1)

    assert read_outcomes(ledger, job_id) == {ALICE: "pending"}


def test_job_with_nothing_to_block_can_start(ledger: sqlite3.Connection) -> None:
    followed = make_lists(followed={ALICE})
    job_id = preview_dids(ledger, ALICE, lists=followed)

    start(ledger, job_id, expected_count=0, lists=followed, now=LATER)

    job = read_job(ledger, job_id)
    assert job["status"] == "queued"
    assert job["started_at"] == to_microseconds(LATER)


def test_job_started_twice_at_once_starts_only_once(
    ledger: sqlite3.Connection, tmp_path: Path
) -> None:
    start_times = [NOW, LATER]
    barrier = Barrier(len(start_times))

    def start_together(job_id: int, now: datetime) -> datetime | None:
        """Return the start time, or None if the job had already started."""
        with closing(open_ledger(tmp_path / "state.db", NOW)) as connection:
            barrier.wait()
            try:
                start(connection, job_id, now=now)
            except JobStateError:
                return None
            return now

    with ThreadPoolExecutor(len(start_times)) as executor:
        for _ in range(20):
            job_id = preview_dids(ledger, ALICE)
            results = executor.map(start_together, [job_id] * len(start_times), start_times)
            successful_starts = [now for now in results if now is not None]
            assert len(successful_starts) == 1
            assert read_job(ledger, job_id)["started_at"] == to_microseconds(successful_starts[0])


def test_cancelled_preview_has_no_start_time(ledger: sqlite3.Connection) -> None:
    job_id = preview_dids(ledger, ALICE)

    assert cancel_job(ledger, job_id, LATER) == "cancelled"

    job = read_job(ledger, job_id)
    assert job["status"] == "cancelled"
    assert job["started_at"] is None
    assert job["finished_at"] == to_microseconds(LATER)


def test_cancel_waits_for_in_flight_batch_before_marking_cancelled(
    ledger: sqlite3.Connection,
) -> None:
    job_id = preview_dids(ledger, ALICE)
    set_job_status(ledger, job_id, "running")
    set_item_status(ledger, job_id, "in_flight", FIRST_KEY)

    assert cancel_job(ledger, job_id, NOW) == "cancelling"
    # A batch can settle in parts, so the job may still have items in flight.
    finish_cancellation(ledger, job_id, NOW)
    job = read_job(ledger, job_id)
    assert (job["status"], job["finished_at"]) == ("cancelling", None)

    set_item_status(ledger, job_id, "applied", FIRST_KEY)
    finish_cancellation(ledger, job_id, LATER)
    job = read_job(ledger, job_id)
    assert (job["status"], job["finished_at"]) == ("cancelled", to_microseconds(LATER))


@pytest.mark.parametrize("status", ["queued", "running"])
def test_started_job_without_items_in_flight_is_cancelled_at_once(
    ledger: sqlite3.Connection, status: str
) -> None:
    job_id = preview_dids(ledger, ALICE)
    set_job_status(ledger, job_id, status)
    other_job = preview_dids(ledger, BOB)
    set_item_status(ledger, other_job, "in_flight", FIRST_KEY)

    assert cancel_job(ledger, job_id, LATER) == "cancelled"

    assert read_job(ledger, job_id)["finished_at"] == to_microseconds(LATER)
    assert read_outcomes(ledger, job_id) == {ALICE: "pending"}


def test_finishing_a_cancellation_changes_no_other_job(ledger: sqlite3.Connection) -> None:
    running_job = preview_dids(ledger, ALICE)
    set_job_status(ledger, running_job, "running")
    cancelling_job = preview_dids(ledger, ALICE)
    set_job_status(ledger, cancelling_job, "cancelling")
    saved_jobs = [read_job(ledger, job_id) for job_id in (running_job, cancelling_job)]

    finish_cancellation(ledger, running_job, LATER)

    assert [read_job(ledger, job_id) for job_id in (running_job, cancelling_job)] == saved_jobs


@pytest.mark.parametrize("status", ["cancelled", "failed"])
def test_resumed_job_is_queued_with_its_original_times(
    ledger: sqlite3.Connection, status: str
) -> None:
    job_id = preview_dids(ledger, ALICE)
    start(ledger, job_id)
    started_job = read_job(ledger, job_id)
    ledger.execute("UPDATE jobs SET status = ?, finished_at = 1, error = 'rejected'", (status,))

    resume(ledger, job_id)

    assert started_job["status"] == "queued"
    assert read_job(ledger, job_id) == started_job


def test_resume_returns_only_the_failed_items_of_the_job(ledger: sqlite3.Connection) -> None:
    jobs = [preview_dids(ledger, ALICE, BOB, CAROL, DAVE) for _ in range(2)]
    for job_id in jobs:
        set_item_status(ledger, job_id, "failed", FIRST_KEY)
        ledger.execute("UPDATE items SET error = 'InvalidRequest' WHERE job_id = ?", (job_id,))
        for did, status in ((BOB, "applied"), (CAROL, "reverted")):
            ledger.execute(
                "UPDATE items SET status = ?, error = NULL WHERE job_id = ? AND subject_did = ?",
                (status, job_id, did),
            )
        set_job_status(ledger, job_id, "failed")
    resumed_job, other_job = jobs

    resume(ledger, resumed_job)

    unchanged = {BOB: "applied", CAROL: "reverted"}
    assert read_outcomes(ledger, resumed_job) == {ALICE: "pending", DAVE: "pending"} | unchanged
    assert read_outcomes(ledger, other_job) == {ALICE: "failed", DAVE: "failed"} | unchanged
    rows = ledger.execute(
        "SELECT rkey, batch_id, error FROM items WHERE status = 'pending'"
    ).fetchall()
    assert rows == [(None, None, None)] * 2


def test_resume_leaves_out_accounts_that_were_followed_or_blocked_since(
    ledger: sqlite3.Connection,
) -> None:
    dids = [ALICE, BOB, CAROL, DAVE, TARGET]
    # The last account is no longer followed, but it was left out when the user confirmed.
    job_id = preview_dids(ledger, *dids, lists=make_lists(followed={TARGET}))
    start(ledger, job_id, expected_count=4, lists=make_lists(followed={TARGET}))
    cancel(ledger, job_id)
    fail_items(ledger, ALICE, BOB)
    other_job = preview_dids(ledger, CAROL)

    resume(ledger, job_id, make_lists(followed={ALICE, CAROL}, blocks={FIRST_KEY: BOB}))

    assert read_job(ledger, job_id)["status"] == "queued"
    assert read_outcomes(ledger, job_id) == {
        ALICE: "following",
        BOB: "already_blocked",
        CAROL: "following",
        DAVE: "pending",
        TARGET: "following",
    }
    assert ledger.execute("SELECT DISTINCT error FROM items").fetchall() == [(None,)]
    assert read_outcomes(ledger, other_job) == {CAROL: "pending"}


def test_interrupted_resume_changes_nothing(ledger: sqlite3.Connection) -> None:
    job_id = preview_dids(ledger, ALICE, BOB)
    start(ledger, job_id, expected_count=2)
    cancel(ledger, job_id)
    fail_items(ledger, ALICE)
    # The follow is applied after the failed item has returned to pending.
    ledger.execute(
        """
        CREATE TRIGGER fail BEFORE UPDATE ON items WHEN NEW.exclusion = 'following'
        BEGIN SELECT raise(ABORT, 'synthetic failure'); END
        """
    )

    with pytest.raises(sqlite3.IntegrityError, match="synthetic failure"):
        resume(ledger, job_id, make_lists(followed={BOB}))

    assert read_job(ledger, job_id)["status"] == "cancelled"
    assert read_outcomes(ledger, job_id) == {ALICE: "failed", BOB: "pending"}


def test_resume_refuses_a_job_that_never_started(ledger: sqlite3.Connection) -> None:
    job_id = preview_dids(ledger, ALICE)
    cancel(ledger, job_id)
    cancelled_job = read_job(ledger, job_id)

    with pytest.raises(JobStateError, match="cancelled before it started"):
        resume(ledger, job_id)

    assert read_job(ledger, job_id) == cancelled_job


@pytest.mark.parametrize(
    ("command", "status"),
    [
        *((start, status) for status in ("queued", "running", "cancelling")),
        *((start, status) for status in ("cancelled", "completed", "failed")),
        *((cancel, status) for status in ("cancelling", "cancelled", "completed", "failed")),
        *((resume, status) for status in ("preview", "queued", "running")),
        *((resume, status) for status in ("cancelling", "completed")),
    ],
)
def test_command_in_the_wrong_state_changes_nothing(
    ledger: sqlite3.Connection, command: Callable[[sqlite3.Connection, int], None], status: str
) -> None:
    # Classifying again would return this account to pending.
    job_id = preview_dids(ledger, ALICE, lists=make_lists(followed={ALICE}))
    set_job_status(ledger, job_id, status)
    saved_job = read_job(ledger, job_id)

    with pytest.raises(JobStateError, match=f"is {status}"):
        command(ledger, job_id)

    assert read_job(ledger, job_id) == saved_job
    assert read_outcomes(ledger, job_id) == {ALICE: "following"}


@pytest.mark.parametrize("command", [start, cancel, resume])
def test_command_on_an_unknown_job_is_refused(
    ledger: sqlite3.Connection, command: Callable[[sqlite3.Connection, int], None]
) -> None:
    with pytest.raises(UnknownJobError, match=str(UNKNOWN_JOB)):
        command(ledger, UNKNOWN_JOB)


@pytest.mark.parametrize(
    ("command", "status"),
    [pytest.param(start, "preview", id="start"), pytest.param(resume, "failed", id="resume")],
)
def test_revert_job_is_refused(
    ledger: sqlite3.Connection, command: Callable[[sqlite3.Connection, int], None], status: str
) -> None:
    revert_job = preview_dids(ledger, ALICE)
    target_job = preview_dids(ledger, ALICE)
    ledger.execute(
        "UPDATE jobs SET action = 'revert', reverts_job_id = ? WHERE id = ?",
        (target_job, revert_job),
    )
    set_job_status(ledger, revert_job, status)
    saved_job = read_job(ledger, revert_job)

    with pytest.raises(JobError, match="revert"):
        command(ledger, revert_job)

    assert read_job(ledger, revert_job) == saved_job


def test_read_rerun_source_recovers_zero_count_kinds_from_collect_rule(
    ledger: sqlite3.Connection,
) -> None:
    post_url = f"https://bsky.app/profile/{TARGET}/post/{FIRST_KEY}"
    candidates = Candidates(
        rule=f"author, likers, and reposters of {post_url}",
        target_author_dids=NOBODY,
        posts=(Post(url=post_url, reason="collected"),),
        accounts=(
            Account(
                did=ALICE,
                handle="alice.example",
                sources=(Source(kind=SourceKind.LIKE, post_url=post_url),),
            ),
        ),
    )
    job_id = preview_candidates(ledger, candidates, make_lists(), NOW).job_id

    assert find_rerunnable_job_ids(ledger) == {job_id}
    assert read_rerun_source(ledger, job_id) == RerunSource(
        page=parse_page_url(post_url),
        kinds=frozenset({SourceKind.AUTHOR, SourceKind.LIKE, SourceKind.REPOST}),
    )


def test_read_deselected_dids_returns_only_manual_exclusions(ledger: sqlite3.Connection) -> None:
    job_id = preview_dids(ledger, ALICE, BOB, CAROL, lists=make_lists(followed={BOB}))
    set_choices(ledger, job_id, {ALICE}, Choice.DESELECTED)
    set_choices(ledger, job_id, {BOB}, Choice.SELECTED)

    assert read_deselected_dids(ledger, job_id) == frozenset({ALICE})


def test_non_rerunnable_jobs_are_refused(ledger: sqlite3.Connection) -> None:
    plain_job = preview_dids(ledger, ALICE)
    post_a = f"https://bsky.app/profile/{TARGET}/post/{FIRST_KEY}"
    post_b = f"https://bsky.app/profile/{TARGET}/post/{SECOND_KEY}"
    reply_only = Candidates(
        rule="replies only",
        target_author_dids=NOBODY,
        posts=(Post(url=ALICE_POST, reason="reply"),),
        accounts=(
            Account(
                did=ALICE,
                handle="alice.example",
                sources=(Source(kind=SourceKind.REPLY, post_url=ALICE_POST),),
            ),
        ),
    )
    multi_post = Candidates(
        rule=f"likers of {post_a}",
        target_author_dids=NOBODY,
        posts=(Post(url=post_a, reason="a"), Post(url=post_b, reason="b")),
        accounts=(
            Account(
                did=ALICE,
                handle="alice.example",
                sources=(Source(kind=SourceKind.LIKE, post_url=post_a),),
            ),
        ),
    )
    with_target = Candidates(
        rule=f"likers of {post_a}",
        target_author_dids=frozenset({TARGET}),
        posts=(Post(url=post_a, reason="a"),),
        accounts=(
            Account(
                did=TARGET,
                handle="target.example",
                sources=(Source(kind=SourceKind.LIKE, post_url=post_a),),
            ),
        ),
    )
    reply_job = preview_candidates(ledger, reply_only, make_lists(), NOW).job_id
    multi_job = preview_candidates(ledger, multi_post, make_lists(), NOW).job_id
    target_job = preview_candidates(ledger, with_target, make_lists(), NOW).job_id
    start_job(ledger, plain_job, make_lists(), NOW, expected_count=1)
    cancel_job(ledger, plain_job, NOW)
    revert_job = preview_revert(ledger, plain_job, make_lists(), NOW, listing_began_at=NOW).job_id

    assert find_rerunnable_job_ids(ledger) == set()
    with pytest.raises(UnknownJobError, match=str(UNKNOWN_JOB)):
        read_rerun_source(ledger, UNKNOWN_JOB)
    for refused in (plain_job, reply_job, multi_job, target_job):
        with pytest.raises(JobError, match="single-page collection"):
            read_rerun_source(ledger, refused)
    with pytest.raises(JobError, match="revert"):
        read_rerun_source(ledger, revert_job)
