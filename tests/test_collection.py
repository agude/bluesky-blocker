"""Tests for collecting the accounts that a page of bsky.app leads to."""

from datetime import UTC, datetime

import httpx
import pytest
from fake_app_view import FOLLOWERS, LIKES, LIST, POSTS, REPOSTS, RESOLVE, FakeAppView, make_post
from fake_clock import FakeClock

from bluesky_blocker.candidates import CandidatesError, SourceKind
from bluesky_blocker.collection import (
    CollectedAccount,
    CollectedPage,
    Page,
    PageNotFoundError,
    PageType,
    TooManyAccountsError,
    collect_accounts,
    describe_accounts,
    describe_post_collection,
    parse_description,
    parse_page_url,
)
from bluesky_blocker.errors import make_error_document
from bluesky_blocker.repository import MAXIMUM_PAGE_FAILURES
from bluesky_blocker.xrpc import UncertainError, XrpcClient, XrpcError

NOW = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)

AUTHOR = "did:plc:author"
ALICE = "did:plc:alice"
BOB = "did:plc:bob"
CAROL = "did:plc:carol"

POST_URL = f"https://bsky.app/profile/{AUTHOR}/post/3aaaaaaaaaaaa"
POST_URI = f"at://{AUTHOR}/app.bsky.feed.post/3aaaaaaaaaaaa"
PROFILE_URL = f"https://bsky.app/profile/{AUTHOR}"
LIST_URL = f"https://bsky.app/profile/{AUTHOR}/lists/3bbbbbbbbbbbb"
LIST_URI = f"at://{AUTHOR}/app.bsky.graph.list/3bbbbbbbbbbbb"

PEOPLE = {ALICE: "alice.example", BOB: "bob.example"}


@pytest.fixture
def api() -> FakeAppView:
    fake = FakeAppView()
    fake.handles["author.example"] = AUTHOR
    return fake


def make_people(count: int) -> dict[str, str]:
    return {f"did:web:account-{n}.example": f"account-{n}.example" for n in range(count)}


def collect(
    api: FakeAppView,
    url: str,
    *kinds: SourceKind,
    maximum_count: int = 1_000,
    failures: list[int] | None = None,
    counts: list[int] | None = None,
) -> CollectedPage:
    """Collect the accounts of a page, and note each wait and each count."""
    clock = FakeClock(NOW)
    waits: list[int] = [] if failures is None else failures

    def wait_to_retry(error: XrpcError, failure_count: int) -> None:
        waits.append(failure_count)

    return collect_accounts(
        XrpcClient(clock, httpx.MockTransport(api.handle)),
        parse_page_url(url),
        kinds,
        maximum_count=maximum_count,
        wait_to_retry=wait_to_retry,
        on_read=None if counts is None else counts.append,
    )


def dids_of(collected: CollectedPage) -> list[str]:
    return [account.did for account in collected.accounts]


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        (POST_URL, Page(type=PageType.POST, account=AUTHOR, key="3aaaaaaaaaaaa")),
        (LIST_URL, Page(type=PageType.LIST, account=AUTHOR, key="3bbbbbbbbbbbb")),
        (PROFILE_URL, Page(type=PageType.PROFILE, account=AUTHOR)),
        (
            "https://bsky.app/profile/Author.Example",
            Page(type=PageType.PROFILE, account="author.example"),
        ),
    ],
)
@pytest.mark.parametrize("addition", ["", "/", "?ref_src=embed", "#top", "/?a=b#c"])
def test_url_leads_to_its_page(url: str, expected: Page, addition: str) -> None:
    assert parse_page_url(f" {url}{addition}\n") == expected


@pytest.mark.parametrize(
    "text",
    [
        "",
        "author.example",
        "http://bsky.app/profile/author.example",
        "https://bsky.app.example/profile/author.example",
        "https://bsky.app@evil.example/profile/author.example",
        "https://bsky.app/",
        "https://bsky.app/profile/",
        "https://bsky.app/profile/not a handle",
        "https://bsky.app/profile/did:key:abc",
        "https://bsky.app/profile/author.example/post/",
        "https://bsky.app/profile/author.example/post/a/b",
        "https://bsky.app/profile/author.example/post/a%2Fb",
        "https://bsky.app/profile/author.example/feed/3aaaaaaaaaaaa",
        f"{POST_URL} {POST_URL}",
    ],
)
def test_other_text_is_refused(text: str) -> None:
    with pytest.raises(CandidatesError, match="not the address of a post, a profile, or a list"):
        parse_page_url(text)


@pytest.mark.parametrize("url", [POST_URL, PROFILE_URL, LIST_URL])
def test_page_gives_its_url_without_additions(url: str) -> None:
    assert parse_page_url(f"{url}/?ref_src=embed").url == url


def test_likers_and_reposters_of_a_post_are_collected_once_each(api: FakeAppView) -> None:
    api.likers[POST_URI] = PEOPLE
    api.reposters[POST_URI] = {BOB: "bob.example", CAROL: "carol.example"}

    collected = collect(api, POST_URL, SourceKind.REPOST, SourceKind.LIKE)

    like, repost = SourceKind.LIKE, SourceKind.REPOST
    assert collected.accounts == (
        CollectedAccount(did=ALICE, handle="alice.example", kinds=frozenset({like})),
        CollectedAccount(did=BOB, handle="bob.example", kinds=frozenset({like, repost})),
        CollectedAccount(did=CAROL, handle="carol.example", kinds=frozenset({repost})),
    )


def test_only_the_chosen_kind_is_read(api: FakeAppView) -> None:
    api.likers[POST_URI] = PEOPLE
    api.reposters[POST_URI] = {CAROL: "carol.example"}

    assert dids_of(collect(api, POST_URL, SourceKind.REPOST)) == [CAROL]
    assert [method for method, _ in api.requests] == [POSTS, REPOSTS]


def test_author_comes_first_and_only_when_asked_for(api: FakeAppView) -> None:
    api.likers[POST_URI] = PEOPLE | {AUTHOR: "author.example"}
    api.posts[POST_URI] = make_post(AUTHOR, "author.example", "Hello")
    author, like = SourceKind.AUTHOR, SourceKind.LIKE

    with_author = collect(api, POST_URL, author, like)
    only_author = collect(api, POST_URL, author)

    assert dids_of(with_author) == [AUTHOR, ALICE, BOB]
    assert with_author.accounts[0].kinds == {author, like}
    assert only_author.accounts == (
        CollectedAccount(did=AUTHOR, handle="author.example", kinds=frozenset({author})),
    )
    without_author = collect(api, POST_URL, like)
    assert dids_of(without_author) == [ALICE, BOB, AUTHOR]
    assert without_author.accounts[-1].kinds == {like}
    api.likers[POST_URI] = PEOPLE
    assert dids_of(collect(api, POST_URL, like)) == [ALICE, BOB]


def test_words_of_the_post_are_collected(api: FakeAppView) -> None:
    api.likers[POST_URI] = PEOPLE
    unknown_form = collect(api, POST_URL, SourceKind.LIKE, SourceKind.AUTHOR)
    api.posts[POST_URI] = make_post(AUTHOR, "author.example", "Hello")

    collected = collect(api, POST_URL, SourceKind.LIKE)

    assert collected.post is not None
    assert collected.post.text == "Hello"
    # Its people still count, and so does its author, who is in the address.
    assert unknown_form.post is None
    assert dids_of(unknown_form) == [AUTHOR, ALICE, BOB]


@pytest.mark.parametrize(
    ("kinds", "expected"),
    [
        ([SourceKind.LIKE], "likers"),
        ([SourceKind.REPOST, SourceKind.AUTHOR], "author and reposters"),
        (
            [SourceKind.LIKE, SourceKind.REPOST, SourceKind.AUTHOR],
            "author, likers, and reposters",
        ),
    ],
)
def test_description_names_the_accounts(kinds: list[SourceKind], expected: str) -> None:
    assert describe_accounts(parse_page_url(POST_URL), kinds) == f"{expected} of {POST_URL}"


def test_followers_of_a_profile_are_collected(api: FakeAppView) -> None:
    api.followers[AUTHOR] = PEOPLE

    collected = collect(api, PROFILE_URL, SourceKind.FOLLOWER)

    assert dids_of(collected) == [ALICE, BOB]
    assert {account.kinds for account in collected.accounts} == {frozenset({SourceKind.FOLLOWER})}


def test_members_of_a_list_are_collected(api: FakeAppView) -> None:
    api.members[LIST_URI] = PEOPLE

    collected = collect(api, LIST_URL, SourceKind.MEMBER)

    assert dids_of(collected) == [ALICE, BOB]


def test_handle_in_the_url_is_replaced_by_the_did(api: FakeAppView) -> None:
    api.likers[POST_URI] = PEOPLE

    url = POST_URL.replace(AUTHOR, "author.example")
    collected = collect(api, url, SourceKind.LIKE)

    # The API refuses a handle in the URI of a post.
    assert dids_of(collected) == [ALICE, BOB]
    assert collected.page.url == POST_URL


@pytest.mark.parametrize(
    ("url", "kinds"),
    [
        (POST_URL, []),
        (POST_URL, [SourceKind.LIKE, SourceKind.FOLLOWER]),
        (PROFILE_URL, [SourceKind.LIKE]),
        (LIST_URL, [SourceKind.FOLLOWER]),
    ],
)
def test_kind_that_the_page_lacks_is_refused(
    api: FakeAppView, url: str, kinds: list[SourceKind]
) -> None:
    with pytest.raises(CandidatesError, match="needs a choice of its"):
        collect(api, url, *kinds)
    assert api.requests == []


@pytest.mark.parametrize(
    ("url", "kind"),
    [
        (POST_URL, SourceKind.LIKE),
        (POST_URL, SourceKind.REPOST),
        (PROFILE_URL, SourceKind.FOLLOWER),
        (LIST_URL, SourceKind.MEMBER),
        ("https://bsky.app/profile/nobody.example", SourceKind.FOLLOWER),
    ],
)
def test_page_that_is_gone_is_an_error_at_once(
    api: FakeAppView, url: str, kind: SourceKind
) -> None:
    waits: list[int] = []
    with pytest.raises(PageNotFoundError) as error_info:
        collect(api, url, kind, failures=waits)
    assert waits == []
    assert make_error_document(error_info.value)["name"] == "page_not_found"


def test_page_can_lead_to_nobody(api: FakeAppView) -> None:
    api.likers[POST_URI] = {}

    assert collect(api, POST_URL, SourceKind.LIKE, SourceKind.REPOST).accounts == ()


def test_list_of_many_parts_is_read_to_its_end(api: FakeAppView) -> None:
    people = make_people(301)
    api.likers[POST_URI] = people
    # The second part is empty, and the third one is short.
    api.hidden_dids = set(list(people)[100:210])
    counts: list[int] = []

    collected = collect(api, POST_URL, SourceKind.LIKE, counts=counts)

    assert dids_of(collected) == [did for did in people if did not in api.hidden_dids]
    assert counts == [100, 100, 190, 191]


def test_account_that_moves_to_a_later_part_is_collected_once(api: FakeAppView) -> None:
    people = make_people(150)
    api.likers[POST_URI] = people

    def like_again(method: str) -> None:
        if [name for name, _ in api.requests] == [POSTS, LIKES, LIKES]:
            # Newer likes push the last accounts of the first part into the second one.
            api.likers[POST_URI] = {ALICE: "alice.example", BOB: "bob.example", **people}

    api.before_request = like_again

    assert dids_of(collect(api, POST_URL, SourceKind.LIKE)) == list(people)


def test_limit_counts_each_account_once(api: FakeAppView) -> None:
    people = make_people(3)
    api.likers[POST_URI] = people
    api.reposters[POST_URI] = people

    collected = collect(api, POST_URL, SourceKind.LIKE, SourceKind.REPOST, maximum_count=3)

    assert len(collected.accounts) == 3


def test_reading_stops_above_the_limit(api: FakeAppView) -> None:
    api.followers[AUTHOR] = make_people(1_000)

    with pytest.raises(TooManyAccountsError) as error_info:
        collect(api, PROFILE_URL, SourceKind.FOLLOWER, maximum_count=199)

    assert [method for method, _ in api.requests] == [FOLLOWERS, FOLLOWERS]
    assert make_error_document(error_info.value) == {
        "name": "too_many_accounts",
        "message": "the page leads to more than 199 accounts",
        "maximum_count": 199,
    }


def test_limit_includes_every_kind(api: FakeAppView) -> None:
    api.likers[POST_URI] = PEOPLE
    api.reposters[POST_URI] = {CAROL: "carol.example"}

    with pytest.raises(TooManyAccountsError):
        collect(api, POST_URL, SourceKind.LIKE, SourceKind.REPOST, maximum_count=2)


def test_failed_part_is_read_again(api: FakeAppView) -> None:
    people = make_people(150)
    api.members[LIST_URI] = people
    failed = False

    def fail_second_part(method: str) -> None:
        nonlocal failed
        if len(api.requests) == 2 and not failed:
            failed = True
            api.answers.extend([httpx.Response(502), httpx.Response(200, json={})])

    api.before_request = fail_second_part
    waits: list[int] = []

    collected = collect(api, LIST_URL, SourceKind.MEMBER, failures=waits)

    assert dids_of(collected) == list(people)
    assert waits == [1, 2]
    cursors = [parameters.get("cursor") for method, parameters in api.requests if method == LIST]
    assert cursors == [None, "100", "100", "100"]


def test_outage_ends_the_collection_after_several_failures(api: FakeAppView) -> None:
    api.answers.extend([httpx.Response(503)] * MAXIMUM_PAGE_FAILURES)
    waits: list[int] = []

    with pytest.raises(XrpcError, match=r"HTTP 503"):
        collect(api, POST_URL, SourceKind.LIKE, failures=waits)
    assert len(waits) == MAXIMUM_PAGE_FAILURES - 1


def test_repeated_cursor_does_not_repeat_the_reading_forever(api: FakeAppView) -> None:
    def answer(method: str) -> None:
        # The cursors go 1, 2, 1, 2, and so on.
        cursor = str(len(api.requests) % 2 + 1)
        entry = {"did": ALICE, "handle": "alice.example"}
        api.answers.append(httpx.Response(200, json={"followers": [entry], "cursor": cursor}))

    api.before_request = answer

    with pytest.raises(UncertainError, match="leads back to an earlier part"):
        collect(api, PROFILE_URL, SourceKind.FOLLOWER)
    assert len(api.requests) <= 2 + MAXIMUM_PAGE_FAILURES


@pytest.mark.parametrize("cursor", [None, ""])
def test_missing_or_empty_cursor_ends_the_reading(api: FakeAppView, cursor: str | None) -> None:
    entry = {"did": ALICE, "handle": "alice.example"}
    api.answers.append(httpx.Response(200, json={"followers": [entry], "cursor": cursor}))

    assert dids_of(collect(api, PROFILE_URL, SourceKind.FOLLOWER)) == [ALICE]


@pytest.mark.parametrize("handle", ["handle.invalid", "", None, "a\x1b[2Jb.example"])
def test_account_without_a_valid_handle_is_kept(api: FakeAppView, handle: str | None) -> None:
    entry = {"did": ALICE, "handle": handle}
    api.answers.append(httpx.Response(200, json={"followers": [entry]}))

    (account,) = collect(api, PROFILE_URL, SourceKind.FOLLOWER).accounts
    assert (account.did, account.handle) == (ALICE, None)


@pytest.mark.parametrize(
    "body",
    [
        {},
        {"likes": {}},
        {"likes": [{"did": ALICE}]},
        {"likes": [{"actor": {"did": "did:key:abc"}}]},
        {"likes": ["text"]},
        {"likes": [], "cursor": 7},
    ],
)
def test_malformed_answer_never_looks_like_an_empty_list(
    api: FakeAppView, body: dict[str, object]
) -> None:
    api.likers[POST_URI] = {}

    def answer_likes(method: str) -> None:
        if method == LIKES:
            api.answers.append(httpx.Response(200, json=body))

    api.before_request = answer_likes

    with pytest.raises(UncertainError, match=LIKES):
        collect(api, POST_URL, SourceKind.LIKE)


def test_malformed_answer_does_not_look_like_a_deleted_post(api: FakeAppView) -> None:
    api.answers.extend([httpx.Response(200, json={})] * MAXIMUM_PAGE_FAILURES)

    with pytest.raises(UncertainError, match=POSTS):
        collect(api, POST_URL, SourceKind.LIKE)


def test_other_refusal_does_not_look_like_a_missing_page(api: FakeAppView) -> None:
    refusal = httpx.Response(400, json={"error": "InvalidRequest", "message": "Error: limit"})
    api.answers.extend([refusal] * MAXIMUM_PAGE_FAILURES)

    with pytest.raises(XrpcError, match=r"HTTP 400 InvalidRequest"):
        collect(api, PROFILE_URL, SourceKind.FOLLOWER)


def test_unknown_handle_is_looked_up_once(api: FakeAppView) -> None:
    with pytest.raises(PageNotFoundError, match=r"nobody has the handle nobody\.example"):
        collect(api, "https://bsky.app/profile/nobody.example/post/3a", SourceKind.LIKE)
    assert [method for method, _ in api.requests] == [RESOLVE]


@pytest.mark.parametrize(
    ("url", "kinds"),
    [
        (POST_URL, frozenset({SourceKind.AUTHOR})),
        (POST_URL, frozenset({SourceKind.LIKE})),
        (POST_URL, frozenset({SourceKind.REPOST})),
        (POST_URL, frozenset({SourceKind.AUTHOR, SourceKind.LIKE})),
        (POST_URL, frozenset({SourceKind.AUTHOR, SourceKind.REPOST})),
        (POST_URL, frozenset({SourceKind.LIKE, SourceKind.REPOST})),
        (POST_URL, frozenset({SourceKind.AUTHOR, SourceKind.LIKE, SourceKind.REPOST})),
        (PROFILE_URL, frozenset({SourceKind.FOLLOWER})),
        (LIST_URL, frozenset({SourceKind.MEMBER})),
    ],
)
def test_parse_description_round_trips_describe_accounts(
    url: str, kinds: frozenset[SourceKind]
) -> None:
    page = parse_page_url(url)
    description = describe_accounts(page, kinds)

    assert parse_description(description) == (page, kinds)


@pytest.mark.parametrize(
    "description",
    [
        "",
        "my custom rule",
        f"followers of {POST_URL}",
        f"likers of {PROFILE_URL}",
        f"likers of https://example.com/profile/{AUTHOR}/post/3a",
        f"reposters and likers of {POST_URL}",
    ],
)
def test_parse_description_rejects_other_text(description: str) -> None:
    assert parse_description(description) is None


def test_describe_post_collection_formats_counts_and_is_not_rerunnable() -> None:
    assert (
        describe_post_collection(1234, {SourceKind.AUTHOR, SourceKind.LIKE, SourceKind.REPOST})
        == "author, likers, and reposters of 1,234 posts"
    )
    assert parse_description(describe_post_collection(2, {SourceKind.LIKE})) is None
