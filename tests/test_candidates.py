"""Tests for parsing candidates files and plain account lists."""

import json
from pathlib import Path
from typing import Any

import pytest

from bluesky_blocker.candidates import (
    Account,
    CandidatesError,
    Post,
    Source,
    SourceKind,
    normalize_account,
    parse_account_list,
    parse_candidates,
)

FIXTURE = Path(__file__).resolve().parent / "fixtures" / "candidates-v1.json"

ALICE_POST = "https://bsky.app/profile/did:plc:alice/post/3alicereply"
BOB_POST = "https://bsky.app/profile/did:plc:bob/post/3bobquote"
UNLISTED_POST = "https://bsky.app/profile/did:plc:alice/post/3unlisted"
HANDLE_POST = "https://bsky.app/profile/alice.example/post/3alicereply"


def load_fixture() -> dict[str, Any]:
    document: dict[str, Any] = json.loads(FIXTURE.read_text(encoding="utf-8"))
    return document


def replace_value(document: Any, path: list[str | int], value: object) -> None:
    """Set the value at a path of keys and indexes."""
    *parents, last = path
    for key in parents:
        document = document[key]
    document[last] = value


def test_candidates_file_is_read() -> None:
    candidates = parse_candidates(FIXTURE.read_text(encoding="utf-8"))

    assert candidates.rule == "Accounts that posted, liked, or reposted a synthetic reply or quote."
    assert candidates.target_author_dids == {"did:plc:target"}
    assert candidates.posts == (
        Post(url=ALICE_POST, reason="A synthetic reply to the target post."),
        Post(url=BOB_POST, reason="A synthetic quote of the target post."),
    )
    assert candidates.accounts == (
        Account(
            did="did:plc:alice",
            handle="alice.example",
            sources=(Source(kind=SourceKind.REPLY, post_url=ALICE_POST),),
        ),
        Account(
            did="did:plc:bob",
            handle="bob.example",
            sources=(
                Source(kind=SourceKind.LIKE, post_url=ALICE_POST),
                Source(kind=SourceKind.QUOTE, post_url=BOB_POST),
            ),
        ),
        Account(
            did="did:plc:carol",
            handle="carol.test",
            sources=(Source(kind=SourceKind.REPOST, post_url=BOB_POST),),
        ),
        Account(
            did="did:web:dave.example",
            handle="dave.example",
            sources=(Source(kind=SourceKind.LIKE, post_url=ALICE_POST),),
        ),
    )


def test_unknown_fields_are_ignored() -> None:
    document = load_fixture()
    expected = parse_candidates(json.dumps(document))
    document["exporter"] = "synthetic"
    document["accounts"][0]["display_name"] = "Alice"

    assert parse_candidates(json.dumps(document)) == expected


def test_handle_is_optional() -> None:
    document = load_fixture()
    del document["accounts"][0]["handle"]
    document["accounts"][1]["handle"] = None

    accounts = parse_candidates(json.dumps(document)).accounts

    assert [account.handle for account in accounts[:2]] == [None, None]


@pytest.mark.parametrize("version", [0, 2, "1", None])
def test_unknown_candidates_version_is_rejected(version: object) -> None:
    document = load_fixture()
    document["version"] = version

    with pytest.raises(CandidatesError, match=r"^version: "):
        parse_candidates(json.dumps(document))


def test_unknown_format_is_rejected() -> None:
    document = load_fixture()
    document["format"] = "another-format"

    with pytest.raises(CandidatesError, match=r"^format: "):
        parse_candidates(json.dumps(document))


def test_source_with_unlisted_post_is_rejected() -> None:
    document = load_fixture()
    document["accounts"][1]["sources"][1]["post"] = UNLISTED_POST

    with pytest.raises(CandidatesError, match=r"^accounts\[1\]\.sources\[1\]\.post: ") as error:
        parse_candidates(json.dumps(document))

    assert UNLISTED_POST in str(error.value)


@pytest.mark.parametrize(
    ("path", "value"),
    [
        pytest.param(["accounts", 2, "did"], "carol.test", id="handle-as-did"),
        pytest.param(["accounts", 2, "did"], "did:key:zcarol", id="unsupported-did-method"),
        pytest.param(["accounts", 2, "did"], "did:plc:alice", id="duplicate-account"),
        pytest.param(["accounts", 2, "did"], 7, id="did-not-text"),
        pytest.param(["accounts", 2, "handle"], 7, id="handle-not-text"),
        pytest.param(["accounts", 2, "sources"], [], id="no-sources"),
        pytest.param(["accounts", 2, "sources"], None, id="sources-not-a-list"),
        pytest.param(["accounts", 2, "sources", 0, "kind"], "follow", id="unknown-kind"),
        pytest.param(["accounts", 2, "sources", 0, "kind"], "member", id="kind-of-a-page"),
        pytest.param(["accounts", 2, "sources", 0, "kind"], ["like"], id="kind-not-text"),
        pytest.param(["accounts", 2], "did:plc:carol", id="account-not-an-object"),
        pytest.param(
            ["accounts", 1, "sources", 1],
            {"kind": "like", "post": ALICE_POST},
            id="duplicate-source",
        ),
        pytest.param(["posts", 1, "url"], HANDLE_POST, id="post-url-with-handle"),
        pytest.param(["posts", 1, "url"], ALICE_POST, id="duplicate-post"),
        pytest.param(["posts", 1, "url"], ALICE_POST + "/liked-by", id="not-a-post-url"),
        pytest.param(["posts", 1, "reason"], None, id="reason-not-text"),
        pytest.param(["targets", 0], HANDLE_POST, id="target-url-with-handle"),
        pytest.param(["rule"], None, id="rule-not-text"),
    ],
)
def test_invalid_value_is_reported_with_its_location(path: list[str | int], value: object) -> None:
    document = load_fixture()
    replace_value(document, path, value)
    location = "".join(f"[{key}]" if isinstance(key, int) else f".{key}" for key in path)

    with pytest.raises(CandidatesError) as error:
        parse_candidates(json.dumps(document))

    assert str(error.value).startswith(location.removeprefix(".") + ": ")


@pytest.mark.parametrize("field", ["format", "version", "rule", "targets", "posts", "accounts"])
def test_missing_field_is_reported_with_its_location(field: str) -> None:
    document = load_fixture()
    del document[field]

    with pytest.raises(CandidatesError, match=f"^{field}: "):
        parse_candidates(json.dumps(document))


def test_invalid_json_is_reported_with_its_line() -> None:
    with pytest.raises(CandidatesError, match=r"^line 2, column 13: "):
        parse_candidates('{\n  "format": oops\n}')


@pytest.mark.parametrize("text", ["[]", '"did:plc:alice"', "null"])
def test_json_that_is_not_an_object_is_rejected(text: str) -> None:
    with pytest.raises(CandidatesError, match=r"^top level: .*must be an object"):
        parse_candidates(text)


def test_empty_file_is_rejected() -> None:
    document = load_fixture()
    document["accounts"] = []

    with pytest.raises(CandidatesError):
        parse_candidates("")
    with pytest.raises(CandidatesError, match=r"^accounts: "):
        parse_candidates(json.dumps(document))
    with pytest.raises(CandidatesError):
        parse_account_list("")
    with pytest.raises(CandidatesError):
        parse_account_list("\n  \n")


def test_plain_list_accepts_dids_and_handles() -> None:
    text = "did:plc:alice\n\nbob.example\r\n  @Carol.Test  \ndid:web:dave.example"

    assert parse_account_list(text) == (
        "did:plc:alice",
        "bob.example",
        "carol.test",
        "did:web:dave.example",
    )


@pytest.mark.parametrize(
    "account",
    [
        pytest.param("alice", id="handle-without-a-dot"),
        pytest.param("-alice.example", id="handle-with-a-leading-hyphen"),
        pytest.param("a" * 64 + ".example", id="handle-with-a-label-too-long"),
        pytest.param("@did:plc:alice", id="did-with-an-at-sign"),
        pytest.param("did:plc:", id="did-without-an-identifier"),
        pytest.param("did:plc:Alice", id="plc-with-an-upper-case-letter"),
        pytest.param("did:plc:alice1", id="plc-with-a-digit-outside-base-32"),
        pytest.param("did:web:", id="web-without-a-host"),
        pytest.param("did:web:alice.example:path", id="web-with-a-path"),
        pytest.param("did:key:zalice", id="unsupported-did-method"),
        pytest.param("https://bsky.app/profile/alice.example", id="profile-url"),
        pytest.param("alice.example bob.example", id="two-accounts"),
    ],
)
def test_invalid_account_is_reported_with_its_line(account: str) -> None:
    with pytest.raises(CandidatesError, match=r"^line 3: "):
        parse_account_list(f"did:plc:bob\n\n{account}\n")


@pytest.mark.parametrize(
    ("first", "second"),
    [
        pytest.param("did:plc:alice", "did:plc:alice", id="did"),
        pytest.param("alice.example", "@alice.example", id="handle-with-an-at-sign"),
        pytest.param("alice.example", "Alice.Example", id="handle-in-another-case"),
    ],
)
def test_duplicate_account_in_a_plain_list_is_rejected(first: str, second: str) -> None:
    with pytest.raises(CandidatesError, match=r"^line 4: .* line 1"):
        parse_account_list(f"{first}\nbob.example\n\n{second}\n")


def test_normalize_account_keeps_a_did_and_lowers_a_handle() -> None:
    assert normalize_account("did:plc:alice") == "did:plc:alice"
    assert normalize_account("@Alice.Example") == "alice.example"
    assert normalize_account("not a handle") is None
