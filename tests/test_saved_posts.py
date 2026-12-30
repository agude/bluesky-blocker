"""Tests for what the ledger keeps of a post. The shapes are those of the real API in 2026."""

from typing import Any

import pytest
from fake_app_view import make_post

from bluesky_blocker.saved_posts import (
    Picture,
    SavedPost,
    WebLink,
    dump_post,
    load_post,
    parse_post,
)

ALICE = "did:plc:alice"
BOB = "did:plc:bob"
CDN = "https://cdn.bsky.app/img/feed_thumbnail"

IMAGES = {
    "$type": "app.bsky.embed.images#view",
    "images": [{"thumb": f"{CDN}/1", "fullsize": "https://cdn.bsky.app/1", "alt": "A cat"}],
}
GALLERY = {
    "$type": "app.bsky.embed.gallery#view",
    "items": [
        {"$type": "app.bsky.embed.gallery#viewImage", "thumbnail": f"{CDN}/1", "alt": "A cat"}
    ],
}
VIDEO = {"$type": "app.bsky.embed.video#view", "playlist": "https://video.bsky.app/1", "alt": ""}
CARD = {
    "$type": "app.bsky.embed.external#view",
    "external": {"uri": "https://news.example/1", "title": "The news", "description": "Long"},
}
CAT = (Picture(url=f"{CDN}/1", description="A cat"),)
NEWS = WebLink(url="https://news.example/1", title="The news")


def parse(embed: object) -> SavedPost:
    return parse_post(make_post(ALICE, "alice.example", "Hello", embed=embed))


def make_quote(text: str, *embeds: object) -> dict[str, Any]:
    """Return the attachment of a post that quotes one of Bob."""
    post = make_post(BOB, "bob.example", text)
    view = {
        "$type": "app.bsky.embed.record#viewRecord",
        "author": post["author"],
        "value": post["record"],
        "embeds": list(embeds),
    }
    return {"$type": "app.bsky.embed.record#view", "record": view}


def test_words_and_author_are_kept() -> None:
    assert parse_post(make_post(ALICE, "alice.example", "Hello\nthere")) == SavedPost(
        author_did=ALICE,
        author_handle="alice.example",
        author_name="Name of alice.example",
        text="Hello\nthere",
        created_at="2026-01-02T03:04:05.678Z",
    )


@pytest.mark.parametrize(
    ("embed", "expected"),
    [
        pytest.param(IMAGES, {"pictures": CAT}, id="images"),
        pytest.param(GALLERY, {"pictures": CAT}, id="gallery"),
        pytest.param(VIDEO, {"has_video": True}, id="video"),
        pytest.param(CARD, {"link": NEWS}, id="card"),
        pytest.param({"$type": "app.bsky.embed.future#view", "images": 7}, {}, id="unknown"),
        pytest.param([], {}, id="malformed"),
    ],
)
def test_attachments_are_kept(embed: object, expected: dict[str, object]) -> None:
    plain = {"pictures": (), "link": None, "has_video": False, "quoted": None}

    post = parse(embed)

    assert {name: getattr(post, name) for name in plain} == plain | expected


def test_quoted_post_is_kept_with_its_own_attachments() -> None:
    inner = make_quote("The first one")
    post = parse(make_quote("The quoted one", IMAGES))
    with_media = parse(
        {
            "$type": "app.bsky.embed.recordWithMedia#view",
            "media": CARD,
            # Unlike a quote without media, this one does not name its type.
            "record": {"record": make_quote("The quoted one", inner)["record"]},
        }
    )

    assert post.quoted is not None and with_media.quoted is not None
    assert (post.quoted.author_did, post.quoted.text) == (BOB, "The quoted one")
    assert (post.quoted.pictures, post.pictures) == (CAT, ())
    assert (with_media.link, with_media.quoted.text) == (NEWS, "The quoted one")
    # One quote is enough to understand a post.
    assert with_media.quoted.quoted is None


@pytest.mark.parametrize(
    "record",
    [
        {"$type": "app.bsky.embed.record#viewNotFound", "notFound": True},
        {"$type": "app.bsky.embed.record#viewBlocked", "blocked": True, "author": {"did": BOB}},
        {"$type": "app.bsky.graph.defs#starterPackViewBasic", "record": {"name": "A list"}},
    ],
)
def test_quote_without_words_is_left_out(record: dict[str, Any]) -> None:
    post = parse({"$type": "app.bsky.embed.record#view", "record": record})

    assert (post.text, post.quoted) == ("Hello", None)


def test_handle_that_leads_nowhere_is_left_out() -> None:
    assert parse_post(make_post(ALICE, "handle.invalid", "Hello")).author_handle == ""


@pytest.mark.parametrize(
    "view",
    [
        None,
        {},
        make_post("alice.example", "alice.example", "Hello"),
        make_post(ALICE, "alice.example", "Hello") | {"record": {}},
    ],
)
def test_post_without_author_or_text_is_refused(view: object) -> None:
    with pytest.raises(ValueError, match="post has no"):
        parse_post(view)


def test_saved_text_leads_back_to_the_post() -> None:
    media = {
        "$type": "app.bsky.embed.recordWithMedia#view",
        "media": IMAGES,
        # Half of an emoji is valid in JSON, but SQLite would refuse it as it is.
        "record": {"record": make_quote("Broken \ud83d", CARD)["record"]},
    }
    post = parse(media)

    text = dump_post(post)

    assert text.isascii()
    assert load_post(text) == post
    assert load_post(dump_post(None)) is None
