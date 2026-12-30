"""What a post said, to show it next to its job later.

After a job has blocked the author, Bluesky hides the post from the user. The author can also
delete it. So the ledger keeps the words. It keeps only the addresses of the pictures.
"""

import json
from collections.abc import Mapping
from dataclasses import asdict, dataclass
from typing import Any

from bluesky_blocker.did import DID_PATTERN

# The API gives this in place of a handle that does not lead back to the account.
INVALID_HANDLE = "handle.invalid"


@dataclass(frozen=True, kw_only=True)
class Picture:
    """A picture in a post, as the address of a small version, and the author's words for it."""

    url: str
    description: str


@dataclass(frozen=True, kw_only=True)
class WebLink:
    """The page that a post shows a card for."""

    url: str
    title: str


@dataclass(frozen=True, kw_only=True)
class SavedPost:
    """A post as it was when it was read. Every text comes from a stranger."""

    author_did: str
    # Empty if the account has no valid one.
    author_handle: str
    author_name: str
    text: str
    # As the author's app wrote it, so it can be anything.
    created_at: str
    pictures: tuple[Picture, ...] = ()
    link: WebLink | None = None
    has_video: bool = False
    # Without the post that this one quotes in turn.
    quoted: "SavedPost | None" = None


def parse_post(view: object) -> SavedPost:
    """Read a post in an answer of Bluesky's API.

    Only the author and the text are necessary. Bluesky adds new kinds of attachments now and then,
    and one that is unknown is left out.

    Raises ValueError if the post has no valid author or text.
    """
    post = _read_object(view)
    saved = _parse_words(post, _read_object(post.get("record")))
    return _add_attachments(saved, _read_object(post.get("embed")), with_quote=True)


def dump_post(post: SavedPost | None) -> str:
    """Return the text for the ledger. None stands for a post that Bluesky does not show."""
    return json.dumps(None if post is None else asdict(post))


def load_post(text: str) -> SavedPost | None:
    """Read a text of `dump_post`."""
    return _make_post(json.loads(text))


def _make_post(values: Mapping[str, Any] | None) -> SavedPost | None:
    if values is None:
        return None
    return SavedPost(
        **{
            **values,
            "pictures": tuple(Picture(**picture) for picture in values["pictures"]),
            "link": None if values["link"] is None else WebLink(**values["link"]),
            "quoted": _make_post(values["quoted"]),
        }
    )


def _parse_words(post: Mapping[str, Any], record: Mapping[str, Any]) -> SavedPost:
    author = _read_object(post.get("author"))
    did, text = author.get("did"), record.get("text")
    if not isinstance(did, str) or not DID_PATTERN.fullmatch(did):
        raise ValueError("a post has no valid author")
    if not isinstance(text, str):
        raise ValueError("a post has no text")
    handle = _read_text(author, "handle")
    return SavedPost(
        author_did=did,
        author_handle="" if handle == INVALID_HANDLE else handle,
        author_name=_read_text(author, "displayName").strip(),
        text=text,
        created_at=_read_text(record, "createdAt"),
    )


def _add_attachments(post: SavedPost, embed: Mapping[str, Any], *, with_quote: bool) -> SavedPost:
    # A post with a quote has it here. With other attachments too, all of this is one level deeper.
    has_both = embed.get("$type") == "app.bsky.embed.recordWithMedia#view"
    media = _read_object(embed.get("media")) if has_both else embed
    quote = _read_object(embed.get("record")) if has_both else embed
    quoted = _parse_quote(_read_object(quote.get("record"))) if with_quote else None
    external = _read_object(media.get("external"))
    link_url = _read_text(external, "uri")
    return SavedPost(
        **{
            **vars(post),
            "pictures": _parse_pictures(media),
            "link": (
                WebLink(url=link_url, title=_read_text(external, "title")) if link_url else None
            ),
            "has_video": media.get("$type") == "app.bsky.embed.video#view",
            "quoted": quoted,
        }
    )


def _parse_quote(view: Mapping[str, Any]) -> SavedPost | None:
    """Read a quoted post, or return None if it is gone or hidden, or is a list or a feed."""
    try:
        post = _parse_words(view, _read_object(view.get("value")))
    except ValueError:
        return None
    embeds = view.get("embeds")
    embed = embeds[0] if isinstance(embeds, list) and embeds else None
    return _add_attachments(post, _read_object(embed), with_quote=False)


def _parse_pictures(media: Mapping[str, Any]) -> tuple[Picture, ...]:
    # Up to four images, or a gallery with more of them.
    images = media.get("images", media.get("items"))
    pictures = []
    for image in images if isinstance(images, list) else []:
        values = _read_object(image)
        url = _read_text(values, "thumb") or _read_text(values, "thumbnail")
        if url:
            pictures.append(Picture(url=url, description=_read_text(values, "alt")))
    return tuple(pictures)


def _read_object(value: object) -> Mapping[str, Any]:
    return value if isinstance(value, dict) else {}


def _read_text(values: Mapping[str, Any], name: str) -> str:
    text = values.get(name)
    return text if isinstance(text, str) else ""
