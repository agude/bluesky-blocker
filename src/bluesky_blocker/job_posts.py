"""The posts whose likers and reposters a job has, with what they said.

A search saves the post at once. The posts of a candidates file, and those of an older version, wait
until the worker reads them.
"""

import sqlite3
from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace

from bluesky_blocker.candidates import CandidatesError
from bluesky_blocker.collection import MAXIMUM_POSTS, Page, parse_page_url, read_posts
from bluesky_blocker.identity import resolve_handles
from bluesky_blocker.jobs import read_action
from bluesky_blocker.ledger import transaction
from bluesky_blocker.saved_posts import SavedPost, dump_post, load_post
from bluesky_blocker.xrpc import RejectedError, XrpcClient, XrpcError


@dataclass(frozen=True, kw_only=True)
class JobPost:
    """A post that led to accounts of a job."""

    url: str
    content: SavedPost


def read_missing_posts(
    connection: sqlite3.Connection, client: XrpcClient, on_read: Callable[[], None]
) -> int:
    """Read and save the posts that nobody has read yet, and return how many there were.

    `on_read` is called before each request. It can raise to end the reading.

    Raises XrpcError or IdentityError at the first failure. What was read before stays saved.
    """
    total_count = 0
    while True:
        rows = connection.execute(
            "SELECT id, url FROM posts WHERE content IS NULL ORDER BY id LIMIT ?", (MAXIMUM_POSTS,)
        ).fetchall()
        if not rows:
            return total_count
        page_by_url = _find_pages(client, [url for _, url in rows], on_read)
        posts = _read_pages(client, list(dict.fromkeys(page_by_url.values())), on_read)
        contents = {
            post_id: posts.get(page_by_url[url]) if url in page_by_url else None
            for post_id, url in rows
        }
        with transaction(connection):
            connection.executemany(
                "UPDATE posts SET content = ? WHERE id = ?",
                ((dump_post(content), post_id) for post_id, content in contents.items()),
            )
        total_count += len(rows)


def _find_pages(
    client: XrpcClient, urls: Sequence[str], on_read: Callable[[], None]
) -> dict[str, Page]:
    """Return the page of each post, with the DID of its author, without those that have none."""
    pages = {}
    for url in urls:
        try:
            pages[url] = parse_page_url(url)
        except CandidatesError:
            # A candidates file can name an author in a way that no account has.
            continue
    handles = sorted({page.account for page in pages.values() if ":" not in page.account})
    on_read()
    dids = resolve_handles(client, handles, _give_up, on_read)
    return {
        url: replace(page, account=did)
        for url, page in pages.items()
        if (did := dids.get(page.account, page.account)) is not None
    }


def _read_pages(
    client: XrpcClient, pages: Sequence[Page], on_read: Callable[[], None]
) -> dict[Page, SavedPost | None]:
    if not pages:
        return {}
    on_read()
    try:
        return read_posts(client, pages)
    except RejectedError:
        if len(pages) == 1:
            return {}
    # One bad address spoils the request for all of them.
    posts: dict[Page, SavedPost | None] = {}
    for page in pages:
        posts |= _read_pages(client, [page], on_read)
    return posts


def _give_up(error: XrpcError, _: int) -> None:
    raise error


def list_job_posts(connection: sqlite3.Connection, job_id: int) -> list[JobPost]:
    """Return the posts whose words are known, in the order saved.

    An undo has those of the job that it undoes, or only the one that it is about.

    Raises UnknownJobError if there is no such job.
    """
    read_action(connection, job_id)
    rows = connection.execute(
        """
        SELECT posts.url, posts.content
        FROM jobs JOIN posts ON posts.job_id = coalesce(jobs.reverts_job_id, jobs.id)
        WHERE jobs.id = ? AND posts.content IS NOT NULL
            AND posts.id = coalesce(jobs.reverts_post_id, posts.id)
        ORDER BY posts.id
        """,
        (job_id,),
    )
    posts = [(url, load_post(content)) for url, content in rows]
    return [JobPost(url=url, content=content) for url, content in posts if content is not None]
