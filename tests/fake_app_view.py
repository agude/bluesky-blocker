"""Bluesky's public API for tests, which knows who likes, reposts, follows, and is in a list.

It answers as the real one did on 2026-12-29. A request that it does not model raises an
ordinary exception, so that the test fails.
"""

from collections import deque
from collections.abc import Callable, Mapping
from typing import Any

import httpx

ORIGIN = "https://public.api.bsky.app"

LIKES = "app.bsky.feed.getLikes"
REPOSTS = "app.bsky.feed.getRepostedBy"
FOLLOWERS = "app.bsky.graph.getFollowers"
FOLLOWS = "app.bsky.graph.getFollows"
LIST = "app.bsky.graph.getList"
POSTS = "app.bsky.feed.getPosts"
PROFILES = "app.bsky.actor.getProfiles"
RELATIONSHIPS = "app.bsky.graph.getRelationships"
RESOLVE = "com.atproto.identity.resolveHandle"

_MAXIMUM_PAGE_SIZE = 100
_MAXIMUM_PROFILES = 25
_MAXIMUM_POSTS = 25
_MAXIMUM_RELATIONSHIPS = 30
# A reading that never ends fails its test here.
_MAXIMUM_REQUESTS = 500


class FakeAppView:
    """The public API. Each list is a map from the DID of an account to its handle."""

    def __init__(self) -> None:
        self.handles: dict[str, str] = {}
        # By the URI of the post or the list, or by the DID of the profile.
        self.likers: dict[str, dict[str, str]] = {}
        # What the API says about a post beside its URI. A post without it has an unknown form.
        self.posts: dict[str, dict[str, Any]] = {}
        self.reposters: dict[str, dict[str, str]] = {}
        self.followers: dict[str, dict[str, str]] = {}
        # By the DID of the account that follows them.
        self.follows: dict[str, dict[str, str]] = {}
        self.members: dict[str, dict[str, str]] = {}
        # Accounts that count as part of a page but are left out of it.
        self.hidden_dids: set[str] = set()
        # The block records of each account, by its DID, as maps from the key to the blocked DID.
        self.read_blocks: Callable[[str], Mapping[str, str]] = lambda owner_did: {}
        self.requests: list[tuple[str, dict[str, str]]] = []
        # The answers to the next requests, in place of the right ones.
        self.answers: deque[httpx.Response] = deque()
        self.before_request: Callable[[str], None] = lambda method: None

    def handle(self, request: httpx.Request) -> httpx.Response:
        address = str(request.url.copy_with(query=None))
        assert address.startswith(f"{ORIGIN}/xrpc/"), f"the fake does not serve {address}"
        assert "Authorization" not in request.headers
        method = address.removeprefix(f"{ORIGIN}/xrpc/")
        parameters = dict(request.url.params)
        self.requests.append((method, parameters))
        assert len(self.requests) <= _MAXIMUM_REQUESTS, "the reading does not end"
        self.before_request(method)
        if self.answers:
            return self.answers.popleft()
        return self._answer(method, parameters, request.url.params)

    def _answer(
        self, method: str, parameters: dict[str, str], all_values: httpx.QueryParams
    ) -> httpx.Response:
        match method:
            case "com.atproto.identity.resolveHandle":
                did = self.handles.get(parameters["handle"])
                return make_error("Unable to resolve handle") if did is None else _ok(did=did)
            case "app.bsky.feed.getPosts":
                uris = all_values.get_list("uris")
                assert 1 <= len(uris) <= _MAXIMUM_POSTS
                if not all(uri.startswith("at://did:") for uri in uris):
                    return make_error("Invalid at-uri")
                shown_uris = [uri for uri in uris if uri in self.likers or uri in self.posts]
                return _ok(posts=[{"uri": uri, **self.posts.get(uri, {})} for uri in shown_uris])
            case "app.bsky.feed.getLikes":
                # A post that is gone has no likers, and is not an error.
                likers = self.likers.get(parameters["uri"], {})
                return self._answer_part("likes", likers, parameters, lambda it: {"actor": it})
            case "app.bsky.feed.getRepostedBy":
                if parameters["uri"] not in self.likers:
                    return httpx.Response(500, json={"error": "InternalServerError"})
                reposters = self.reposters.get(parameters["uri"], {})
                return self._answer_part("repostedBy", reposters, parameters, lambda it: it)
            case "app.bsky.graph.getFollowers":
                actor = parameters["actor"]
                if actor not in self.followers:
                    return make_error(f"Actor not found: {actor}")
                followers = self.followers[actor]
                return self._answer_part("followers", followers, parameters, lambda it: it)
            case "app.bsky.graph.getFollows":
                actor = parameters["actor"]
                if actor not in self.follows:
                    return make_error(f"Actor not found: {actor}")
                return self._answer_part("follows", self.follows[actor], parameters, lambda it: it)
            case "app.bsky.graph.getList":
                if parameters["list"] not in self.members:
                    return make_error("List not found")
                members = self.members[parameters["list"]]
                return self._answer_part("items", members, parameters, lambda it: {"subject": it})
            case "app.bsky.actor.getProfiles":
                return self._answer_profiles(all_values.get_list("actors"))
            case "app.bsky.graph.getRelationships":
                return self._answer_relationships(
                    parameters["actor"], all_values.get_list("others")
                )
        raise AssertionError(f"the fake does not have {method}")

    def _answer_profiles(self, handles: list[str]) -> httpx.Response:
        assert 1 <= len(handles) <= _MAXIMUM_PROFILES
        found = {handle: self.handles[handle] for handle in handles if handle in self.handles}
        return _ok(
            profiles=[
                {"did": did, "handle": handle}
                for handle, did in found.items()
                if did not in self.hidden_dids
            ]
        )

    def _answer_relationships(self, owner_did: str, dids: list[str]) -> httpx.Response:
        assert 1 <= len(dids) <= _MAXIMUM_RELATIONSHIPS
        # If there are several blocks of an account, the real one also shows only one of them.
        keys = {did: key for key, did in self.read_blocks(owner_did).items()}
        entries: list[dict[str, Any]] = []
        for did in dids:
            if did in self.hidden_dids:
                entries.append({"actor": did, "notFound": True})
                continue
            uri = f"at://{owner_did}/app.bsky.graph.block/{keys.get(did)}"
            entry = {"did": did, **({"blocking": uri} if did in keys else {})}
            if did in self.followers.get(owner_did, {}):
                entry["followedBy"] = f"at://{did}/app.bsky.graph.follow/3follow"
            entries.append(entry)
        return _ok(actor=owner_did, relationships=entries)

    def _answer_part(
        self,
        name: str,
        accounts: dict[str, str],
        parameters: dict[str, str],
        describe: Callable[[dict[str, str]], dict[str, Any]],
    ) -> httpx.Response:
        size = int(parameters["limit"])
        assert 1 <= size <= _MAXIMUM_PAGE_SIZE
        start = int(parameters.get("cursor", "0"))
        part = list(accounts.items())[start : start + size]
        entries = [
            describe({"did": did, "handle": handle})
            for did, handle in part
            if did not in self.hidden_dids
        ]
        end = start + size
        cursor = {"cursor": str(end)} if end < len(accounts) else {}
        return _ok(**{name: entries}, **cursor)


def make_post(did: str, handle: str, text: str, **more: object) -> dict[str, Any]:
    """Return what the API says about a post, without its numbers."""
    return {
        "author": {"did": did, "handle": handle, "displayName": f"Name of {handle}"},
        "record": {"text": text, "createdAt": "2026-01-02T03:04:05.678Z"},
        **more,
    }


def make_error(message: str) -> httpx.Response:
    return httpx.Response(400, json={"error": "InvalidRequest", "message": message})


def _ok(**body: object) -> httpx.Response:
    return httpx.Response(200, json=body)
