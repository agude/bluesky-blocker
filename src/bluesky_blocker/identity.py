"""Find an account's DID from its handle, and its PDS from its DID.

The PDS is the server that holds the account's records.

A temporary failure raises an XrpcError. It never looks like an account that does not exist.
"""

import re
from collections.abc import Callable, Sequence
from functools import partial
from http import HTTPStatus
from typing import Any

from bluesky_blocker.did import DID_PATTERN
from bluesky_blocker.repository import retry_read
from bluesky_blocker.xrpc import (
    RejectedError,
    UncertainError,
    XrpcClient,
    XrpcError,
    is_https_origin,
)

_HANDLE_RESOLVER = "https://public.api.bsky.app"
_PLC_DIRECTORY = "https://plc.directory"
# The most that `getProfiles` takes.
_MAXIMUM_PROFILES = 25

_HANDLE_PREFIX = "at://"
_HANDLE_NAME_PATTERN = re.compile(rf"{_HANDLE_PREFIX}[A-Za-z0-9.-]{{1,253}}")

# Bluesky uses the same error name for a request that is not valid, so the message must match.
_UNKNOWN_HANDLE_ERROR = ("InvalidRequest", "Unable to resolve handle")


class IdentityError(Exception):
    """An account has no usable DID or PDS."""


def resolve_handle(client: XrpcClient, handle: str) -> str | None:
    """Return the DID of a handle, or None if Bluesky reports that the handle is unknown.

    Raises IdentityError if the response has no valid DID.
    """
    try:
        result = client.query(
            _HANDLE_RESOLVER, "com.atproto.identity.resolveHandle", {"handle": handle}
        )
    except RejectedError as error:
        if (error.name, error.message) == _UNKNOWN_HANDLE_ERROR:
            return None
        raise
    did = result.body.get("did")
    if not isinstance(did, str) or not DID_PATTERN.fullmatch(did):
        raise IdentityError(
            f"{handle} resolves to {did!r}, which is not a valid did:plc or did:web DID"
        )
    return did


def resolve_handles(
    client: XrpcClient,
    handles: Sequence[str],
    wait_to_retry: Callable[[XrpcError, int], None],
    on_read: Callable[[], None] = lambda: None,
) -> dict[str, str | None]:
    """Return the DID of each handle, or None if Bluesky reports that the handle is unknown.

    The handles must be in lower case. This takes one request for 25 accounts that Bluesky shows,
    and one for each of the others, such as a suspended account.

    `wait_to_retry` works as in `Repository.list_records`, for each request. `on_read` is called
    after each request. It can raise to end the reading.

    Raises XrpcError if a request keeps failing, or IdentityError if a DID is not valid.
    """
    dids: dict[str, str | None] = {}
    for start in range(0, len(handles), _MAXIMUM_PROFILES):
        part = handles[start : start + _MAXIMUM_PROFILES]
        dids |= retry_read(partial(_read_profile_dids, client, part), wait_to_retry)
        on_read()
        for handle in part:
            if handle not in dids:
                dids[handle] = retry_read(partial(resolve_handle, client, handle), wait_to_retry)
                on_read()
    return dids


def _read_profile_dids(client: XrpcClient, handles: Sequence[str]) -> dict[str, str]:
    """Return the DIDs of those handles whose profiles Bluesky shows."""
    method = "app.bsky.actor.getProfiles"
    try:
        result = client.query(_HANDLE_RESOLVER, method, {"actors": handles})
    except RejectedError:
        # One bad handle can spoil the request for all of them, so look each one up instead.
        return {}
    profiles = result.body.get("profiles")
    if not isinstance(profiles, list) or not all(isinstance(it, dict) for it in profiles):
        raise UncertainError(f"{method}: the response has no list of profiles", result.limit)
    dids = {str(profile.get("handle")).lower(): profile.get("did") for profile in profiles}
    return {
        handle: did
        for handle in handles
        if isinstance(did := dids.get(handle), str) and DID_PATTERN.fullmatch(did)
    }


def find_pds(client: XrpcClient, did: str) -> str:
    """Return the https origin of the account's PDS.

    Raises IdentityError if the DID is not valid or is unknown, or if its document does not
    name a PDS with an https origin.
    """
    document = _fetch_did_document(client, did)
    service = _find_pds_service(document)
    if service is None:
        raise IdentityError(f"the DID document of {did} has no PDS")
    endpoint = service.get("serviceEndpoint")
    if not isinstance(endpoint, str) or not is_https_origin(endpoint):
        raise IdentityError(
            f"the PDS of {did} is {endpoint!r}, which is not an https address without a path"
        )
    return endpoint


def find_handle(client: XrpcClient, did: str) -> str:
    """Return the handle that an account gives for itself, for people to read.

    Nothing checks that the handle leads back to the account, so do not find an account by it.

    Raises IdentityError if the DID is not valid or is unknown, or if it has no handle.
    """
    names = _fetch_did_document(client, did).get("alsoKnownAs")
    for name in names if isinstance(names, list) else []:
        if isinstance(name, str) and _HANDLE_NAME_PATTERN.fullmatch(name):
            return name.removeprefix(_HANDLE_PREFIX)
    raise IdentityError(f"the DID document of {did} has no handle")


def _fetch_did_document(client: XrpcClient, did: str) -> dict[str, Any]:
    origin, path = _locate_did_document(did)
    try:
        document = client.fetch_document(origin, path).body
    except RejectedError as error:
        if error.status == HTTPStatus.NOT_FOUND:
            raise IdentityError(f"{did} has no DID document") from error
        raise
    if document.get("id") != did:
        raise IdentityError(f"the DID document of {did} is for {document.get('id')!r}")
    return document


def _locate_did_document(did: str) -> tuple[str, str]:
    """Return the origin and the path of a DID document."""
    match = DID_PATTERN.fullmatch(did)
    if match is None:
        raise IdentityError(f"{did!r} is not a valid did:plc or did:web DID")
    if match["host"] is None:
        return _PLC_DIRECTORY, f"/{did}"
    return f"https://{match['host']}", "/.well-known/did.json"


def _find_pds_service(document: dict[str, Any]) -> dict[str, Any] | None:
    services = document.get("service")
    if not isinstance(services, list):
        return None
    for service in services:
        if (
            isinstance(service, dict)
            and str(service.get("id")).endswith("#atproto_pds")
            and service.get("type") == "AtprotoPersonalDataServer"
        ):
            return service
    return None
