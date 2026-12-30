"""Tests for reading records, and for the fake PDS that later tests rely on."""

from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from itertools import groupby
from typing import Any

import httpx
import pytest
from fake_clock import FakeClock
from fake_pds import BLOCK, FOLLOW, FakePds, Fault, ReceivedRequest, give_up

from bluesky_blocker.limits import LimitHeaders
from bluesky_blocker.repository import (
    MAXIMUM_PAGE_FAILURES,
    BlockCreate,
    BlockDelete,
    Record,
    Repository,
)
from bluesky_blocker.tid import next_record_key
from bluesky_blocker.xrpc import (
    AccessToken,
    ExpiredTokenError,
    RateLimitedError,
    RejectedError,
    UncertainError,
    XrpcClient,
    XrpcError,
    XrpcResult,
)

NOW = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
MINUTE = timedelta(minutes=1)
HOUR = timedelta(hours=1)
DAY = timedelta(hours=24)

ALICE = "did:plc:alice"
BOB = "did:plc:bob"
CAROL = "did:plc:carol"

PAGE_SIZE = 100
MISSING_KEY = "3aaaaaaaaaaaa"
FIRST_KEY = "3bbbbbbbbbbbb"
SECOND_KEY = "3cccccccccccc"
THIRD_KEY = "3dddddddddddd"


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock(NOW)


@pytest.fixture
def pds(clock: FakeClock) -> FakePds:
    return FakePds(clock)


def open_repository(pds: FakePds) -> Repository:
    return Repository(pds.make_client(), pds.origin, pds.did)


def block_accounts(pds: FakePds, count: int) -> list[str]:
    """Block this many accounts by hand, and return the keys, oldest first."""
    return [pds.block(f"did:web:account-{number}.example") for number in range(count)]


def make_block(did: str = ALICE) -> dict[str, Any]:
    return {"$type": BLOCK, "subject": did, "createdAt": "2026-01-02T03:04:05.000Z"}


def create(key: str, value: dict[str, Any] | None = None) -> dict[str, Any]:
    return {
        "$type": "com.atproto.repo.applyWrites#create",
        "collection": BLOCK,
        "rkey": key,
        "value": value or make_block(),
    }


def delete(key: str) -> dict[str, Any]:
    return {"$type": "com.atproto.repo.applyWrites#delete", "collection": BLOCK, "rkey": key}


def send_writes(
    pds: FakePds,
    *writes: dict[str, Any],
    token: AccessToken | None = None,
    client: XrpcClient | None = None,
) -> XrpcResult:
    """Send one batch, with a new token unless the test gives one."""
    return (client or pds.make_client()).call_procedure(
        pds.origin,
        "com.atproto.repo.applyWrites",
        body={"repo": pds.did, "writes": list(writes)},
        token=token or pds.issue_token(),
    )


# Listing


@pytest.mark.parametrize("count", [0, 1, PAGE_SIZE, 2 * PAGE_SIZE + 1])
def test_listing_returns_every_record_newest_first(pds: FakePds, count: int) -> None:
    keys = block_accounts(pds, count)

    records = open_repository(pds).list_records(BLOCK, give_up)

    assert [record.key for record in records] == keys[::-1]
    assert {record.key: record.value["subject"] for record in records} == pds.blocks


def test_listing_ends_only_on_an_empty_page(pds: FakePds) -> None:
    pds.add_record(BLOCK, FIRST_KEY, make_block(ALICE))
    pds.add_record(BLOCK, SECOND_KEY, make_block(BOB))
    pds.add_record(BLOCK, THIRD_KEY, make_block(CAROL))
    pds.fail_next(httpx.Response(200, json=make_page(THIRD_KEY)))

    records = open_repository(pds).list_records(BLOCK, give_up)

    assert [record.key for record in records] == [THIRD_KEY, SECOND_KEY, FIRST_KEY]
    assert read_cursors(pds) == [None, THIRD_KEY, FIRST_KEY]


@pytest.mark.parametrize("failed_page", [1, 2, 3])
@pytest.mark.parametrize(
    ("make_fault", "expected_error"),
    [
        pytest.param(lambda: Fault.DROP_REQUEST, UncertainError, id="dropped"),
        pytest.param(lambda: httpx.Response(502), UncertainError, id="server-error"),
        pytest.param(lambda: httpx.Response(200, json={}), UncertainError, id="malformed"),
        pytest.param(lambda: httpx.Response(429), RateLimitedError, id="rate-limited"),
        pytest.param(lambda: httpx.Response(403), RejectedError, id="rejected"),
    ],
)
def test_listing_ends_at_a_failed_page_if_the_caller_gives_up(
    pds: FakePds,
    failed_page: int,
    make_fault: Callable[[], Fault | httpx.Response],
    expected_error: type[XrpcError],
) -> None:
    block_accounts(pds, PAGE_SIZE + 1)
    repository = open_repository(pds)

    def fail_one_page(request: ReceivedRequest) -> None:
        if len(pds.requests) == failed_page:
            pds.fail_next(make_fault())

    pds.before_request = fail_one_page

    with pytest.raises(expected_error):
        repository.list_records(BLOCK, give_up)

    assert len(pds.requests) == failed_page
    # The next listing begins again at the newest record.
    assert len(repository.list_records(BLOCK, give_up)) == PAGE_SIZE + 1


def test_failed_page_is_read_again_until_it_fails_too_often(pds: FakePds) -> None:
    keys = block_accounts(pds, PAGE_SIZE + 1)
    failures: list[tuple[type[XrpcError], int]] = []

    def try_again(error: XrpcError, failure_count: int) -> None:
        failures.append((type(error), failure_count))

    # Every page fails as often as it may.
    allowed_failures = MAXIMUM_PAGE_FAILURES - 1
    failures_left = dict.fromkeys([None, keys[1], keys[0]], allowed_failures)

    def fail_page(request: ReceivedRequest) -> None:
        cursor = request.parameters.get("cursor")
        if failures_left[cursor] > 0:
            failures_left[cursor] -= 1
            pds.fail_next(Fault.DROP_REQUEST)

    pds.before_request = fail_page
    repository = open_repository(pds)

    records = repository.list_records(BLOCK, try_again)

    assert [record.key for record in records] == keys[::-1]
    assert [cursor for cursor, _ in groupby(read_cursors(pds))] == [None, keys[1], keys[0]]
    counts = list(range(1, MAXIMUM_PAGE_FAILURES))
    assert failures == [(UncertainError, count) for count in counts * 3]

    failures.clear()
    failures_left[keys[1]] = MAXIMUM_PAGE_FAILURES
    with pytest.raises(UncertainError):
        repository.list_records(BLOCK, try_again)
    assert failures == [(UncertainError, count) for count in counts]


def read_cursors(pds: FakePds) -> list[str | None]:
    """Return where each page began that was requested."""
    return [request.parameters.get("cursor") for request in pds.requests]


def make_page(*keys: str, **changes: object) -> dict[str, object]:
    """Return a page with a block record for each key, and with some members replaced."""
    records = [
        {"uri": f"at://{FakePds.did}/{BLOCK}/{key}", "cid": "synthetic-cid", "value": make_block()}
        for key in keys
    ]
    return {"records": records, "cursor": keys[-1] if keys else None} | changes


def make_page_with_uri(uri: object) -> dict[str, object]:
    return make_page(FIRST_KEY, records=[{"uri": uri, "value": make_block()}])


@pytest.mark.parametrize(
    "page",
    [
        pytest.param({"records": "synthetic"}, id="records-not-a-list"),
        pytest.param(make_page(FIRST_KEY, cursor=None), id="records-without-a-cursor"),
        pytest.param(make_page(cursor=FIRST_KEY), id="cursor-without-records"),
        pytest.param(make_page(FIRST_KEY, records=["synthetic"]), id="record-not-an-object"),
        pytest.param(
            make_page(
                FIRST_KEY, records=[{"uri": f"at://{FakePds.did}/{BLOCK}/{FIRST_KEY}", "value": 7}]
            ),
            id="value-not-an-object",
        ),
        pytest.param(make_page_with_uri(None), id="no-uri"),
        pytest.param(make_page_with_uri(f"at://{FakePds.did}/{BLOCK}/"), id="no-key"),
        pytest.param(
            make_page_with_uri(f"at://{FakePds.did}/{FOLLOW}/{FIRST_KEY}"), id="other-collection"
        ),
        pytest.param(make_page_with_uri(f"at://{ALICE}/{BLOCK}/{FIRST_KEY}"), id="other-account"),
    ],
)
def test_malformed_page_is_an_error(pds: FakePds, page: dict[str, object]) -> None:
    pds.fail_next(httpx.Response(200, json=page))

    with pytest.raises(UncertainError):
        open_repository(pds).list_records(BLOCK, give_up)


@pytest.mark.parametrize(
    "keys",
    [
        pytest.param([SECOND_KEY, FIRST_KEY], id="newest-first"),
        # The first key of this page is older than its last one, so it seems to continue.
        pytest.param([FIRST_KEY, SECOND_KEY], id="oldest-first"),
    ],
)
def test_repeated_page_is_an_error(pds: FakePds, keys: list[str]) -> None:
    page = make_page(*keys)
    pds.fail_next(httpx.Response(200, json=page), httpx.Response(200, json=page))

    with pytest.raises(UncertainError, match="repeats"):
        open_repository(pds).list_records(BLOCK, give_up)


def test_listing_reports_each_page(pds: FakePds) -> None:
    block_accounts(pds, 2 * PAGE_SIZE + 1)
    counts: list[int] = []

    open_repository(pds).list_records(BLOCK, give_up, on_page=counts.append)

    assert counts == [PAGE_SIZE, 2 * PAGE_SIZE, 2 * PAGE_SIZE + 1]


def test_listing_sees_each_page_as_it_is_when_requested(pds: FakePds, clock: FakeClock) -> None:
    oldest, *_, newest = block_accounts(pds, PAGE_SIZE + 2)

    def change_records(request: ReceivedRequest) -> None:
        if len(pds.requests) == 2:
            pds.delete_record(BLOCK, newest)
            pds.delete_record(BLOCK, oldest)
            pds.block(CAROL)

    pds.before_request = change_records

    listed_keys = {record.key for record in open_repository(pds).list_records(BLOCK, give_up)}

    assert newest in listed_keys - pds.blocks.keys()
    assert oldest not in listed_keys
    assert [pds.blocks[key] for key in pds.blocks.keys() - listed_keys] == [CAROL]


def test_collections_are_listed_separately(pds: FakePds) -> None:
    pds.block(ALICE)
    pds.follow(BOB)

    [follow] = open_repository(pds).list_records(FOLLOW, give_up)

    assert follow.value["subject"] == BOB


# Single records


def test_existing_record_is_returned(pds: FakePds) -> None:
    pds.add_record(BLOCK, FIRST_KEY, make_block())

    record = open_repository(pds).get_record(BLOCK, FIRST_KEY)

    assert record == Record(key=FIRST_KEY, value=make_block())


def test_missing_record_is_reported_as_missing(pds: FakePds) -> None:
    pds.block(ALICE)

    assert open_repository(pds).get_record(BLOCK, MISSING_KEY) is None


@pytest.mark.parametrize(
    ("fault", "expected_error"),
    [
        pytest.param(Fault.DROP_RESPONSE, UncertainError, id="timeout"),
        pytest.param(
            httpx.Response(500, json={"error": "RecordNotFound"}), UncertainError, id="server-error"
        ),
        pytest.param(
            httpx.Response(400, json={"error": "InvalidRequest"}), RejectedError, id="other-name"
        ),
        pytest.param(httpx.Response(404), RejectedError, id="no-name"),
        pytest.param(httpx.Response(429), RateLimitedError, id="rate-limited"),
        pytest.param(httpx.Response(200, json={}), UncertainError, id="malformed"),
        pytest.param(
            httpx.Response(
                200,
                json={
                    "uri": f"at://{FakePds.did}/{BLOCK}/{SECOND_KEY}",
                    "value": make_block(),
                },
            ),
            UncertainError,
            id="other-record",
        ),
    ],
)
def test_failed_read_is_not_reported_as_missing(
    pds: FakePds, fault: Fault | httpx.Response, expected_error: type[XrpcError]
) -> None:
    pds.fail_next(fault)

    with pytest.raises(expected_error):
        open_repository(pds).get_record(BLOCK, FIRST_KEY)


def test_record_of_an_unknown_account_is_not_reported_as_missing(pds: FakePds) -> None:
    repository = Repository(pds.make_client(), pds.origin, ALICE)

    with pytest.raises(RejectedError):
        repository.get_record(BLOCK, FIRST_KEY)


def test_reads_send_no_token(pds: FakePds) -> None:
    pds.issue_token()
    repository = open_repository(pds)

    repository.list_records(BLOCK, give_up)
    repository.get_record(BLOCK, FIRST_KEY)

    assert [request.token for request in pds.requests] == [None, None]


# Writing

CREATED_AT = "2026-01-02T03:04:05.678Z"
CREATES = [
    BlockCreate(key=FIRST_KEY, subject_did=ALICE, created_at=CREATED_AT),
    BlockCreate(key=SECOND_KEY, subject_did=BOB, created_at=CREATED_AT),
]


def test_creates_are_written_as_one_batch(pds: FakePds) -> None:
    limit = open_repository(pds).apply_writes(CREATES, pds.issue_token())

    assert len(pds.requests) == 1
    assert pds.read_records(BLOCK) == {
        FIRST_KEY: {"$type": BLOCK, "subject": ALICE, "createdAt": CREATED_AT},
        SECOND_KEY: {"$type": BLOCK, "subject": BOB, "createdAt": CREATED_AT},
    }
    assert limit == LimitHeaders(remaining=5_000 - 6, reset_at=NOW + HOUR)


def test_deletes_are_written_as_one_batch(pds: FakePds) -> None:
    for key in (FIRST_KEY, SECOND_KEY, THIRD_KEY):
        pds.add_record(BLOCK, key, make_block())

    open_repository(pds).apply_writes(
        [BlockDelete(key=THIRD_KEY), BlockDelete(key=FIRST_KEY)], pds.issue_token()
    )

    assert len(pds.requests) == 1
    assert pds.blocks.keys() == {SECOND_KEY}


def make_results(*uris: object) -> dict[str, object]:
    return {"results": [{"uri": uri} for uri in uris]}


FIRST_URI = f"at://{FakePds.did}/{BLOCK}/{FIRST_KEY}"
SECOND_URI = f"at://{FakePds.did}/{BLOCK}/{SECOND_KEY}"


@pytest.mark.parametrize(
    "body",
    [
        pytest.param({}, id="no-results"),
        pytest.param({"results": 7}, id="results-not-a-list"),
        pytest.param({"results": ["synthetic", "synthetic"]}, id="result-not-an-object"),
        pytest.param(make_results(FIRST_URI), id="one-missing"),
        pytest.param(make_results(SECOND_URI, FIRST_URI), id="other-order"),
        pytest.param(make_results(FIRST_URI, SECOND_URI, SECOND_URI), id="one-too-many"),
        pytest.param(make_results(FIRST_URI, f"at://{ALICE}/{BLOCK}/{SECOND_KEY}"), id="other"),
    ],
)
def test_success_without_the_expected_records_is_uncertain(
    pds: FakePds, body: dict[str, object]
) -> None:
    headers = {
        "RateLimit-Remaining": "7",
        "RateLimit-Reset": str(int((NOW + HOUR).timestamp())),
    }
    pds.fail_next(httpx.Response(200, headers=headers, json=body))

    with pytest.raises(UncertainError) as caught:
        open_repository(pds).apply_writes(CREATES, pds.issue_token())

    assert caught.value.limit == LimitHeaders(remaining=7, reset_at=NOW + HOUR)


@pytest.mark.parametrize(
    "results",
    [
        pytest.param(None, id="no-results"),
        pytest.param([], id="empty"),
        pytest.param([{}], id="one-missing"),
        pytest.param([{}, "synthetic"], id="result-not-an-object"),
        pytest.param([{}, {"uri": SECOND_URI}], id="result-of-a-create"),
    ],
)
def test_success_without_a_result_for_each_delete_is_uncertain(
    pds: FakePds, results: object
) -> None:
    pds.fail_next(httpx.Response(200, json={"results": results}))

    with pytest.raises(UncertainError):
        open_repository(pds).apply_writes(
            [BlockDelete(key=FIRST_KEY), BlockDelete(key=SECOND_KEY)], pds.issue_token()
        )


# The fake PDS


def test_fake_pds_applies_a_batch_in_order(pds: FakePds) -> None:
    pds.add_record(BLOCK, FIRST_KEY, make_block(ALICE))

    result = send_writes(
        pds, create(THIRD_KEY, make_block(CAROL)), delete(FIRST_KEY), create(SECOND_KEY)
    )

    assert pds.blocks == {SECOND_KEY: ALICE, THIRD_KEY: CAROL}
    assert [entry.get("uri") for entry in result.body["results"]] == [
        f"at://{pds.did}/{BLOCK}/{THIRD_KEY}",
        None,
        f"at://{pds.did}/{BLOCK}/{SECOND_KEY}",
    ]


def assert_server_error(pds: FakePds, *writes: dict[str, Any]) -> None:
    """Send a batch that the server cannot carry out, and check that it says only that."""
    with pytest.raises(UncertainError, match="HTTP 500 InternalServerError"):
        send_writes(pds, *writes)


def test_fake_pds_rejects_a_batch_with_one_missing_delete(pds: FakePds) -> None:
    pds.add_record(BLOCK, FIRST_KEY, make_block())
    before = pds.blocks

    assert_server_error(pds, create(SECOND_KEY), delete(FIRST_KEY), delete(MISSING_KEY))

    assert pds.blocks == before


def test_fake_pds_rejects_a_batch_with_one_existing_key(pds: FakePds) -> None:
    pds.add_record(BLOCK, FIRST_KEY, make_block(ALICE))
    before = pds.blocks

    assert_server_error(pds, create(SECOND_KEY), create(FIRST_KEY, make_block(BOB)))
    assert_server_error(pds, create(SECOND_KEY), create(SECOND_KEY))

    assert pds.blocks == before


@pytest.mark.parametrize(
    "value",
    [
        pytest.param(make_block() | {"subject": "alice.example"}, id="subject-not-a-did"),
        pytest.param(make_block() | {"createdAt": "2026-01-02T03:04:05"}, id="time-without-zone"),
        pytest.param(make_block() | {"$type": FOLLOW}, id="other-type"),
        pytest.param(make_block(BOB), id="refused-subject"),
    ],
)
def test_fake_pds_rejects_a_batch_with_one_invalid_record(
    pds: FakePds, value: dict[str, Any]
) -> None:
    pds.refused_subjects.add(BOB)

    with pytest.raises(RejectedError) as caught:
        send_writes(pds, create(FIRST_KEY), create(SECOND_KEY, value))

    assert caught.value.name == "InvalidRequest"
    assert pds.blocks == {}


def test_fake_pds_accepts_at_most_200_writes(pds: FakePds) -> None:
    writes = [create(f"{FIRST_KEY[:-3]}{number:03}") for number in range(201)]

    with pytest.raises(RejectedError):
        send_writes(pds, *writes)
    assert pds.blocks == {}

    send_writes(pds, *writes[:200])
    assert len(pds.blocks) == 200


def test_fake_pds_charges_rejected_requests(clock: FakeClock) -> None:
    pds = FakePds(clock, hourly_limit=6, daily_limit=12)
    send_writes(pds, create(FIRST_KEY), create(SECOND_KEY))
    for _ in range(2):
        with pytest.raises(RateLimitedError) as hourly:
            send_writes(pds, create(THIRD_KEY))
    clock.time += HOUR

    # The hour is new, but the two rejected requests have used the rest of the day.
    with pytest.raises(RateLimitedError) as daily:
        send_writes(pds, create(THIRD_KEY))

    assert hourly.value.limit == LimitHeaders(remaining=0, reset_at=NOW + HOUR)
    assert daily.value.limit == LimitHeaders(remaining=0, reset_at=NOW + DAY)
    assert pds.blocks.keys() == {FIRST_KEY, SECOND_KEY}


def test_fake_pds_charges_failed_writes_but_not_refused_tokens(
    pds: FakePds, clock: FakeClock
) -> None:
    with pytest.raises(ExpiredTokenError) as refused:
        send_writes(pds, create(FIRST_KEY), token=FakePds(clock).issue_token())
    with pytest.raises(UncertainError) as failed:
        send_writes(pds, delete(MISSING_KEY))
    with pytest.raises(RejectedError) as invalid:
        send_writes(pds, create(FIRST_KEY, make_block("alice.example")))

    assert refused.value.limit is None
    assert failed.value.limit == LimitHeaders(remaining=5_000 - 1, reset_at=NOW + HOUR)
    assert invalid.value.limit == LimitHeaders(remaining=5_000 - 1 - 3, reset_at=NOW + HOUR)


def test_fake_pds_windows_do_not_roll(clock: FakeClock) -> None:
    pds = FakePds(clock, hourly_limit=6, daily_limit=100)
    send_writes(pds, create(FIRST_KEY))
    clock.time += HOUR - MINUTE
    end_of_window = send_writes(pds, create(SECOND_KEY)).limit
    clock.time += MINUTE + MINUTE

    # In a rolling hour, the second record would leave room for only one more.
    start_of_window = send_writes(pds, create(THIRD_KEY), create(MISSING_KEY)).limit

    assert end_of_window == LimitHeaders(remaining=0, reset_at=NOW + HOUR)
    assert start_of_window == LimitHeaders(remaining=0, reset_at=NOW + 2 * HOUR + MINUTE)


def test_fake_pds_reports_only_the_tightest_window(clock: FakeClock) -> None:
    pds = FakePds(clock, hourly_limit=9, daily_limit=14)

    first = send_writes(pds, create(FIRST_KEY), create(SECOND_KEY)).limit
    clock.time += HOUR
    second = send_writes(pds, create(THIRD_KEY), create(MISSING_KEY)).limit

    # The points left in the hour and in the day are 3 and 8, and then 3 and 2.
    assert first == LimitHeaders(remaining=3, reset_at=NOW + HOUR)
    assert second == LimitHeaders(remaining=2, reset_at=NOW + DAY)


def test_fake_pds_refuses_expired_tokens(pds: FakePds) -> None:
    old_token = pds.issue_token()
    pds.expire_tokens()

    with pytest.raises(ExpiredTokenError, match="ExpiredToken"):
        send_writes(pds, create(FIRST_KEY), token=old_token)
    send_writes(pds, create(FIRST_KEY), token=pds.issue_token())

    assert pds.blocks.keys() == {FIRST_KEY}


@pytest.mark.parametrize(
    ("fault", "is_written"),
    [
        pytest.param(Fault.DROP_REQUEST, False, id="request-dropped"),
        pytest.param(Fault.DROP_RESPONSE, True, id="response-dropped"),
        pytest.param(Fault.HOLD_REQUEST, False, id="request-held"),
        pytest.param(httpx.Response(503), False, id="status"),
    ],
)
def test_fake_pds_fault_applies_to_one_request(
    pds: FakePds, fault: Fault | httpx.Response, is_written: bool
) -> None:
    pds.fail_next(fault)

    with pytest.raises(UncertainError):
        send_writes(pds, create(FIRST_KEY))
    assert (FIRST_KEY in pds.blocks) == is_written

    send_writes(pds, create(SECOND_KEY))
    assert SECOND_KEY in pds.blocks


def test_fake_pds_carries_out_a_held_request_later(pds: FakePds, clock: FakeClock) -> None:
    pds.fail_next(Fault.HOLD_REQUEST, Fault.HOLD_REQUEST)
    for key in (FIRST_KEY, SECOND_KEY):
        with pytest.raises(UncertainError):
            send_writes(pds, create(key))
    send_writes(pds, create(FIRST_KEY))

    # The first request arrives after its resend, so its key is taken.
    assert pds.carry_out_held_request().status_code == 500
    assert pds.carry_out_held_request().status_code == 200

    assert pds.held_requests == []
    assert pds.blocks.keys() == {FIRST_KEY, SECOND_KEY}


def test_fake_pds_timeout_takes_as_long_as_the_client_waits(pds: FakePds, clock: FakeClock) -> None:
    pds.fail_next(Fault.DROP_RESPONSE)

    with pytest.raises(UncertainError):
        send_writes(pds, create(FIRST_KEY))

    assert clock.time == NOW + timedelta(seconds=30)
    assert pds.requests[0].time == NOW


def test_fake_pds_keys_made_by_hand_differ_from_the_keys_of_the_service(pds: FakePds) -> None:
    manual_keys = [pds.block(ALICE), pds.block(ALICE)]

    service_key = next_record_key(NOW, None)
    next_service_key = next_record_key(NOW, service_key)

    assert len({*manual_keys, service_key, next_service_key}) == 4
    assert manual_keys == sorted(manual_keys)
