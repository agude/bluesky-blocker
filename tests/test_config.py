"""Tests for reading settings from the environment."""

from pathlib import Path

import pytest

from bluesky_blocker.config import (
    DEFAULT_DAILY_CAP,
    DEFAULT_DATA_DIRECTORY,
    DEFAULT_HOURLY_CAP,
    DEFAULT_MAXIMUM_JOB_SIZE,
    POINTS_PER_CREATE,
    SettingsError,
    read_settings,
)

HANDLE = "alice.example"


def test_supplied_values_are_read() -> None:
    settings = read_settings(
        {
            "BSKY_HANDLE": HANDLE,
            "BSKY_APP_PASSWORD": "synthetic-password",
            "BLUESKY_BLOCKER_HOURLY_CAP": "120",
            "BLUESKY_BLOCKER_DAILY_CAP": "900",
            "BLUESKY_BLOCKER_DATA_DIR": "/srv/ledger",
            "BLUESKY_BLOCKER_MAX_JOB_SIZE": "250",
        }
    )

    assert settings.handle == HANDLE
    assert settings.app_password == "synthetic-password"
    assert settings.hourly_cap == 120
    assert settings.daily_cap == 900
    assert settings.data_directory == Path("/srv/ledger")
    assert settings.maximum_job_size == 250


@pytest.mark.parametrize(
    "optional_variables",
    [
        pytest.param({}, id="unset"),
        pytest.param(
            {
                "BSKY_APP_PASSWORD": "",
                "BLUESKY_BLOCKER_HOURLY_CAP": "",
                "BLUESKY_BLOCKER_DAILY_CAP": "",
                "BLUESKY_BLOCKER_DATA_DIR": "",
                "BLUESKY_BLOCKER_MAX_JOB_SIZE": "",
            },
            id="empty",
        ),
    ],
)
def test_only_the_handle_is_required(optional_variables: dict[str, str]) -> None:
    settings = read_settings({"BSKY_HANDLE": HANDLE, **optional_variables})

    assert settings.app_password is None
    assert settings.hourly_cap == DEFAULT_HOURLY_CAP
    assert settings.daily_cap == DEFAULT_DAILY_CAP
    assert settings.data_directory == DEFAULT_DATA_DIRECTORY
    assert settings.maximum_job_size == DEFAULT_MAXIMUM_JOB_SIZE


@pytest.mark.parametrize(
    "environment",
    [pytest.param({}, id="unset"), pytest.param({"BSKY_HANDLE": ""}, id="empty")],
)
def test_missing_handle_is_rejected(environment: dict[str, str]) -> None:
    with pytest.raises(SettingsError, match="BSKY_HANDLE"):
        read_settings(environment)


@pytest.mark.parametrize(
    ("hourly_cap", "daily_cap", "rejected_variable"),
    [
        pytest.param(
            str(POINTS_PER_CREATE - 1),
            str(DEFAULT_DAILY_CAP),
            "BLUESKY_BLOCKER_HOURLY_CAP",
            id="hourly-below-one-create",
        ),
        pytest.param("101", "100", "BLUESKY_BLOCKER_HOURLY_CAP", id="hourly-above-daily"),
        pytest.param(
            "many",
            str(DEFAULT_DAILY_CAP),
            "BLUESKY_BLOCKER_HOURLY_CAP",
            id="hourly-not-a-number",
        ),
        pytest.param("100", "many", "BLUESKY_BLOCKER_DAILY_CAP", id="daily-not-a-number"),
    ],
)
def test_invalid_caps_rejected_at_startup(
    hourly_cap: str, daily_cap: str, rejected_variable: str
) -> None:
    with pytest.raises(SettingsError, match=rejected_variable):
        read_settings(
            {
                "BSKY_HANDLE": HANDLE,
                "BLUESKY_BLOCKER_HOURLY_CAP": hourly_cap,
                "BLUESKY_BLOCKER_DAILY_CAP": daily_cap,
            }
        )


@pytest.mark.parametrize("size", ["0", "many"])
def test_invalid_maximum_job_size_is_rejected(size: str) -> None:
    with pytest.raises(SettingsError, match="BLUESKY_BLOCKER_MAX_JOB_SIZE"):
        read_settings({"BSKY_HANDLE": HANDLE, "BLUESKY_BLOCKER_MAX_JOB_SIZE": size})


def test_smallest_valid_caps_are_accepted() -> None:
    settings = read_settings(
        {
            "BSKY_HANDLE": HANDLE,
            "BLUESKY_BLOCKER_HOURLY_CAP": str(POINTS_PER_CREATE),
            "BLUESKY_BLOCKER_DAILY_CAP": str(POINTS_PER_CREATE),
        }
    )

    assert settings.hourly_cap == settings.daily_cap == POINTS_PER_CREATE


def test_password_is_absent_from_repr() -> None:
    password = "synthetic-password"

    settings = read_settings({"BSKY_HANDLE": HANDLE, "BSKY_APP_PASSWORD": password})

    assert settings.app_password == password
    assert password not in repr(settings)
