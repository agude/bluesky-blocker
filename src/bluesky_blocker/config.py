"""Settings read from environment variables."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path

HANDLE_VARIABLE = "BSKY_HANDLE"
APP_PASSWORD_VARIABLE = "BSKY_APP_PASSWORD"
HOURLY_CAP_VARIABLE = "BLUESKY_BLOCKER_HOURLY_CAP"
DAILY_CAP_VARIABLE = "BLUESKY_BLOCKER_DAILY_CAP"
DATA_DIRECTORY_VARIABLE = "BLUESKY_BLOCKER_DATA_DIR"
MAXIMUM_JOB_SIZE_VARIABLE = "BLUESKY_BLOCKER_MAX_JOB_SIZE"

# Bluesky allows 5,000 points per rolling hour and 35,000 per rolling 24 hours.
# The defaults leave the rest for the account's normal posts, likes, and follows.
DEFAULT_HOURLY_CAP = 4_500
DEFAULT_DAILY_CAP = 30_000
DEFAULT_DATA_DIRECTORY = Path("/data")
# What the default caps allow in one day.
DEFAULT_MAXIMUM_JOB_SIZE = 10_000

# What Bluesky charges for each record in a write request.
POINTS_PER_CREATE = 3
POINTS_PER_DELETE = 1


class SettingsError(ValueError):
    """An environment variable is missing or has an invalid value."""


@dataclass(frozen=True, kw_only=True)
class Settings:
    """The account, rate-limit caps, and storage location for one ledger.

    Caps are in rate-limit points. The maximum job size is the most accounts that one job may
    block. It protects the account from a program that starts whatever it previewed.

    Raises SettingsError if the hourly cap cannot fit one create or exceeds the daily cap, or if
    the maximum job size is less than 1.
    """

    handle: str
    # Only the worker signs in, so only the worker requires a password.
    app_password: str | None = field(default=None, repr=False)
    hourly_cap: int
    daily_cap: int
    data_directory: Path
    maximum_job_size: int = DEFAULT_MAXIMUM_JOB_SIZE

    def __post_init__(self) -> None:
        if self.hourly_cap < POINTS_PER_CREATE:
            raise SettingsError(
                f"{HOURLY_CAP_VARIABLE} is {self.hourly_cap}, "
                f"but one block costs {POINTS_PER_CREATE} points"
            )
        if self.hourly_cap > self.daily_cap:
            raise SettingsError(
                f"{HOURLY_CAP_VARIABLE} is {self.hourly_cap}, "
                f"which is more than {DAILY_CAP_VARIABLE} at {self.daily_cap}"
            )
        if self.maximum_job_size < 1:
            raise SettingsError(
                f"{MAXIMUM_JOB_SIZE_VARIABLE} is {self.maximum_job_size}, but must be at least 1"
            )


def read_settings(environment: Mapping[str, str]) -> Settings:
    """Read settings from environment variables, treating an empty value as unset.

    Raises SettingsError if the handle is missing or a number is invalid.
    """
    handle = environment.get(HANDLE_VARIABLE)
    if not handle:
        raise SettingsError(f"{HANDLE_VARIABLE} is not set")

    return Settings(
        handle=handle,
        app_password=environment.get(APP_PASSWORD_VARIABLE) or None,
        hourly_cap=_read_number(environment, HOURLY_CAP_VARIABLE, default=DEFAULT_HOURLY_CAP),
        daily_cap=_read_number(environment, DAILY_CAP_VARIABLE, default=DEFAULT_DAILY_CAP),
        data_directory=Path(environment.get(DATA_DIRECTORY_VARIABLE) or DEFAULT_DATA_DIRECTORY),
        maximum_job_size=_read_number(
            environment, MAXIMUM_JOB_SIZE_VARIABLE, default=DEFAULT_MAXIMUM_JOB_SIZE
        ),
    )


def _read_number(environment: Mapping[str, str], variable: str, *, default: int) -> int:
    value = environment.get(variable)
    if not value:
        return default
    try:
        return int(value)
    except ValueError as error:
        raise SettingsError(f"{variable} is {value!r}, which is not a whole number") from error
