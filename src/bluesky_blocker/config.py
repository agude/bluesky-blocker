"""Settings read from environment variables."""

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlsplit

from bluesky_blocker.xrpc import is_https_origin, is_https_url

APP_PASSWORD_VARIABLE = "BSKY_APP_PASSWORD"
HOURLY_CAP_VARIABLE = "BLUESKY_BLOCKER_HOURLY_CAP"
DAILY_CAP_VARIABLE = "BLUESKY_BLOCKER_DAILY_CAP"
DATA_DIRECTORY_VARIABLE = "BLUESKY_BLOCKER_DATA_DIR"
MAXIMUM_JOB_SIZE_VARIABLE = "BLUESKY_BLOCKER_MAX_JOB_SIZE"
MAXIMUM_SEARCH_SIZE_VARIABLE = "BLUESKY_BLOCKER_MAX_SEARCH_SIZE"
WEB_ORIGIN_VARIABLE = "BLUESKY_BLOCKER_WEB_ORIGIN"
WEB_CLIENT_ID_VARIABLE = "BLUESKY_BLOCKER_WEB_CLIENT_ID"
CONNECT_CLIENT_ID_VARIABLE = "BLUESKY_BLOCKER_CONNECT_CLIENT_ID"

# Bluesky allows 5,000 points per rolling hour and 35,000 per rolling 24 hours.
# The defaults leave the rest for the account's normal posts, likes, and follows.
DEFAULT_HOURLY_CAP = 4_500
DEFAULT_DAILY_CAP = 30_000
DEFAULT_DATA_DIRECTORY = Path("/data")
# What the default caps allow in one day.
DEFAULT_MAXIMUM_JOB_SIZE = 10_000
# Reading this many takes about 6 minutes, and no job goes on during that time.
DEFAULT_MAXIMUM_SEARCH_SIZE = 100_000

# What Bluesky charges for each record in a write request.
POINTS_PER_CREATE = 3
POINTS_PER_DELETE = 1


class SettingsError(ValueError):
    """An environment variable is missing or has an invalid value."""


@dataclass(frozen=True, kw_only=True)
class Settings:
    """The rate-limit caps and the storage location for one ledger.

    Caps are in rate-limit points. The maximum job size is the most accounts that one job may
    block, unless its start allows more. It protects the account from a program that starts
    whatever it previewed. The maximum search size is the most accounts that one page may lead to.

    Raises SettingsError if the hourly cap cannot fit one create or exceeds the daily cap, or if
    one of the sizes is less than 1.
    """

    # Only the worker uses this, and only while there is no sign-in with OAuth.
    app_password: str | None = field(default=None, repr=False)
    hourly_cap: int
    daily_cap: int
    data_directory: Path
    maximum_job_size: int = DEFAULT_MAXIMUM_JOB_SIZE
    maximum_search_size: int = DEFAULT_MAXIMUM_SEARCH_SIZE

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
        sizes = {
            MAXIMUM_JOB_SIZE_VARIABLE: self.maximum_job_size,
            MAXIMUM_SEARCH_SIZE_VARIABLE: self.maximum_search_size,
        }
        for variable, size in sizes.items():
            if size < 1:
                raise SettingsError(f"{variable} is {size}, but must be at least 1")


_LOCAL_ORIGIN_PATTERN = re.compile(r"http://127\.0\.0\.1(:[1-9][0-9]{0,4})?")


@dataclass(frozen=True, kw_only=True)
class WebSettings:
    """The address of the website, as browsers show it, and its name at Bluesky.

    `client_id` is the address of a public file. It is None for a website on 127.0.0.1, which
    only the browser on the same computer can open.

    `connect_client_id` is that of a second file, for the right to block. Without it, only the
    command line can connect the account. A website on 127.0.0.1 can do so without a file.

    Raises SettingsError if the two do not fit together.
    """

    origin: str
    client_id: str | None = None
    connect_client_id: str | None = None

    def __post_init__(self) -> None:
        files = {
            WEB_CLIENT_ID_VARIABLE: self.client_id,
            CONNECT_CLIENT_ID_VARIABLE: self.connect_client_id,
        }
        if _LOCAL_ORIGIN_PATTERN.fullmatch(self.origin):
            for variable, address in files.items():
                if address is not None:
                    raise SettingsError(f"{variable} is not for a website on 127.0.0.1")
            if self.origin.endswith(":80"):
                raise SettingsError(f"{WEB_ORIGIN_VARIABLE} must leave out the usual port, 80")
            return
        if (
            not is_https_origin(self.origin)
            or self.origin != self.origin.lower()
            or self.origin.endswith(":443")
        ):
            raise SettingsError(
                f"{WEB_ORIGIN_VARIABLE} is {self.origin!r}, but must be like "
                "https://blocker.example.com, in lower case and without a slash at the end"
            )
        if self.client_id is None:
            raise SettingsError(f"{WEB_ORIGIN_VARIABLE} needs {WEB_CLIENT_ID_VARIABLE} too")
        for variable, address in files.items():
            if address is None:
                continue
            parts = urlsplit(address)
            # Bluesky refuses the address of a file with a port.
            if not is_https_url(address) or parts.path in ("", "/") or ":" in parts.netloc:
                raise SettingsError(
                    f"{variable} is {address!r}, but must be the https address of a public file, "
                    "without a port"
                )
        if self.client_id == self.connect_client_id:
            raise SettingsError(
                f"{WEB_CLIENT_ID_VARIABLE} and {CONNECT_CLIENT_ID_VARIABLE} must be two files"
            )

    @property
    def host(self) -> str:
        """What a browser sends as the host, with a port only if it is not the usual one."""
        return urlsplit(self.origin).netloc

    @property
    def is_local(self) -> bool:
        """Whether the website is only for the browser on the same computer, without HTTPS."""
        return self.client_id is None

    @property
    def can_connect(self) -> bool:
        """Whether a browser can give the worker the right to block."""
        return self.is_local or self.connect_client_id is not None


def read_web_settings(environment: Mapping[str, str]) -> WebSettings | None:
    """Read the settings of the website, or return None if browsers cannot use it.

    Raises SettingsError if they are not valid.
    """
    origin = environment.get(WEB_ORIGIN_VARIABLE)
    client_id = environment.get(WEB_CLIENT_ID_VARIABLE) or None
    connect_client_id = environment.get(CONNECT_CLIENT_ID_VARIABLE) or None
    if not origin:
        for variable in (WEB_CLIENT_ID_VARIABLE, CONNECT_CLIENT_ID_VARIABLE):
            if environment.get(variable):
                raise SettingsError(f"{variable} needs {WEB_ORIGIN_VARIABLE} too")
        return None
    return WebSettings(origin=origin, client_id=client_id, connect_client_id=connect_client_id)


def read_settings(environment: Mapping[str, str]) -> Settings:
    """Read settings from environment variables, treating an empty value as unset.

    Raises SettingsError if a number is invalid.
    """
    return Settings(
        app_password=environment.get(APP_PASSWORD_VARIABLE) or None,
        hourly_cap=_read_number(environment, HOURLY_CAP_VARIABLE, default=DEFAULT_HOURLY_CAP),
        daily_cap=_read_number(environment, DAILY_CAP_VARIABLE, default=DEFAULT_DAILY_CAP),
        data_directory=Path(environment.get(DATA_DIRECTORY_VARIABLE) or DEFAULT_DATA_DIRECTORY),
        maximum_job_size=_read_number(
            environment, MAXIMUM_JOB_SIZE_VARIABLE, default=DEFAULT_MAXIMUM_JOB_SIZE
        ),
        maximum_search_size=_read_number(
            environment, MAXIMUM_SEARCH_SIZE_VARIABLE, default=DEFAULT_MAXIMUM_SEARCH_SIZE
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
