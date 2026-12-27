"""Tests for the package metadata."""

import tomllib
from pathlib import Path

import bluesky_blocker

PYPROJECT = Path(__file__).resolve().parent.parent / "pyproject.toml"


def test_version_matches_pyproject() -> None:
    project = tomllib.loads(PYPROJECT.read_text(encoding="utf-8"))["project"]
    assert bluesky_blocker.__version__ == project["version"]
