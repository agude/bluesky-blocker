"""Command-line interface for bluesky-blocker."""

import argparse
from collections.abc import Sequence

from bluesky_blocker import __version__


def build_parser() -> argparse.ArgumentParser:
    """Build the argument parser for bluesky-blocker."""
    parser = argparse.ArgumentParser(
        prog="bluesky-blocker",
        description="Block large lists of Bluesky accounts within the rate limits, and undo any run.",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run bluesky-blocker and return its exit status."""
    build_parser().parse_args(argv)
    return 0
