"""Tests for the pages of the website, without a browser."""

import json
import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

from bluesky_blocker import pages
from bluesky_blocker.candidates import CandidatesError
from bluesky_blocker.collection import parse_page_url
from bluesky_blocker.pages import ASSETS

STATIC_DIRECTORY = Path(pages.__file__).parent / "static"
PROFILE = "https://bsky.app/profile"
ADDRESSES = [
    f"{PROFILE}/alice.example",
    f"  {PROFILE}/did:plc:alice/  ",
    f"{PROFILE}/alice.example?ref_src=embed",
    f"{PROFILE}/alice.example/post/3kabc",
    f"{PROFILE}/alice.example/post/3kabc/#top",
    f"{PROFILE}/alice.example/lists/3kabc",
    f"{PROFILE}/alice.example/feed/3kabc",
    f"{PROFILE}/alice.example/post/",
    f"{PROFILE}/alice.example/post/3kabc/liked-by",
    PROFILE,
    "https://bsky.app.evil.example/profile/alice.example",
    "http://bsky.app/profile/alice.example",
    "alice.example",
    "",
]


def find_page_type(address: str) -> str | None:
    try:
        return str(parse_page_url(address).type)
    except CandidatesError:
        return None


def test_scripts_decide_as_the_documents_say(tmp_path: Path) -> None:
    node = shutil.which("node")
    if node is None:
        # Every runner of GitHub has it, so there a test that is left out would hide a mistake.
        assert "CI" not in os.environ
        pytest.skip("Node.js is not installed")
    shutil.copytree(STATIC_DIRECTORY, tmp_path, dirs_exist_ok=True)
    shutil.copy(Path(__file__).parent / "logic.test.mjs", tmp_path)
    (tmp_path / "package.json").write_text('{"type": "module"}')
    examples = [(address, find_page_type(address)) for address in ADDRESSES]

    result = subprocess.run(
        [node, "--test", "logic.test.mjs"],
        cwd=tmp_path,
        env={**os.environ, "PAGE_EXAMPLES": json.dumps(examples)},
        capture_output=True,
        text=True,
        timeout=60,
    )

    assert result.returncode == 0, result.stdout + result.stderr
    assert re.search(r"pass [1-9]\d", result.stdout)


@pytest.mark.parametrize(
    "page", [pages.BLOCK_PAGE, pages.JOBS_PAGE, pages.JOB_PAGE, pages.ACCOUNT_PAGE]
)
def test_page_has_every_file_and_element_that_it_uses(page: str) -> None:
    """A wrong name would show only in a browser, as a page that stays empty."""
    names = set(re.findall(r'"/static/([^"]+)"', page))
    used_ids: set[str] = set()
    waiting = set(names)
    while waiting:
        name = waiting.pop()
        text = ASSETS[name][0].decode()
        used_ids |= set(re.findall(r'\bfind\("([^"]+)"\)', text))
        imports = set(re.findall(r'from "\./([^"]+)"', text))
        waiting |= imports - names
        names |= imports

    assert "common.js" in names
    assert used_ids
    assert used_ids <= set(re.findall(r'\bid="([^"]+)"', page))


def test_job_page_has_a_button_for_each_action() -> None:
    actions = {"start", "discard", "stop", "resume", "undo", "rerun"}
    logic = (
        ASSETS["logic.js"][0].decode().partition("function listActions")[2].partition("\n}\n")[0]
    )
    table = ASSETS["job.js"][0].decode().partition("const ACTIONS")[2].partition("\n};\n")[0]

    assert set(re.findall(r'"(start|discard|stop|resume|undo|rerun)"', logic)) == actions
    assert set(re.findall(r"^  (?:async )?(\w+)(?:\(\)|:)", table, re.M)) == actions
    assert actions <= set(re.findall(r'<button id="(\w+)"', pages.JOB_PAGE))


def test_problem_cannot_change_the_page() -> None:
    page = pages.make_sign_in_page("<script>x</script>")

    assert "&lt;script&gt;" in page
    assert "<script" not in page
