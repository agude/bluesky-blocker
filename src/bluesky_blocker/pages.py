"""The HTML pages of the website. Every text that is not fixed here must go through `escape`."""

from html import escape

_PAGE = """<!doctype html>
<html lang="en">
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>bluesky-blocker</title>
<h1>bluesky-blocker</h1>
{content}
</html>
"""

_SIGN_IN_FORM = """<form method="post" action="/sign-in">
<button>Sign in with Bluesky</button>
</form>"""

_SIGN_OUT_FORM = """<form method="post" action="/sign-out">
<button>Sign out</button>
</form>"""


def make_home_page(*, is_signed_in: bool) -> str:
    """Return the start page. It says nothing about the account to a stranger."""
    if is_signed_in:
        return _PAGE.format(content=f"<p>This browser is signed in.</p>\n{_SIGN_OUT_FORM}")
    return _PAGE.format(content=_SIGN_IN_FORM)


def make_problem_page(problem: str) -> str:
    """Return a page that says why a sign-in failed, with a way to try again."""
    return _PAGE.format(
        content=f"<p>The sign-in did not work: {escape(problem)}.</p>\n{_SIGN_IN_FORM}"
    )
