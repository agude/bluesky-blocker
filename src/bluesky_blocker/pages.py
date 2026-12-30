"""The HTML pages of the website, and the files that they use.

The files in `static` hold no secret, and their scripts read everything else from the API. Every
text that is not fixed here must go through `escape`.
"""

from html import escape
from importlib.resources import files

_STATIC_FILES = files("bluesky_blocker") / "static"

_CONTENT_TYPES = {".css": "text/css", ".js": "text/javascript"}

# The files that a browser may ask for by name, with their content and its type.
ASSETS = {
    file.name: (file.read_bytes(), content_type)
    for file in _STATIC_FILES.iterdir()
    for suffix, content_type in _CONTENT_TYPES.items()
    if file.name.endswith(suffix)
}

_PAGE = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>bluesky-blocker</title>
<link rel="stylesheet" href="/static/app.css">
{script}</head>
<body>
{header}<main>
{content}
</main>
</body>
</html>
"""

_HEADER = """<header>
<nav>
<a href="/"{block_mark}>Block</a>
<a href="/jobs"{jobs_mark}>Jobs</a>
<a href="/account"{account_mark}>Account</a>
</nav>
<form method="post" action="/sign-out"><button class="plain">Sign out</button></form>
</header>
"""

_SIGN_IN_FORM = """<h1>bluesky-blocker</h1>
{problem}<form method="post" action="/sign-in">
<button class="main">Sign in with Bluesky</button>
</form>"""

_CURRENT = ' aria-current="page"'


def make_sign_in_page(problem: str | None = None) -> str:
    """Return the page for a stranger, and say why the last sign-in failed, if it did.

    It says nothing about the account.
    """
    text = ""
    if problem is not None:
        text = f'<p class="card notice">The sign-in did not work: {escape(problem)}.</p>\n'
    return _PAGE.format(script="", header="", content=_SIGN_IN_FORM.format(problem=text))


def _make_app_page(name: str) -> str:
    """Return a page whose script has the same name as its content."""
    return _PAGE.format(
        script=f'<script type="module" src="/static/{name}.js"></script>\n',
        header=_HEADER.format(
            block_mark=_CURRENT if name == "block" else "",
            jobs_mark=_CURRENT if name == "jobs" else "",
            account_mark=_CURRENT if name == "account" else "",
        ),
        content=(_STATIC_FILES / f"{name}.html").read_text(encoding="utf-8").strip(),
    )


BLOCK_PAGE = _make_app_page("block")
JOBS_PAGE = _make_app_page("jobs")
JOB_PAGE = _make_app_page("job")
ACCOUNT_PAGE = _make_app_page("account")
