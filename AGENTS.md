# AGENTS.md

Guidance for coding agents that work in this repository.

## Project

bluesky-blocker is a Python package with the import name `bluesky_blocker`
and a `src/` layout. It supports Python 3.11 and newer.

Bots run it today, and it will later be the back end of a website. Design for
those callers, not for a person at a terminal:

- Keep the rules in modules that take values and return values. The
  command-line interface only parses arguments and prints results.
- A caller must not have to parse prose to learn a result or the kind of an
  error.
- Safe behavior is the default. Turning a protection off takes an explicit
  argument, applies to one job, and is stored in the ledger.

Only `web.py` may import Starlette or uvicorn, because the command line works without the `web`
extra.

The pages of the website are plain files in `src/bluesky_blocker/static`, without a build step:

- `logic.js` decides what to show and send. It touches neither the page nor the network, and
  `tests/logic.test.mjs` tests it with Node.js, which `just test` needs in CI.
- Names and descriptions come from strangers. Make them text with `textContent` or `make`, never
  HTML. The Content-Security-Policy refuses `innerHTML`.

## Commands

Use the `just` recipes. CI calls the same recipes, so a local pass predicts a
CI pass.

| Recipe | Effect |
| --- | --- |
| `just sync` | Installs the locked environment. |
| `just lint` | Runs ruff, ruff format in check mode, actionlint, and zizmor. Read-only. |
| `just format` | Applies ruff format and the safe ruff fixes. |
| `just type-check` | Runs mypy in strict mode. |
| `just test` | Runs pytest with a 90% branch-coverage floor. |
| `just mutate` | Runs mutation tests on the modules that `tool.mutmut` lists in `pyproject.toml`. Fails unless the tests kill every mutant. |
| `just check` | Runs lint, type-check, and test. Run it before every commit. |
| `just build package-check` | Builds the package, installs the wheel in a clean environment, and smoke-tests it. |
| `just lock` | Updates `uv.lock` after a dependency change. |
| `just release <bump>` | Bumps the version, commits, and tags. Does not push. |

## Rules

- This repository is public. Commit only synthetic data: no real handles,
  DIDs, post text, candidates files, or ledgers.
- The working plan is `plan.md` in the repository root. It is ignored by Git
  and must stay that way, because it names private accounts and hosts.
- Use uv for every Python operation. Add dependencies with `uv add` or
  `uv add --dev`, and commit `uv.lock`.
- `exclude-newer = "7 days"` in `pyproject.toml` hides releases younger than
  a week. Do not remove it to get a newer release; wait for the release to
  age.
- The version exists only in `pyproject.toml`. Change it with
  `just release`. Code reads it with `importlib.metadata.version()`.
- Workflows call `just` recipes and nothing else, apart from setup steps. To
  change what CI does, change a recipe.
- Actions are pinned to a full commit SHA with a `# vX.Y.Z` comment, every
  checkout sets `persist-credentials: false`, and each workflow starts from
  `permissions: {}`. zizmor enforces this in `just lint`.
- Dependabot does not update these pins, so bump them by hand:
  - `just-version` in every workflow.
  - The uv `version` in the CI lint job. It matches the uv in Dependabot's
    updater, so the lint job proves that Dependabot can update `uv.lock`.
    Raise it, and `required-version` in `pyproject.toml`, only after a
    Dependabot job log shows a newer uv.
- Each test-matrix leg sets `UV_PYTHON`. Without it, uv follows
  `.python-version` and every leg tests the same interpreter.
- A Python version in the test matrix is a support claim. Keep the matrix,
  the classifiers, `requires-python`, ruff's `target-version`, and mypy's
  `python_version` consistent.
- Run `just mutate` after you change a module that `tool.mutmut` lists, or its
  tests. `just check` does not run it, but CI does. If a mutant survives, add a
  test or simplify the code. Do not suppress it.
- The pre-commit hook runs `just lint` and changes nothing. If it fails, run
  `just format`, then commit again.
