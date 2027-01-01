# bluesky-blocker

Block large lists of Bluesky accounts within the rate limits, and undo any run.

## Usage

A **job** blocks a list of accounts or reverts an earlier job. You save a job as a preview,
check it, and start it. One **worker** process then carries out the started jobs, one batch at a
time, and waits whenever a rate limit would be exceeded. With the default caps, it makes at
most 10,000 blocks per day, so a large job takes days. You can stop and restart the worker at
any time.

### Settings

| Variable | Meaning | Default |
| --- | --- | --- |
| `BLUESKY_BLOCKER_DATA_DIR` | An existing directory for the ledger | `/data` |
| `BLUESKY_BLOCKER_HOURLY_CAP` | The most points to use in any hour | 4,500 of Bluesky's 5,000 |
| `BLUESKY_BLOCKER_DAILY_CAP` | The most points to use in any 24 hours | 30,000 of Bluesky's 35,000 |
| `BLUESKY_BLOCKER_MAX_JOB_SIZE` | The most accounts that one job may block without `--allow-large` | 10,000 |
| `BLUESKY_BLOCKER_MAX_SEARCH_SIZE` | The most unique accounts that one page or multi-post search may lead to | 100,000 |

A block costs 3 points, and removing one costs 1. Write the numbers without commas. `start`
refuses a block job above the maximum size, but a revert can have any size.

The directory holds the ledger, `state.db`, which records every block that this program made.
`revert` needs it. Keep it on a local disk, and use one directory for each Bluesky account.

### Sign in

```sh
bluesky-blocker sign-in alice.example   # Later, `sign-in` alone is enough.
```

The first sign-in gives the ledger its account, so it comes before everything else. No other
account can use that ledger later.

The command prints a link. Open it on any device, and approve on Bluesky's own page. The browser
then shows an error page, because nothing answers at the address that Bluesky sends it to. Copy the
whole address of that page, and paste it into the terminal.

This gives the program the right to create and delete blocks of your account, and nothing else. It
never sees your password. A sign-in lasts two weeks, and `status` shows when it ends. `sign-out`
ends it earlier.

The tokens are in the `oauth` directory of the data directory, which only the user of the program
can read. They let their holder block and unblock from your account, so do not copy them, and do
not share them with another container.

The worker renews the tokens by itself until the sign-in ends. Then the jobs pause, and `status`
says so. Sign in again, and they go on by themselves. The worker first reads your follows again,
so an account that you followed in the meantime is not blocked. If the sign-in ends while the
result of a batch is unknown, the jobs go on after two hours at the earliest.

### Block accounts

Start the worker, and leave it running:

```sh
bluesky-blocker worker
```

Then, in another terminal with the same settings:

```sh
bluesky-blocker preview --dids accounts.txt    # One DID or handle on each line.
bluesky-blocker items 1 --excluded following   # Check who is left out, and why.
bluesky-blocker deselect 1 alice.example       # Leave out one more account.
bluesky-blocker start 1 --expect 1234          # The number that the last command showed.
bluesky-blocker status
```

A preview leaves out your own account, the accounts that you follow or already block, handles
that nobody has, and, for a candidates file, the authors of the target posts. `select` puts an
account back into a job, except your own, those that you already block, and handles that nobody
has. To undo a `deselect`, use `clear-choice` and not `select`: a selected account is blocked even if
you follow it before the job starts.

`collect` makes the same preview from the address of a page on bsky.app:

```sh
bluesky-blocker collect https://bsky.app/profile/alice.example/post/3kabc --likers --reposters
bluesky-blocker collect https://bsky.app/profile/alice.example --followers
bluesky-blocker collect https://bsky.app/profile/alice.example/lists/3kabc --members
```

It stops if the page leads to more accounts than `BLUESKY_BLOCKER_MAX_SEARCH_SIZE`, and then saves
nothing. Accounts that you already block count too. Bluesky leaves some accounts out, so a post can
show a few more likes than `collect` finds.

The job keeps what the post said, with the post that it quotes, so that you can still see it after
you have blocked the author. For a candidates file, the worker reads the posts whose likers or
reposters the file has. `posts` shows them. The ledger has only the addresses of their pictures.

`--include-followed` turns off the check for accounts that you follow, for that job only.
The preview names each of them. The authors of the target posts, and accounts that you follow
later, are still left out.

The preview also points out people that you may know, although you do not follow them. It blocks them
like all others, unless you leave them out. There are two kinds of tie:

- `direct`: they follow you, or you have liked, reposted, quoted, or answered one of their posts.
- `circle`: at least 5 of the accounts that you follow also follow them.

`items JOB --tie any` lists them, and the website shows them first, with the reasons. While it has
nothing else to do, the worker finds out about them from public data. This takes some minutes the
first time, and until then, `are_ties_complete` in `status --json` is false.

`start` refuses a job that would block more accounts than `BLUESKY_BLOCKER_MAX_JOB_SIZE`, so that a
mistake cannot block a huge number of people. `--allow-large` lifts that limit for this one job.

`start` queues nothing if the job would now block another number of accounts than `--expect`
says. `preview`, `collect`, `start`, `resume`, and `revert` first read whom you follow, and ask
Bluesky which of the job's accounts you already block. This takes one request for 30 accounts,
however many blocks you have. Bluesky's answer can be a few seconds old, so somebody whom you block
by hand just before a start can get a second block.

### Undo a job

```sh
bluesky-blocker revert 1               # Save a preview of the revert, as job 2.
bluesky-blocker start 2 --expect 1234  # Delete the blocks.
```

- `--post URL` reverts only the accounts that this one post brought into the job.
- If another started job blocks the same account, its block stays. `--include-overlapping`
  deletes those blocks too.
- A revert never deletes a block that you made yourself.

### Backups

While jobs run, the worker saves a copy of the ledger to `backup/state.db` in the data directory
every hour, and after each job ends. Copy that file to another computer, and not `state.db` itself,
which can be in the middle of a change.

To restore it, stop the worker, delete `state.db`, `state.db-wal`, and `state.db-shm`, and copy the
file to `state.db`. The restored ledger does not know the blocks made after the copy, and `revert`
would miss them. To get them back, start the worker, and then use `rebuild` for each job that has
lost some.

### Get a lost job back

Every block of a job has the same creation time, down to the millisecond. If the ledger is lost or
was restored from an older copy, this time finds the blocks of a job again. A new ledger needs a
`sign-in` first.

```sh
bluesky-blocker rebuild                                         # List the times, and what is lost.
bluesky-blocker rebuild --created-at 2026-01-02T03:04:05.000Z   # Get the blocks of one time back.
```

The blocks go back to their job, or to a new job if the ledger does not know it. A new job has no
posts or reasons, but it can be reverted like any other. Before you revert it, check its accounts
with `items`, because another program can also give several blocks one time.

### Commands

| Command | Effect |
| --- | --- |
| `sign-in [HANDLE]` | Give the program the right to change the blocks of your account |
| `sign-out` | End the sign-in, and delete it |
| `preview FILE` | Save a candidates file as a job, and show what it would block. `-` is standard input |
| `preview --dids FILE` | The same for a plain list of DIDs or handles |
| `collect URL` | The same for the `--likers` and `--reposters` of a post and its `--author`, the `--followers` of a profile, or the `--members` of a list |
| `items JOB` | List the accounts of a job, or only those with an `--excluded` reason, a `--status`, `--followed`, or a `--tie` |
| `posts JOB` | Show what the posts say whose likers or reposters a job has |
| `select JOB ACCOUNT...`, `deselect JOB ACCOUNT...` | Put accounts into a preview, or leave them out |
| `clear-choice JOB ACCOUNT...` | Undo `select` or `deselect` |
| `start JOB --expect N` | Queue a preview of a block job or of a revert |
| `status [JOB]` | Show the progress, the estimated end, and the worker's last problem |
| `cancel JOB` | Stop a job. The blocks that it has made stay |
| `resume JOB` | Continue a cancelled or failed job |
| `revert JOB` | Save a preview that would undo a job |
| `task [TASK]` | Show the result of a command that ran with `--background`, or list the newest tasks |
| `rebuild [--created-at TIME]` | Get lost blocks back into their job, or list what is lost |
| `create-token NAME`, `tokens`, `revoke-token NAME` | Choose which programs can use the HTTP API |
| `web` | Run the website, which answers the HTTP API |
| `client-metadata [--connect]` | Print the public files that the website needs at Bluesky |
| `sign-out-browsers` | Sign out every browser from the website |
| `worker` | Carry out the started jobs |
| `healthcheck` | Exit with 0 if the worker has checked in within the last 5 minutes |

A command exits with 0 if it succeeded, 1 if it was refused or failed, and 2 if it was typed
wrong.

### Use from a program

With `--json`, every command except `worker`, `web`, and `healthcheck` prints one JSON object on standard
output. Progress goes to standard error.

```sh
bluesky-blocker preview --dids accounts.txt --json
```

```json
{"job_id": 1, "action": "block", "status": "preview", "accounts_to_block": 1234, "excluded": {"following": 2}, "followed": []}
```

(The example is shortened: `excluded` has every reason, and `followed` has every followed account.)

If the exit status is 1, the object has only an error:

```json
{"error": {"name": "unexpected_count", "message": "...", "expected_count": 1234, "actual_count": 1233}}
```

Decide by the `name`, because the wording of the message can change:

| Name | Meaning |
| --- | --- |
| `unknown_task`, `unknown_job`, `unknown_account`, `unknown_post`, `unknown_token` | The ledger or the job does not have it |
| `wrong_job_state` | The job's state does not allow the command, such as `start` for a queued job |
| `unexpected_count` | The job would now change `actual_count` accounts. Nothing was queued |
| `job_too_large` | The job is above `maximum_count`. Nothing was queued |
| `rebuild_refused`, `job_refused` | The job cannot be rebuilt or used this way |
| `invalid_input`, `file_unavailable` | The list or the URL is not valid, or the file cannot be read |
| `page_not_found` | Bluesky does not show this post, profile, or list |
| `no_accounts`, `too_many_accounts` | The page leads to nobody, or to more than `maximum_count` accounts |
| `invalid_settings`, `wrong_ledger` | A setting is wrong, or the ledger is not for this account or version |
| `unknown_handle` | A handle has no usable account |
| `not_signed_in` | The ledger has no account yet, or there is no sign-in to end |
| `sign_in_failed` | Bluesky or the user refused the sign-in, or it was for another account |
| `sign_in_unreadable` | The saved sign-in is damaged. A new `sign-in` replaces it |
| `terminal_required` | `sign-in` needs a person at a terminal |
| `unknown_connection`, `connect_unavailable` | The website has no such connection, or cannot connect the account |
| `web_not_installed` | `web` needs an installation with the `web` extra |
| `ledger_unavailable` | The ledger is locked or cannot be written |
| `rate_limited` | Bluesky refuses requests until `retry_at` |
| `bluesky_unavailable` | Bluesky did not give a usable answer |

If the exit status is 2, standard output is empty.

`items` lists every account of a job at once. To read a large job in parts, add `--limit N`, and then
pass the `next_cursor` of each part to `--after`, until it is null. `select`, `deselect`, and
`clear-choice` change all of the accounts that they name, or none if the job lacks one of them.

`preview`, `collect`, `start`, `resume`, and `revert` read from Bluesky, which takes seconds for a
small job, but minutes for a page with 10,000 people. A caller that cannot wait for that, such as a web server, adds `--background`. The command then returns at
once, and the worker does the work:

```sh
bluesky-blocker preview --dids accounts.txt --background --json   # Prints the task_id.
bluesky-blocker task 1 --json                                     # The status of the task.
```

The `status` of a task is `pending`, `done`, or `failed`. While it is `pending`, `progress` can show
the `step`, which is `collecting` or `listing`, and the `count` of accounts or records so far. When
it is `done`, `result` is the object that the command would have printed. When it is `failed`, `error` has a name from the table. `task`
exits with 0 in both cases. Tasks need a running worker, which `status --json` shows as
`worker.is_running`. The worker carries out tasks during a rate limit too, but during an outage of
Bluesky they wait.

The worker keeps its last list of your blocks for up to 6 hours, so most previews with `--background`
take seconds. They always read your follows again. `start` and `resume` always read everything, so
`start` can fail with `unexpected_count` if you blocked or unblocked accounts elsewhere since then.

### HTTP API

The service needs the `web` extra, a directory with a ledger, and a running worker:

```sh
pip install 'bluesky-blocker[web]'
bluesky-blocker create-token my-bot                  # Prints the token once.
bluesky-blocker web --host 127.0.0.1 --port 8080
```

```sh
curl -H "Authorization: Bearer $TOKEN" http://127.0.0.1:8080/api/collections \
  --json '{"url": "https://bsky.app/profile/alice.example/post/3kabc", "likers": true}'
```

Its answers and errors are the JSON objects of the commands. The addresses that answer with a task
do so at once, with the status 202. Read the task until its `status` is `done` or `failed`.

| Request | Same as the command | Members of the body |
| --- | --- | --- |
| `GET /api/status`, `GET /api/jobs/JOB` | `status`, `status JOB` | |
| `GET /api/jobs/JOB/items` | `items JOB`, at most 100 accounts at a time | In the query: `status`, `excluded`, `followed=true`, `tie`, `limit` up to 1,000, `after` |
| `GET /api/jobs/JOB/posts` | `posts JOB` | |
| `GET /api/tasks`, `GET /api/tasks/TASK` | `task`, `task TASK` | |
| `POST /api/previews` | `preview`, as a task | `text`, `is_plain_list`, `include_followed` |
| `POST /api/collections` | `collect`, as a task | `url`, `author`, `likers`, `reposters`, `followers`, `members`, `include_followed` |
| `POST /api/collections/posts` | None. Collects up to 25 posts into one preview, as a task | `urls`, `author`, `likers`, `reposters`, `include_followed` |
| `POST /api/jobs/JOB/choices` | `select`, `deselect`, `clear-choice` | `dids`, and `choice`: `selected`, `deselected`, or null |
| `POST /api/jobs/JOB/start` | `start JOB`, as a task | `expected_count`, `allow_large` |
| `POST /api/jobs/JOB/cancel` | `cancel JOB` | `only_preview`: refuse a job that has started |
| `POST /api/jobs/JOB/resume` | `resume JOB`, as a task | |
| `POST /api/jobs/JOB/revert` | `revert JOB`, as a task | `post_url`, `include_overlapping` |
| `POST /api/jobs/JOB/rerun` | None. Collects the same page as a single-page `collect` job into a new preview, as a task | |
| `POST /api/connections`, `GET /api/connections/CONNECTION` | None. The first asks the worker for a `link`, where the owner of the account gives it the right to block | |
| `GET /health` | None. It needs no token, and says only that the service answers | |

- A request fails with 400 if it is not valid, 401 without a valid token, 404 if something does not
  exist, 409 if the job's state does not allow it, and 503 while the ledger is locked. A member that
  the service does not know is an error too. HTTP adds the names `unauthorized`, `unknown_address`,
  `wrong_method`, `body_too_large`, and `internal_error`.
- A token can do everything that the API can. The ledger stores only a hash of it. A restored copy of
  the ledger accepts the tokens that it had then, so revoke the old ones again.
- The service needs neither the right to block nor the directory `oauth`, which has the tokens for
  it. It has no encryption of its own. Put a proxy with HTTPS in front of it before other computers
  use it.

### Website

Paste one or more post addresses (one per line) to combine them into one job, or the address of a
profile or a list. The website finds the accounts, shows each one with
its name and picture, and lets you leave some out. Nobody is blocked until you confirm the number. The
worker does all of the work, so you can close the page at any time and go on in another browser.

The page "Jobs" has every job, also those of commands and bots. From there, you can stop a job, let it
go on, undo it, or rerun a collected page as a new preview that keeps your manual exclusions and
leaves out accounts you already block or follow. An undo first shows how many accounts it would
unblock, and waits until you confirm.

Names, pictures, and descriptions come straight from Bluesky's public API to the browser. The website
does not store them.

A browser signs in with Bluesky, and only the account of the ledger may come in. Bluesky tells the
website who the user is, and nothing else. The website cannot read or change the account with that
sign-in, and never sees a password.

The right to block is separate. On the page "Account", you give it to the worker, on another page of
Bluesky. The website only passes the answer on: the worker alone can use it, and keeps the result in
the directory `oauth`. The command `sign-in` does the same for a computer without the website. The
first sign-in of a ledger must be that command, because it decides which account may come in.

To try it on one computer, without HTTPS, open `http://127.0.0.1:8080` after this:

```sh
BLUESKY_BLOCKER_WEB_ORIGIN=http://127.0.0.1:8080 bluesky-blocker web
```

For other devices, the website needs a name with HTTPS and a public file:

1. Set these variables for `web`:

   | Variable | Meaning |
   | --- | --- |
   | `BLUESKY_BLOCKER_WEB_ORIGIN` | The address of the website, such as `https://blocker.example.com`. Bluesky does not have to reach it, but it refuses names that end in `.local` or `.test` |
   | `BLUESKY_BLOCKER_WEB_CLIENT_ID` | The address of the first public file, which can be on any other server |
   | `BLUESKY_BLOCKER_CONNECT_CLIENT_ID` | The address of the second public file. Without it, only the command `sign-in` connects the account |

   Set them for `worker` too, because it does its part of the second sign-in.
2. Run `bluesky-blocker client-metadata` with the same variables, and publish its output at the
   first file's address. Bluesky must get it with the status 200, the type `application/json`, and no
   redirect. The files have no secret, but they show the name of the website to everybody.
   Do the same with `client-metadata --connect` for the second file. Run that where the worker runs,
   because it makes the key `oauth/client-key.pem`. The file has only the public part. If the key is
   lost, print and publish the file again, and connect the account again.
3. Let the proxy pass the `Host` header on unchanged.

A connection from the website lasts two years, and the worker renews it every week, also without a
job. If the worker is off for three months, Bluesky ends it. A connection from the command, or from a
website on `127.0.0.1`, has no key and lasts two weeks.

A browser stays signed in for 30 days. `sign-out-browsers` ends that for every browser, such as after
the loss of a phone. A request with a cookie is refused if it has another host than the website
(`wrong_host`), or if it would change something and does not come from the website itself
(`wrong_origin`). A request with a token needs neither.

A Python program can call the package instead. `operations.py` has the requests, and `tasks.py`
adds them and reads their results.

A ledger is upgraded the first time that a newer version opens it. An older version then refuses
it, so keep a copy of the ledger if you may want to go back.

## Development

Requires [uv](https://docs.astral.sh/uv/) 0.13 or newer and [just](https://just.systems/).

The `.python-version` file selects Python 3.15. uv 0.13 or newer can
download its final release. The lower uv minimum in `pyproject.toml` lets
Dependabot update the lock on Python 3.11; CI tests that minimum.

```sh
just sync           # Install the locked development environment.
just hooks-install  # Install the pre-commit hook, which runs `just lint`.
just check          # Run lint, type-check, and test.
```

Run `just` to list every recipe.

## Releasing

```sh
just release patch  # Or minor or major. Runs `just check`, then commits and tags.
git push origin HEAD vX.Y.Z
```

## License

[CC0 1.0 Universal](LICENSE.md)
