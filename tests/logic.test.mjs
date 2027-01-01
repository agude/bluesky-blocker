// Tests for logic.js, which decides what the pages show and send. test_pages.py runs them.

import assert from "node:assert/strict";
import test from "node:test";

import * as logic from "./logic.js";

const COUNTS = { pending: 0, in_flight: 0, applied: 0, skipped: 0, failed: 0, reverted: 0 };
const POST = "https://bsky.app/profile/did:plc:author/post/3kabc";
const PREVIEW = {
  job_id: 1,
  action: "block",
  status: "preview",
  description: `likers and reposters of ${POST}`,
  counts: { ...COUNTS, pending: 1234 },
  excluded: {},
  followed_count: 0,
  followed_pending_count: 0,
  tie_counts: COUNTS,
  target_job_id: null,
  blocks_to_delete: null,
  started_at: null,
};
const DONE = {
  ...PREVIEW,
  status: "completed",
  counts: { ...COUNTS, applied: 3 },
  started_at: "2026-01-02T00:00:00+00:00",
};
const UNDO = {
  ...PREVIEW,
  job_id: 2,
  action: "revert",
  description: null,
  counts: COUNTS,
  target_job_id: 1,
  blocks_to_delete: 3,
};
const ITEM = {
  did: "did:plc:alice",
  handle: null,
  status: "pending",
  exclusion: null,
  choice: null,
  is_followed: false,
  tie: null,
};
const TIE = { follows_user: false, likes: 0, reposts: 0, replies: 0, quotes: 0, shared_follows: 0 };

test("every address has the same type as on the server", () => {
  const examples = JSON.parse(process.env.PAGE_EXAMPLES);
  assert.ok(examples.length > 5);
  for (const [address, type] of examples) assert.equal(logic.findPageType(address), type, address);
});

test("an account that is put back gets no choice", () => {
  // "selected" would block the account even if the user follows it.
  const leaveOut = logic.findChange(ITEM);
  assert.deepEqual(leaveOut, { label: "Leave out", choice: "deselected" });
  const leftOut = { ...ITEM, status: "skipped", exclusion: "deselected", choice: "deselected" };
  assert.equal(logic.findChange(leftOut).choice, null);
  assert.equal(logic.findChange({ ...leftOut, is_followed: true }).choice, null);
});

test("only a button that says so blocks a followed account", () => {
  for (const exclusion of ["following", "target_author"]) {
    const change = logic.findChange({ ...ITEM, status: "skipped", exclusion });
    assert.deepEqual(change, { label: "Block anyway", choice: "selected" });
  }
  assert.equal(logic.findChange({ ...ITEM, choice: "selected", is_followed: true }).choice, null);
});

test("an account that cannot be blocked has no button", () => {
  for (const exclusion of ["already_blocked", "self", "not_found"]) {
    assert.equal(logic.findChange({ ...ITEM, status: "skipped", exclusion }), null);
  }
});

test("the filters name every followed account, also one that is blocked anyway", () => {
  const job = { ...PREVIEW, followed_count: 2, excluded: { following: 1, already_blocked: 3 } };
  assert.deepEqual(
    logic.listFilters(job).map(({ label, query, count }) => [label, query, count]),
    [
      ["To block", "status=pending", 1234],
      ["You follow", "followed=true", 2],
      ["Already blocked", "excluded=already_blocked", 3],
    ],
  );
});

test("a preview without accounts to block still says so", () => {
  const filters = logic.listFilters({ ...PREVIEW, counts: COUNTS });
  assert.deepEqual(filters.map(({ label, count }) => [label, count]), [["To block", 0]]);
});

test("the question before a block names the number and the followed accounts", () => {
  const question = "Block 1,234 accounts? You can undo it later.";
  assert.equal(logic.askToStart(PREVIEW, 10_000).question, question);
  const withFollowed = logic.askToStart({ ...PREVIEW, followed_pending_count: 1 }, 10_000);
  assert.match(withFollowed.question, /You follow 1 of them/);
});

test("an account that the user may know comes with the reasons", () => {
  const { describeTie } = logic;
  assert.equal(describeTie(null), "");
  assert.equal(describeTie({ ...TIE, likes: 1 }), "You liked one of their posts");
  const tie = { ...TIE, follows_user: true, likes: 1234, replies: 2, shared_follows: 5 };
  const words = "They follow you, you answered 2 of their posts, you liked 1,234 of their posts";
  assert.equal(describeTie(tie), `${words}, 5 people you follow follow them`);
  const other = "You quoted one of their posts, you reposted 3 of their posts";
  assert.equal(describeTie({ ...TIE, quotes: 1, reposts: 3 }), other);
});

test("the accounts that the user may know have a filter and are in the question", () => {
  const job = { ...PREVIEW, tie_counts: { ...COUNTS, pending: 7 } };
  const findFilter = (it) => logic.listFilters(it).find(({ label }) => label === "You may know");
  assert.deepEqual(findFilter(job).query, "status=pending&tie=any");
  assert.equal(findFilter(PREVIEW), undefined);
  const done = { ...DONE, tie_counts: { ...COUNTS, applied: 2 } };
  assert.equal(findFilter(done).query, "status=applied&tie=any");
  assert.equal(logic.countTies(done), 2);
  assert.match(logic.askToStart(job, 9999).question, /You may know 7 of them\./);
  assert.doesNotMatch(logic.askToStart(PREVIEW, 9999).question, /may know/);
});

test("only a job above the usual size asks for a second yes", () => {
  assert.equal(logic.askToStart(PREVIEW, 1234).extra, null);
  assert.match(logic.askToStart(PREVIEW, 1233).extra, /usual limit of 1,233 accounts/);
  assert.equal(logic.askToStart(UNDO, 1).extra, null);
});

test("a task that waits says how far the worker is", () => {
  const describe = (progress) => logic.describeTaskState({ status: "pending", progress });
  assert.equal(describe(null), "Waiting for the worker");
  assert.equal(describe({ step: "collecting", count: 6200 }), "Found 6,200 accounts so far");
  assert.match(describe({ step: "listing", count: 34000 }), /follow or block, 34,000 so far/);
});

test("a job shows the start that waits, or why the last one failed", () => {
  const start = { task_id: 9, operation: "start", status: "pending", request: { job_id: 1 } };
  const other = { ...start, task_id: 10, request: { job_id: 2 } };
  const old = { ...start, task_id: 11, request: null };
  assert.equal(logic.findJobTask([old, other, start], PREVIEW), start);
  assert.equal(logic.findJobTask([other], PREVIEW), null);

  const error = { name: "unexpected_count", message: "m", expected_count: 5, actual_count: 1200 };
  const failed = { ...start, status: "failed", error };
  assert.equal(logic.findJobTask([failed], PREVIEW), failed);
  assert.match(logic.describeJobTask(failed), /from 5 to 1,200/);
  // Another start has succeeded since, for example from the command line.
  assert.equal(logic.findJobTask([failed], { ...PREVIEW, status: "running" }), null);
  assert.equal(logic.findJobTask([{ ...start, status: "done" }, failed], PREVIEW), null);
});

test("the obstacle is the worker first, and then the sign-in", () => {
  const now = "2026-01-02T00:00:00+00:00";
  const signIn = { ends_at: "2026-01-03T00:00:00+00:00" };
  const report = { now, sign_in: signIn, worker: { is_running: true, problem: null } };
  assert.equal(logic.describeObstacle(report), null);
  assert.ok(logic.describeObstacle({ ...report, sign_in: null }).needsAccount);
  assert.ok(logic.describeObstacle({ ...report, sign_in: { ends_at: now } }).needsAccount);
  const stopped = { ...report, sign_in: null, worker: { is_running: false, problem: "x" } };
  assert.match(logic.describeObstacle(stopped).text, /worker is not running/);
  const troubled = { ...report, worker: { is_running: true, problem: "An outage" } };
  assert.deepEqual(logic.describeObstacle(troubled), { text: "An outage", needsAccount: false });
});

test("the account page says who is connected and until when", () => {
  const now = "2026-01-02T00:00:00+00:00";
  const report = (sign_in) => logic.describeAccount({ now, sign_in }, (time) => time.slice(0, 10));
  assert.equal(report(null).action, "Connect with Bluesky");
  const signIn = { handle: "alice.example", ends_at: "2027-12-31T00:00:00+00:00" };
  assert.equal(report(signIn).state, "Connected to @alice.example until 2027-12-31.");
  const ended = report({ ...signIn, ends_at: now });
  assert.deepEqual(ended, {
    state: "The connection to @alice.example ended on 2026-01-02.",
    action: "Connect again",
  });
  for (const status of ["requested", "ready", "answered", "done"]) {
    assert.ok(logic.describeConnection({ status }));
  }
});

test("a job has a title, and a link only to bsky.app", () => {
  const title = "Likers and reposters of a post";
  assert.deepEqual(logic.describeJob(PREVIEW, []), { title, url: POST });
  assert.deepEqual(logic.describeJob(UNDO, [DONE, UNDO]), { title: `Undo: ${title}`, url: POST });
  assert.equal(logic.describeJob(UNDO, []).title, "Undo job 1");
  for (const description of ["https://evil.example/", "all of https://bsky.app/search", "javascript:x", null]) {
    assert.equal(logic.describeJob({ ...PREVIEW, description }, []).url, null);
  }
  assert.equal(logic.describeJob({ ...PREVIEW, description: null }, []).title, "A list of accounts");
});

test("a job shows the words of its post", () => {
  const post = { author_did: "did:plc:author", author_handle: "author.example", text: " Hello\n you " };
  const job = { ...DONE, first_post: post, post_count: 1 };
  const summary = "@author.example: Hello you";
  assert.equal(logic.summarizePosts(job), summary);
  assert.equal(logic.summarizePosts({ ...job, post_count: 3 }), `${summary} (and 2 more posts)`);
  const picture = { ...post, author_handle: "", text: "" };
  const silent = logic.summarizePosts({ ...job, first_post: picture });
  assert.equal(silent, "did:plc:author: a post without words");
  assert.equal(logic.summarizePosts({ ...job, first_post: null, post_count: 0 }), null);
});

test("a task says what it was asked, also after an upgrade", () => {
  const request = { url: POST, likers: true, reposters: false, members: false };
  const collect = { operation: "collect", status: "done", request, result: { accounts_to_block: 1 } };
  assert.equal(logic.describeTask(collect), `likers of ${POST}`);
  const all = { ...collect, request: { ...collect.request, author: true, reposters: true } };
  assert.equal(logic.describeTask(all), `author, likers, and reposters of ${POST}`);
  assert.equal(logic.describeTaskState(collect), "Found 1 account to block");
  assert.equal(logic.describeTask({ operation: "start", request: null }), "start job");
  assert.equal(logic.describeTask({ operation: "collect", request: null }), "a page on bsky.app");
  const failed = { status: "failed", error: { message: "there are no likers" } };
  assert.equal(logic.describeTaskState(failed), "Failed: there are no likers");
});

test("the progress counts what is settled", () => {
  const counts = { pending: 5, in_flight: 1, applied: 2, skipped: 9, failed: 1, reverted: 1 };
  assert.deepEqual(logic.countProgress({ counts }), { done: 4, total: 10 });
});

test("a preview is started with the number that the person saw", () => {
  assert.equal(logic.countChanges(PREVIEW), 1234);
  assert.equal(logic.countChanges(UNDO), 3);
  assert.equal(logic.askToStart(UNDO).answer, "Unblock 3 accounts");
  assert.match(logic.describeState(UNDO), /would unblock 3 accounts/);
});

test("a job offers only what the server would accept", () => {
  const actions = (job, ...others) => logic.listActions(job, [job, ...others], null);
  const stopped = { ...DONE, status: "cancelled", counts: { ...COUNTS, applied: 1, pending: 2 } };
  assert.deepEqual(actions(PREVIEW), ["start", "discard"]);
  assert.deepEqual(actions({ ...PREVIEW, counts: COUNTS }), ["discard"]);
  assert.deepEqual(actions({ ...DONE, status: "queued" }), ["stop"]);
  assert.deepEqual(actions({ ...DONE, status: "running" }), ["stop"]);
  assert.deepEqual(actions({ ...DONE, status: "cancelling" }), []);
  assert.deepEqual(actions(stopped), ["resume", "undo"]);
  assert.deepEqual(actions(DONE), ["undo"]);
  // Nothing is left to undo, and a discarded preview never did anything.
  assert.deepEqual(actions({ ...DONE, counts: { ...COUNTS, reverted: 3 } }), []);
  assert.deepEqual(actions({ ...PREVIEW, status: "cancelled" }), []);
});

test("an undo goes on only while its job is at rest", () => {
  const actions = (undo, ...others) => logic.listActions(undo, [...others, undo], null);
  const stopped = { ...UNDO, status: "failed", started_at: "x", counts: { ...COUNTS, failed: 1 } };
  assert.deepEqual(actions(UNDO, DONE), ["start", "discard"]);
  assert.deepEqual(actions(stopped, DONE), ["resume"]);
  assert.deepEqual(actions({ ...stopped, status: "completed" }, DONE), []);
  // It has no block to delete, but the blocks then belong to the other jobs.
  assert.deepEqual(actions({ ...UNDO, blocks_to_delete: 0 }, DONE), ["start", "discard"]);
  assert.match(logic.askToStart({ ...UNDO, blocks_to_delete: 0 }).question, /unblocks nobody/);
  assert.deepEqual(actions({ ...UNDO, blocks_to_delete: null }, DONE), ["discard"]);
  for (const others of [
    [],
    [{ ...DONE, status: "running" }],
    [DONE, { ...UNDO, job_id: 3, status: "queued" }],
  ]) {
    assert.deepEqual(actions(UNDO, ...others), ["discard"]);
    assert.deepEqual(actions(stopped, ...others), []);
  }
});

test("a job with an open undo or a waiting task offers nothing else", () => {
  assert.equal(logic.findUndo(DONE, [DONE, UNDO]), UNDO);
  for (const status of ["queued", "running", "cancelling"]) {
    assert.deepEqual(logic.listActions(DONE, [DONE, { ...UNDO, status }], null), []);
  }
  assert.deepEqual(logic.listActions(DONE, [DONE, UNDO], null), []);
  const discarded = { ...UNDO, status: "cancelled" };
  assert.equal(logic.findUndo(DONE, [DONE, discarded]), null);
  assert.deepEqual(logic.listActions(DONE, [DONE, discarded], null), ["undo"]);
  assert.deepEqual(logic.listActions(PREVIEW, [PREVIEW], { status: "pending" }), []);
});

test("a failed task is shown only while it can be tried again", () => {
  const failed = (operation) => ({
    operation,
    status: "failed",
    request: { job_id: 1 },
    error: { name: "wrong_job_state", message: "m" },
  });
  const isShown = (operation, status) =>
    logic.findJobTask([failed(operation)], { ...DONE, status }) !== null;
  assert.ok(isShown("resume", "cancelled"));
  assert.ok(!isShown("resume", "running"));
  assert.ok(isShown("revert", "completed"));
  assert.ok(!isShown("revert", "preview"));
  assert.match(logic.describeJobTask(failed("resume")), /did not continue/);
});

test("the list has each job once, the newest first, without the discarded ones", () => {
  const running = { ...DONE, job_id: 3, status: "running" };
  const discarded = { ...PREVIEW, job_id: 4, status: "cancelled" };
  const stopped = { ...DONE, job_id: 5, status: "cancelled" };
  const groups = logic.groupJobs([DONE, UNDO, running, discarded, stopped]);
  assert.deepEqual(
    groups.map(({ title, jobs }) => [title, jobs.map((job) => job.job_id)]),
    [["Running", [3]], ["Not started", [2]], ["Earlier", [5, 1]]],
  );
  assert.deepEqual(logic.groupJobs([]), []);
});

test("the state of a job is in words", () => {
  assert.equal(logic.describeState(DONE), "Finished, 3 of 3 done");
  assert.match(logic.describeState({ ...DONE, counts: { ...COUNTS, reverted: 3 } }), /^Undone/);
  const partly = { ...DONE, status: "cancelled", counts: { ...COUNTS, reverted: 3, pending: 2 } };
  assert.equal(logic.describeState(partly), "Stopped, 3 of 5 done");
  assert.equal(logic.describeState({ ...PREVIEW, status: "cancelled" }), "Discarded");
  assert.match(logic.describeState({ ...UNDO, blocks_to_delete: null }), /undo the job again/);
});

test("a change on this page is told apart from one elsewhere", () => {
  const job = {
    ...PREVIEW,
    counts: { ...COUNTS, pending: 5, skipped: 2 },
    excluded: { following: 2, deselected: 0 },
  };
  const leftOut = { ...ITEM, status: "skipped", exclusion: "deselected", choice: "deselected" };
  const expected = logic.countChange(logic.countAccounts(job), ITEM, leftOut);
  const after = (pending, excluded) =>
    logic.countAccounts({ ...job, counts: { ...COUNTS, pending, skipped: 7 - pending }, excluded });
  assert.ok(logic.haveSameCounts(expected, after(4, { following: 2, deselected: 1 })));
  assert.ok(!logic.haveSameCounts(expected, after(5, { following: 2, deselected: 0 })));
  // The same number to block, but another browser swapped the reasons.
  assert.ok(!logic.haveSameCounts(expected, after(4, { following: 1, deselected: 2 })));
  const back = logic.countChange(expected, leftOut, ITEM);
  assert.ok(logic.haveSameCounts(back, logic.countAccounts(job)));
});

test("the filter in use stays when it becomes empty", () => {
  const labels = (query) => logic.listFilters(PREVIEW, query).map(({ label }) => label);
  assert.deepEqual(labels("excluded=deselected"), ["To block", "You left out"]);
  assert.deepEqual(labels(null), ["To block"]);
});

test("bulk choices appear on You may know and You left out of an editable preview", () => {
  const pendingTies = { ...PREVIEW, tie_counts: { ...COUNTS, pending: 1234 } };
  assert.deepEqual(logic.listBulkChoices(pendingTies, "status=pending&tie=any", true), [
    {
      key: "leave-all-out",
      label: "Leave out all 1,234",
      query: "status=pending&tie=any",
      choice: "deselected",
      reloadAfter: false,
    },
  ]);
  assert.deepEqual(logic.listBulkChoices(null, "status=pending&tie=any", true), []);
  assert.deepEqual(logic.listBulkChoices(pendingTies, "status=pending", true), []);
  assert.deepEqual(logic.listBulkChoices(pendingTies, "status=pending&tie=any", false), []);
  assert.deepEqual(
    logic.listBulkChoices({ ...DONE, tie_counts: { ...COUNTS, pending: 4 } }, "status=pending&tie=any", true),
    [],
  );
  // A discarded preview has started_at === null, but status === "cancelled".
  assert.deepEqual(
    logic.listBulkChoices(
      { ...PREVIEW, status: "cancelled", tie_counts: { ...COUNTS, pending: 4 } },
      "status=pending&tie=any",
      true,
    ),
    [],
  );

  // "Put all back" clears deselections with null (not "selected") once ties have been left out.
  const someLeftOut = {
    ...PREVIEW,
    tie_counts: { ...COUNTS, pending: 2, skipped: 2 },
    excluded: { deselected: 2 },
  };
  assert.deepEqual(logic.listBulkChoices(someLeftOut, "status=pending&tie=any", true), [
    {
      key: "leave-all-out",
      label: "Leave out all 2",
      query: "status=pending&tie=any",
      choice: "deselected",
      reloadAfter: false,
    },
    {
      key: "put-all-back",
      label: "Put all back",
      query: "excluded=deselected&tie=any",
      choice: null,
      reloadAfter: true,
    },
  ]);

  // When all ties are left out, only "Put all back" remains on You may know.
  const allLeftOut = {
    ...PREVIEW,
    tie_counts: { ...COUNTS, pending: 0, skipped: 4 },
    excluded: { deselected: 4 },
  };
  assert.deepEqual(logic.listBulkChoices(allLeftOut, "status=pending&tie=any", true), [
    {
      key: "put-all-back",
      label: "Put all back",
      query: "excluded=deselected&tie=any",
      choice: null,
      reloadAfter: true,
    },
  ]);

  // "You left out" also offers "Put all back" so accounts remain recoverable after switching tabs.
  assert.deepEqual(logic.listBulkChoices(allLeftOut, "excluded=deselected", true), [
    {
      key: "put-all-back",
      label: "Put all 4 back",
      query: "excluded=deselected",
      choice: null,
      reloadAfter: true,
    },
  ]);
  assert.deepEqual(logic.listBulkChoices(PREVIEW, "excluded=deselected", true), []);

  // Skipped ties that were not deselected (e.g. already blocked) do not enable "Put all back".
  const onlyAlreadyBlocked = {
    ...PREVIEW,
    tie_counts: { ...COUNTS, pending: 0, skipped: 3 },
    excluded: { already_blocked: 3 },
  };
  assert.deepEqual(logic.listBulkChoices(onlyAlreadyBlocked, "status=pending&tie=any", true), []);
});

test("bulk count updates and status text handle multiple accounts and empty results", () => {
  const job = {
    ...PREVIEW,
    counts: { ...COUNTS, pending: 5, skipped: 1 },
    excluded: { deselected: 1 },
  };
  const alice = { ...ITEM, did: "did:plc:alice" };
  const bob = { ...ITEM, did: "did:plc:bob" };
  const leftOut = (it) => ({ ...it, status: "skipped", exclusion: "deselected", choice: "deselected" });
  const before = new Map([
    [alice.did, alice],
    [bob.did, bob],
  ]);
  const updated = logic.countBulkChanges(logic.countAccounts(job), before, [
    leftOut(alice),
    leftOut(bob),
  ]);
  const expected = logic.countAccounts({
    ...job,
    counts: { ...COUNTS, pending: 3, skipped: 3 },
    excluded: { deselected: 3 },
  });
  assert.ok(logic.haveSameCounts(updated, expected));
  assert.equal(logic.describeBulkResult("deselected", 0), "No accounts changed.");
  assert.equal(logic.describeBulkResult("deselected", 1), "Left out 1 account.");
  assert.equal(logic.describeBulkResult("deselected", 67), "Left out 67 accounts.");
  assert.equal(logic.describeBulkResult(null, 1234), "Put back 1,234 accounts.");
});

test("rerun is offered only for rerunnable jobs and stays separate from job actions", () => {
  const actions = (job, task = null, rerunTask = null) =>
    logic.listActions(job, [job], task, rerunTask);
  const rerunnable = { ...DONE, can_rerun: true };
  const running = { ...rerunnable, status: "running" };
  const preview = { ...PREVIEW, can_rerun: true };
  const pendingRerun = { operation: "rerun", status: "pending", request: { job_id: 1 } };
  const newerStart = { operation: "start", status: "done", request: { job_id: 1 } };

  assert.deepEqual(actions(rerunnable), ["undo", "rerun"]);
  assert.deepEqual(actions(running), ["stop", "rerun"]);
  assert.deepEqual(actions({ ...rerunnable, status: "cancelling" }), ["rerun"]);
  assert.deepEqual(actions(preview), ["start", "rerun", "discard"]);
  assert.deepEqual(actions({ ...PREVIEW, status: "cancelled", can_rerun: true }), ["rerun"]);
  assert.deepEqual(actions({ ...DONE, counts: { ...COUNTS, reverted: 3 }, can_rerun: true }), [
    "rerun",
  ]);
  assert.deepEqual(actions({ ...UNDO, can_rerun: false }), ["discard"]);

  // A pending rerun hides only "rerun", so Stop/Start/Discard/Undo stay reachable.
  assert.deepEqual(actions(running, null, pendingRerun), ["stop"]);
  assert.deepEqual(actions(preview, null, pendingRerun), ["start", "discard"]);
  assert.deepEqual(actions(rerunnable, null, pendingRerun), ["undo"]);
  assert.deepEqual(actions(rerunnable, { status: "pending" }, null), []);

  // A newer non-rerun task must not hide a pending rerun or pollute findJobTask.
  assert.equal(logic.findJobTask([newerStart, pendingRerun], preview), null);
  assert.equal(logic.findRerunTask([newerStart, pendingRerun], preview), pendingRerun);

  const failed = {
    operation: "rerun",
    status: "failed",
    request: { job_id: 1 },
    error: { name: "page_not_found", message: "Bluesky does not show the post" },
  };
  assert.equal(logic.findJobTask([failed], rerunnable), null);
  assert.equal(logic.findRerunTask([failed], rerunnable), failed);
  assert.equal(logic.findRerunTask([failed], { ...rerunnable, can_rerun: false }), null);
  assert.match(logic.describeJobTask(failed), /did not run again: Bluesky does not show/);
});

test("multi-post input parsing, classification, and request building", () => {
  const secondPost = "https://bsky.app/profile/did:plc:other/post/3kdef";
  const profile = "https://bsky.app/profile/alice.example";
  const list = "https://bsky.app/profile/alice.example/lists/3kghi";

  assert.deepEqual(
    logic.parseCollectionUrls(`\n  ${POST}/?ref_src=embed \r\n\n${POST}#top\n${secondPost}  \n`),
    [POST, secondPost],
  );
  assert.equal(
    logic.canonicalizePageUrl("https://bsky.app/profile/Alice.Example/post/3kabc/?a=1#b"),
    "https://bsky.app/profile/alice.example/post/3kabc",
  );
  assert.deepEqual(logic.classifyCollectionInput("  \n "), {
    urls: [],
    pageType: null,
    hasPost: false,
    problem: null,
  });
  assert.deepEqual(logic.classifyCollectionInput(`${POST}\n${secondPost}`), {
    urls: [POST, secondPost],
    pageType: "post",
    hasPost: true,
    problem: null,
  });
  assert.equal(logic.classifyCollectionInput(`${POST}\n${profile}`).hasPost, true);
  assert.match(logic.classifyCollectionInput(`${POST}\n${profile}`).problem, /use only posts/);
  assert.match(logic.classifyCollectionInput(`${POST}\n${list}`).problem, /use only posts/);
  assert.match(
    logic.classifyCollectionInput(`${POST}\nhttps://example.com`).problem,
    /not the address of a post/,
  );

  const tooMany = Array.from(
    { length: logic.MAXIMUM_COLLECTION_POSTS + 1 },
    (_, i) => `https://bsky.app/profile/did:plc:author/post/3p${i}`,
  ).join("\n");
  assert.match(
    logic.classifyCollectionInput(tooMany).problem,
    new RegExp(`at most ${logic.MAXIMUM_COLLECTION_POSTS} posts`),
  );
  const atLimit = Array.from(
    { length: logic.MAXIMUM_COLLECTION_POSTS },
    (_, i) => `https://bsky.app/profile/did:plc:author/post/3p${i}`,
  ).join("\n");
  assert.equal(logic.classifyCollectionInput(atLimit).problem, null);

  const choices = { author: false, likers: true, reposters: true, includeFollowed: false };
  assert.deepEqual(logic.buildCollectionRequest(POST, choices), {
    path: "collections",
    body: { url: POST, include_followed: false, author: false, likers: true, reposters: true },
  });
  assert.deepEqual(logic.buildCollectionRequest(`${POST}\n${POST}?ref=1`, choices), {
    path: "collections",
    body: { url: POST, include_followed: false, author: false, likers: true, reposters: true },
  });
  assert.deepEqual(logic.buildCollectionRequest(profile, choices), {
    path: "collections",
    body: { url: profile, include_followed: false, followers: true },
  });
  assert.deepEqual(logic.buildCollectionRequest(list, choices), {
    path: "collections",
    body: { url: list, include_followed: false, members: true },
  });
  assert.deepEqual(
    logic.buildCollectionRequest(`${POST}\n${secondPost}`, { ...choices, includeFollowed: true }),
    {
      path: "collections/posts",
      body: {
        urls: [POST, secondPost],
        include_followed: true,
        author: false,
        likers: true,
        reposters: true,
      },
    },
  );
  assert.throws(
    () =>
      logic.buildCollectionRequest(`${POST}\n${secondPost}`, {
        ...choices,
        likers: false,
        reposters: false,
      }),
    /authors, the people who liked them/,
  );
  assert.throws(() => logic.buildCollectionRequest("", choices), /Enter the address/);
  assert.throws(() => logic.buildCollectionRequest(`${POST}\n${profile}`, choices), /only posts/);
});

test("describeTask and describeJob format multi-post collections", () => {
  const task = {
    operation: "collect_posts",
    request: { urls: [POST, "https://bsky.app/profile/did:plc:other/post/3kdef"], likers: true, reposters: true },
  };
  assert.equal(logic.describeTask(task), "likers and reposters of 2 posts");
  assert.deepEqual(logic.describeJob({ action: "block", description: logic.describeTask(task) }, []), {
    title: "Likers and reposters of 2 posts",
    url: null,
  });
  assert.equal(
    logic.describeTask({ operation: "collect_posts", request: { urls: [POST], likers: true } }),
    `likers of ${POST}`,
  );
  assert.equal(logic.describeTask({ operation: "collect_posts", request: {} }), "posts on bsky.app");
});
