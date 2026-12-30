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
};
const ITEM = {
  did: "did:plc:alice",
  handle: null,
  status: "pending",
  exclusion: null,
  choice: null,
  is_followed: false,
};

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
  assert.equal(logic.askToBlock(PREVIEW).question, "Block 1,234 accounts? You can undo it later.");
  const { question } = logic.askToBlock({ ...PREVIEW, followed_pending_count: 1 });
  assert.match(question, /You follow 1 of them/);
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
  assert.match(logic.describeObstacle({ ...report, sign_in: null }), /sign-in/);
  assert.match(logic.describeObstacle({ ...report, sign_in: { ends_at: now } }), /sign-in/);
  const stopped = { ...report, sign_in: null, worker: { is_running: false, problem: "x" } };
  assert.match(logic.describeObstacle(stopped), /worker is not running/);
  const troubled = { ...report, worker: { is_running: true, problem: "An outage" } };
  assert.equal(logic.describeObstacle(troubled), "An outage");
});

test("a job has a title, and a link only to bsky.app", () => {
  assert.deepEqual(logic.describeJob(PREVIEW), { title: "Likers and reposters of a post", url: POST });
  for (const description of ["see https://evil.example/", "javascript:alert(1)", null]) {
    assert.equal(logic.describeJob({ ...PREVIEW, description }).url, null);
  }
  assert.equal(logic.describeJob({ ...PREVIEW, description: null }).title, "A list of accounts");
});

test("a task says what it was asked, also after an upgrade", () => {
  const request = { url: POST, likers: true, reposters: false, members: false };
  const collect = { operation: "collect", status: "done", request, result: { accounts_to_block: 1 } };
  assert.equal(logic.describeTask(collect), `likers of ${POST}`);
  assert.equal(logic.describeTaskState(collect), "Found 1 account to block");
  assert.equal(logic.describeTask({ operation: "start", request: null }), "start job");
  const failed = { status: "failed", error: { message: "there are no likers" } };
  assert.equal(logic.describeTaskState(failed), "Failed: there are no likers");
});

test("the progress counts what is settled", () => {
  const counts = { pending: 5, in_flight: 1, applied: 2, skipped: 9, failed: 1, reverted: 1 };
  assert.deepEqual(logic.countProgress({ counts }), { done: 4, total: 10 });
});
