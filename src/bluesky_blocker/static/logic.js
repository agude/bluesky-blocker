// What the pages decide from the documents of the API. Nothing here touches the page or the
// network, so that the tests can run it without a browser.

// The same pages as `parse_page_url` in collection.py, which has the last word.
const PAGE_PATTERN =
  /^https:\/\/bsky\.app\/profile\/[^/?#\s]+(?:\/(post|lists)\/[A-Za-z0-9._:~-]{1,512})?\/?(?:[?#]\S*)?$/;

/** Return "post", "list", or "profile" for the address of a page on bsky.app, or null. */
export function findPageType(text) {
  const match = PAGE_PATTERN.exec(text.trim());
  if (match === null) return null;
  return { post: "post", lists: "list" }[match[1]] ?? "profile";
}

export function formatCount(count) {
  return new Intl.NumberFormat("en-US").format(count);
}

export function countWords(count, singular, plural = `${singular}s`) {
  return `${formatCount(count)} ${count === 1 ? singular : plural}`;
}

/** Split a description such as "likers of https://bsky.app/..." into its text and its address. */
export function splitDescription(description) {
  const match = /^(.*?)\s*(https:\/\/bsky\.app\/\S+)$/s.exec(description ?? "");
  if (match === null || findPageType(match[2]) === null) {
    return { text: description ?? "", url: null };
  }
  return { text: match[1], url: match[2] };
}

/** Return the name of a job for people, and the page that its accounts came from, or null. */
export function describeJob(job) {
  const { text, url } = splitDescription(job.description);
  if (url !== null) return { title: capitalize(`${text} a ${findPageType(url)}`), url };
  const fallback = job.action === "revert" ? `Undo job ${job.target_job_id}` : "A list of accounts";
  return { title: capitalize(text) || fallback, url: null };
}

function capitalize(text) {
  return text.charAt(0).toUpperCase() + text.slice(1);
}

const KINDS = ["likers", "reposters", "followers", "members"];

/** Say what a task was asked to do. `request` is null for a task of an older version. */
export function describeTask(task) {
  const request = task.request ?? {};
  switch (task.operation) {
    case "collect":
      return `${KINDS.filter((kind) => request[kind]).join(" and ")} of ${request.url}`;
    case "preview":
      return "a list of accounts";
    default:
      return `${task.operation} job ${request.job_id ?? ""}`.trim();
  }
}

/** Say how a task ended, or that it waits. */
export function describeTaskState(task) {
  if (task.status === "pending") return "Working on it";
  if (task.status === "failed") return `Failed: ${task.error.message}`;
  const count = task.result.accounts_to_block;
  return count === undefined ? "Done" : `Found ${countWords(count, "account")} to block`;
}

// Why an account is left out, in the order of the filters.
export const REASONS = {
  following: "You follow",
  deselected: "You left out",
  already_blocked: "Already blocked",
  target_author: "Author of the post",
  self: "You",
  not_found: "Not found",
};

/** Return the filters for the accounts of a job, with their counts, without the empty ones. */
export function listFilters(job) {
  const { pending, in_flight: inFlight, applied, failed, reverted } = job.counts;
  const isPreview = job.status === "preview";
  // All that the user follows, with those that are blocked anyway, because nobody may miss them.
  const followed = { label: "You follow", query: "followed=true", count: job.followed_count };
  const reasons = Object.entries(REASONS).filter(([reason]) => reason !== "following");
  const filters = [
    { label: isPreview ? "To block" : "Waiting", query: "status=pending", count: pending },
    followed,
    { label: "Being blocked", query: "status=in_flight", count: inFlight },
    { label: "Blocked", query: "status=applied", count: applied },
    { label: "Failed", query: "status=failed", count: failed },
    { label: "Unblocked", query: "status=reverted", count: reverted },
    ...reasons.map(([reason, label]) => ({
      label,
      query: `excluded=${reason}`,
      count: job.excluded[reason] ?? 0,
    })),
  ];
  return filters.filter((filter, index) => filter.count > 0 || (isPreview && index === 0));
}

/**
 * Return the change that a person can make to an account of a preview, or null.
 *
 * To take an account back in, the choice must become null. The choice "selected" would block the
 * account even if the user follows it, so only the button that says so may set it.
 */
export function findChange(item) {
  if (item.choice === "deselected") return { label: "Put back", choice: null };
  if (item.choice === "selected") return { label: "Undo", choice: null };
  if (item.status === "pending") return { label: "Leave out", choice: "deselected" };
  if (item.exclusion === "following" || item.exclusion === "target_author") {
    return { label: "Block anyway", choice: "selected" };
  }
  return null;
}

/** Say what is special about an account in a job, or return an empty text. */
export function describeItem(item) {
  if (item.status === "pending" && item.is_followed) return "You follow this account";
  if (item.exclusion !== null) return REASONS[item.exclusion];
  return { failed: "Could not be blocked", reverted: "Not blocked any more" }[item.status] ?? "";
}

/**
 * Find the newest task that is about a job. `tasks` has the newest first.
 *
 * It shows after a reload, or in another browser, that the job is about to start, or why it did
 * not. A failure is old news once the job has another state.
 */
export function findJobTask(tasks, job) {
  const task = tasks.find((candidate) => candidate.request?.job_id === job.job_id);
  if (task === undefined || task.status === "done") return null;
  if (task.status === "failed" && task.operation === "start" && job.status !== "preview") return null;
  return task;
}

/** Say what a task does to its job now, or why it failed. */
export function describeJobTask(task) {
  if (task.status === "pending") {
    return "Reading your follows and blocks first, which can take a few minutes. You can close this page.";
  }
  const { name, message, expected_count: expected, actual_count: actual } = task.error;
  if (name === "unexpected_count") {
    const numbers = `from ${formatCount(expected)} to ${formatCount(actual)}`;
    return `It did not start, because the number changed ${numbers}. Check it, and start again.`;
  }
  return `It did not ${task.operation}: ${message}.`;
}

/** Say what keeps every job from going on, or return null. */
export function describeObstacle(report) {
  if (!report.worker.is_running) return "The worker is not running, so nothing happens now.";
  const { sign_in: signIn } = report;
  if (signIn === null || Date.parse(signIn.ends_at) <= Date.parse(report.now)) {
    return "Nobody can block now. Run `bluesky-blocker sign-in` on the computer with the worker.";
  }
  return report.worker.problem;
}

/** Ask whether to block the accounts of a preview, and name the ones that are easy to miss. */
export function askToBlock(job) {
  const accounts = countWords(job.counts.pending, "account");
  const followedCount = job.followed_pending_count;
  const warning =
    followedCount === 0 ? "" : ` You follow ${formatCount(followedCount)} of them.`;
  return { question: `Block ${accounts}?${warning} You can undo it later.`, answer: `Block ${accounts}` };
}

/** Return how much of a started job is done, as two counts. */
export function countProgress(job) {
  const { pending, in_flight: inFlight, applied, failed, reverted } = job.counts;
  const done = applied + failed + reverted;
  return { done, total: done + pending + inFlight };
}

export const STATUS_WORDS = {
  preview: "Not started",
  queued: "Waiting for its turn",
  running: "Running",
  cancelling: "Stopping",
  cancelled: "Stopped",
  completed: "Finished",
  failed: "Failed",
};

/** Say whether a job can still change by itself. */
export function isActive(job) {
  return ["queued", "running", "cancelling"].includes(job.status);
}
