// What the pages decide from the documents of the API. Nothing here touches the page or the
// network, so that the tests can run it without a browser.

// Matches MAXIMUM_COLLECTION_POSTS in operations.py.
export const MAXIMUM_COLLECTION_POSTS = 25;

// The same pages as `parse_page_url` in collection.py, which has the last word.
const PAGE_PATTERN =
  /^https:\/\/bsky\.app\/profile\/([^/?#\s]+)(?:\/(post|lists)\/([A-Za-z0-9._:~-]{1,512}))?\/?(?:[?#]\S*)?$/;

/** Return "post", "list", or "profile" for the address of a page on bsky.app, or null. */
export function findPageType(text) {
  const match = PAGE_PATTERN.exec(text.trim());
  if (match === null) return null;
  return { post: "post", lists: "list" }[match[2]] ?? "profile";
}

/** Strip query, fragment, and trailing slash, and lowercase a handle, matching parse_page_url. */
export function canonicalizePageUrl(text) {
  const trimmed = text.trim();
  const match = PAGE_PATTERN.exec(trimmed);
  if (match === null) return trimmed;
  const [, rawAccount, type, key] = match;
  const account = rawAccount.includes(":") ? rawAccount : rawAccount.toLowerCase();
  const profileUrl = `https://bsky.app/profile/${account}`;
  if (type === undefined) return profileUrl;
  return `${profileUrl}/${type}/${key}`;
}

/** Split pasted text into unique non-empty addresses, preserving order. */
export function parseCollectionUrls(text) {
  const seen = new Set();
  const urls = [];
  for (const line of text.split(/\r?\n/)) {
    const trimmed = line.trim();
    if (!trimmed) continue;
    const canonical = canonicalizePageUrl(trimmed);
    if (seen.has(canonical)) continue;
    seen.add(canonical);
    urls.push(canonical);
  }
  return urls;
}

/**
 * Classify the addresses entered on the block page.
 *
 * One address may be a post, a profile, or a list. Multiple addresses must all be posts.
 */
export function classifyCollectionInput(text) {
  const urls = parseCollectionUrls(text);
  const hasPost = urls.some((url) => findPageType(url) === "post");
  if (urls.length === 0) return { urls, pageType: null, hasPost, problem: null };
  if (urls.length === 1) {
    const pageType = findPageType(urls[0]);
    const problem =
      pageType === null
        ? "That is not the address of a post, a profile, or a list on bsky.app"
        : null;
    return { urls, pageType, hasPost, problem };
  }
  for (const url of urls) {
    const pageType = findPageType(url);
    if (pageType === null) {
      return {
        urls,
        pageType: null,
        hasPost,
        problem: `${url} is not the address of a post on bsky.app`,
      };
    }
    if (pageType !== "post") {
      return {
        urls,
        pageType: null,
        hasPost,
        problem: "To combine multiple addresses into one job, use only posts",
      };
    }
  }
  if (urls.length > MAXIMUM_COLLECTION_POSTS) {
    return {
      urls,
      pageType: "post",
      hasPost,
      problem: `Combine at most ${formatCount(MAXIMUM_COLLECTION_POSTS)} posts in one job`,
    };
  }
  return { urls, pageType: "post", hasPost, problem: null };
}

/** Build the API path and body for starting a single-page or multi-post collection. */
export function buildCollectionRequest(text, { author, likers, reposters, includeFollowed }) {
  const { urls, pageType, problem } = classifyCollectionInput(text);
  if (urls.length === 0) {
    throw new Error("Enter the address of a post, a profile, or a list on bsky.app");
  }
  if (problem !== null) throw new Error(problem);
  if (pageType === "post") {
    if (!author && !likers && !reposters) {
      throw new Error(
        urls.length === 1
          ? "Choose the author, the people who liked it, or the people who reposted it"
          : "Choose the authors, the people who liked them, or the people who reposted them",
      );
    }
    if (urls.length === 1) {
      return {
        path: "collections",
        body: { url: urls[0], include_followed: includeFollowed, author, likers, reposters },
      };
    }
    return {
      path: "collections/posts",
      body: { urls, include_followed: includeFollowed, author, likers, reposters },
    };
  }
  if (pageType === "profile") {
    return {
      path: "collections",
      body: { url: urls[0], include_followed: includeFollowed, followers: true },
    };
  }
  return {
    path: "collections",
    body: { url: urls[0], include_followed: includeFollowed, members: true },
  };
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

/**
 * Return the name of a job for people, and the page that its accounts came from, or null.
 *
 * `jobs` has the job that an undo is for.
 */
export function describeJob(job, jobs) {
  if (job.action === "revert") {
    const target = jobs.find((candidate) => candidate.job_id === job.target_job_id);
    if (target === undefined) return { title: `Undo job ${job.target_job_id}`, url: null };
    const { title, url } = describeJob(target, jobs);
    return { title: `Undo: ${title}`, url };
  }
  const { text, url } = splitDescription(job.description);
  if (url !== null) return { title: capitalize(`${text} a ${findPageType(url)}`), url };
  return { title: capitalize(text) || "A list of accounts", url: null };
}

function capitalize(text) {
  return text.charAt(0).toUpperCase() + text.slice(1);
}

const KINDS = ["author", "likers", "reposters", "followers", "members"];

/** Write a list as `describe_accounts` in collection.py does. */
function joinWords(words) {
  if (words.length < 3) return words.join(" and ");
  return `${words.slice(0, -1).join(", ")}, and ${words.at(-1)}`;
}

/** Say in one line which post a job is about, or return null if nobody knows its words. */
export function summarizePosts({ first_post: post, post_count: count }) {
  if (post === null) return null;
  const text = post.text.trim().replace(/\s+/g, " ") || "a post without words";
  const others = count > 1 ? ` (and ${countWords(count - 1, "more post")})` : "";
  return `${nameAuthor(post)}: ${text}${others}`;
}

/** Return what to call the author of a post. An account without a valid handle has only a DID. */
export function nameAuthor(post) {
  return post.author_handle === "" ? post.author_did : `@${post.author_handle}`;
}

/** Say what a task was asked to do. `request` is null for a task of an older version. */
export function describeTask(task) {
  const request = task.request ?? {};
  switch (task.operation) {
    case "collect":
      if (request.url === undefined) return "a page on bsky.app";
      return `${joinWords(KINDS.filter((kind) => request[kind]))} of ${request.url}`;
    case "collect_posts":
      if (!Array.isArray(request.urls) || request.urls.length === 0) return "posts on bsky.app";
      if (request.urls.length === 1) {
        return `${joinWords(KINDS.filter((kind) => request[kind]))} of ${request.urls[0]}`;
      }
      return `${joinWords(KINDS.filter((kind) => request[kind]))} of ${countWords(request.urls.length, "post")}`;
    case "preview":
      return "a list of accounts";
    default:
      return `${task.operation} job ${request.job_id ?? ""}`.trim();
  }
}

/** Say how far the worker is with a task. `progress` is null before it begins. */
export function describeProgress(progress) {
  switch (progress?.step) {
    case "collecting":
      return `Found ${countWords(progress.count, "account")} so far`;
    case "listing":
      return `Checking whom you follow or block, ${formatCount(progress.count)} so far`;
    default:
      return "Waiting for the worker";
  }
}

/** Say how a task ended, or how far it is. */
export function describeTaskState(task) {
  if (task.status === "pending") return describeProgress(task.progress);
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

/**
 * Return the filters for the accounts of a job, with their counts, without the empty ones.
 *
 * The filter that is in use stays, also when a change has just made it empty.
 */
export function listFilters(job, currentQuery = null) {
  const { pending, in_flight: inFlight, applied, failed, reverted } = job.counts;
  // The accounts of a preview that was discarded were never going to be blocked.
  const isPreview = job.started_at === null;
  // All that the user follows, with those that are blocked anyway, because nobody may miss them.
  const followed = { label: "You follow", query: "followed=true", count: job.followed_count };
  const reasons = Object.entries(REASONS).filter(([reason]) => reason !== "following");
  const filters = [
    { label: isPreview ? "To block" : "Waiting", query: "status=pending", count: pending },
    { label: "Being blocked", query: "status=in_flight", count: inFlight },
    { label: "Blocked", query: "status=applied", count: applied },
    { label: "Failed", query: "status=failed", count: failed },
    { label: "Unblocked", query: "status=reverted", count: reverted },
    // The ones that matter now: those to block, or later those that were blocked.
    {
      label: "You may know",
      query: `status=${isPreview ? "pending" : "applied"}&tie=any`,
      count: job.tie_counts[isPreview ? "pending" : "applied"],
    },
    followed,
    ...reasons.map(([reason, label]) => ({
      label,
      query: `excluded=${reason}`,
      count: job.excluded[reason] ?? 0,
    })),
  ];
  return filters.filter(
    (filter, index) =>
      filter.count > 0 || filter.query === currentQuery || (isPreview && index === 0),
  );
}

// The order of the accounts in every list: first those that the user may know.
export const TIE_KINDS = ["direct", "circle", "none"];

/** Return how many accounts of a job the user may know, whatever happened to them. */
export function countTies(job) {
  return Object.values(job.tie_counts).reduce((sum, count) => sum + count, 0);
}

/** Say why the user may know an account, or return an empty text. */
export function describeTie(tie) {
  if (tie === null) return "";
  const count = (number, verb) => {
    if (number === 0) return null;
    return `you ${verb} ${number === 1 ? "one of their posts" : `${formatCount(number)} of their posts`}`;
  };
  const reasons = [
    tie.follows_user ? "they follow you" : null,
    count(tie.replies, "answered"),
    count(tie.quotes, "quoted"),
    count(tie.reposts, "reposted"),
    count(tie.likes, "liked"),
    tie.shared_follows > 0
      ? `${formatCount(tie.shared_follows)} people you follow follow them`
      : null,
  ];
  return capitalize(reasons.filter((reason) => reason !== null).join(", "));
}

/** Return the number of accounts of a job by what happens to them. */
export function countAccounts(job) {
  const counts = {};
  for (const [status, count] of Object.entries(job.counts)) {
    if (status !== "skipped") counts[status] = count;
  }
  for (const [reason, count] of Object.entries(job.excluded)) counts[`out:${reason}`] = count;
  return counts;
}

/** Return the counts after a change of one account that this page made itself. */
export function countChange(counts, before, after) {
  const findKey = (item) => (item.exclusion === null ? item.status : `out:${item.exclusion}`);
  const changed = { ...counts };
  changed[findKey(before)] = (changed[findKey(before)] ?? 0) - 1;
  changed[findKey(after)] = (changed[findKey(after)] ?? 0) + 1;
  return changed;
}

/** Say whether two results of `countAccounts` have the same numbers. */
export function haveSameCounts(first, second) {
  const keys = new Set([...Object.keys(first), ...Object.keys(second)]);
  return [...keys].every((key) => (first[key] ?? 0) === (second[key] ?? 0));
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

/**
 * Return the bulk choices available for the current filter of a preview, or an empty list.
 *
 * "Put all back" clears deselections with null rather than "selected", so accounts are not
 * forced into the block if the user follows them before the job starts.
 */
export function listBulkChoices(job, filterQuery, canChange) {
  if (!canChange || job === null || job.status !== "preview") return [];
  if (filterQuery === "excluded=deselected") {
    const deselected = job.excluded.deselected ?? 0;
    if (deselected === 0) return [];
    return [
      {
        key: "put-all-back",
        label: `Put all ${formatCount(deselected)} back`,
        query: "excluded=deselected",
        choice: null,
        reloadAfter: true,
      },
    ];
  }
  if (filterQuery !== "status=pending&tie=any") return [];
  const actions = [];
  if (job.tie_counts.pending > 0) {
    actions.push({
      key: "leave-all-out",
      label: `Leave out all ${formatCount(job.tie_counts.pending)}`,
      query: "status=pending&tie=any",
      choice: "deselected",
      reloadAfter: false,
    });
  }
  if (job.tie_counts.skipped > 0 && (job.excluded.deselected ?? 0) > 0) {
    actions.push({
      key: "put-all-back",
      label: "Put all back",
      query: "excluded=deselected&tie=any",
      choice: null,
      reloadAfter: true,
    });
  }
  return actions;
}

/** Return the counts after a bulk change of several accounts. */
export function countBulkChanges(counts, beforeByDid, updatedItems) {
  let next = counts;
  for (const updated of updatedItems) {
    const before = beforeByDid.get(updated.did);
    if (before !== undefined) next = countChange(next, before, updated);
  }
  return next;
}

/** Describe the outcome of a bulk choice for screen readers and status text. */
export function describeBulkResult(choice, count) {
  if (count === 0) return "No accounts changed.";
  const accounts = `${formatCount(count)} ${count === 1 ? "account" : "accounts"}`;
  return choice === "deselected" ? `Left out ${accounts}.` : `Put back ${accounts}.`;
}

/** Say what is special about an account in a job, or return an empty text. */
export function describeItem(item) {
  if (item.status === "pending" && item.is_followed) return "You follow this account";
  if (item.exclusion !== null) return REASONS[item.exclusion];
  return { failed: "Could not be blocked", reverted: "Not blocked any more" }[item.status] ?? "";
}

/**
 * Find the newest non-rerun task that is about a job. `tasks` has the newest first.
 *
 * It shows after a reload, or in another browser, that the job is about to start, or why it did
 * not. A failure is old news once the job has another state.
 */
export function findJobTask(tasks, job) {
  const task = tasks.find(
    (candidate) =>
      candidate.operation !== "rerun" && candidate.request?.job_id === job.job_id,
  );
  if (task === undefined || task.status === "done") return null;
  if (task.status === "failed" && !STATES_BEFORE[task.operation]?.includes(job.status)) return null;
  return task;
}

/**
 * Find the newest rerun task for a job. Kept separate from `findJobTask` so a pending rerun
 * never hides Stop, Start, Discard, or Undo, and a later Start never hides a pending rerun.
 */
export function findRerunTask(tasks, job) {
  const task = tasks.find(
    (candidate) =>
      candidate.operation === "rerun" && candidate.request?.job_id === job.job_id,
  );
  if (task === undefined || task.status === "done") return null;
  if (task.status === "failed" && !job.can_rerun) return null;
  return task;
}

// The states in which each operation can be tried again.
const STATES_BEFORE = {
  start: ["preview"],
  resume: ["cancelled", "failed"],
  revert: ["completed", "cancelled", "failed"],
  rerun: ["preview", "queued", "running", "cancelling", "cancelled", "completed", "failed"],
};

const VERBS = {
  start: "start",
  resume: "continue",
  revert: "count what to undo",
  rerun: "run again",
};

/** Say what a task does to its job now, or why it failed. */
export function describeJobTask(task) {
  if (task.status === "pending") {
    return `${describeProgress(task.progress)}. You can close this page.`;
  }
  const { name, message, expected_count: expected, actual_count: actual } = task.error;
  if (name === "unexpected_count") {
    const numbers = `from ${formatCount(expected)} to ${formatCount(actual)}`;
    return `It did not start, because the number changed ${numbers}. Check it, and start again.`;
  }
  return `It did not ${VERBS[task.operation]}: ${message}.`;
}

/** Say whether the worker has the right to block now. */
function isConnected(report) {
  const { sign_in: signIn } = report;
  return signIn !== null && Date.parse(signIn.ends_at) > Date.parse(report.now);
}

/**
 * Say what keeps every job from going on, or return null. `needsAccount` is true if the account
 * page has the remedy.
 */
export function describeObstacle(report) {
  if (!report.worker.is_running) {
    return { text: "The worker is not running, so nothing happens now.", needsAccount: false };
  }
  if (!isConnected(report)) {
    return { text: "Nobody can block now, because no account is connected.", needsAccount: true };
  }
  const { problem } = report.worker;
  return problem === null ? null : { text: problem, needsAccount: false };
}

/** Return the state of the account, and what its button does. */
export function describeAccount(report, formatTime) {
  const { sign_in: signIn } = report;
  if (signIn === null) return { state: "No account is connected.", action: "Connect with Bluesky" };
  const time = formatTime(signIn.ends_at);
  if (!isConnected(report)) {
    return {
      state: `The connection to @${signIn.handle} ended on ${time}.`,
      action: "Connect again",
    };
  }
  return { state: `Connected to @${signIn.handle} until ${time}.`, action: "Renew the connection" };
}

/** Say how far a connection is. */
export function describeConnection({ status }) {
  return {
    requested: "Asking Bluesky for a sign-in",
    ready: "Going to Bluesky",
    answered: "Finishing the connection",
    done: "The account is connected.",
  }[status];
}

/**
 * Return the number that a preview must be started with. It is null for an undo of an older
 * version, which has to be made again.
 */
export function countChanges(job) {
  return job.action === "block" ? job.counts.pending : job.blocks_to_delete;
}

/**
 * Ask whether to start a preview, and name what is easy to miss.
 *
 * `extra` is a second thing to agree to, for a job above the usual size, or null.
 */
export function askToStart(job, maximumSize) {
  const accounts = countWords(countChanges(job), "account");
  if (job.action === "revert") {
    if (countChanges(job) === 0) {
      const question = "Undo the job? This unblocks nobody, because no block belongs to it alone.";
      return { question, answer: "Undo the job", extra: null };
    }
    const question = `Unblock ${accounts}? An account that another job blocks too stays blocked.`;
    return { question, answer: `Unblock ${accounts}`, extra: null };
  }
  const followedCount = job.followed_pending_count;
  const tieCount = job.tie_counts.pending;
  const warning = [
    followedCount === 0 ? "" : ` You follow ${formatCount(followedCount)} of them.`,
    tieCount === 0 ? "" : ` You may know ${formatCount(tieCount)} of them.`,
  ].join("");
  return {
    question: `Block ${accounts}?${warning} You can undo it later.`,
    answer: `Block ${accounts}`,
    extra:
      job.counts.pending > maximumSize
        ? `Yes, this is more than the usual limit of ${countWords(maximumSize, "account")}`
        : null,
  };
}

/** Return how much of a started job is done, as two counts. */
export function countProgress(job) {
  const { pending, in_flight: inFlight, applied, failed, reverted } = job.counts;
  const done = applied + failed + reverted;
  return { done, total: done + pending + inFlight };
}

const STATUS_WORDS = {
  preview: "Not started",
  queued: "Waiting for its turn",
  running: "Running",
  cancelling: "Stopping",
  cancelled: "Stopped",
  completed: "Finished",
  failed: "Failed",
};

/** Say how far a job is, without the time at which it may end. */
export function describeState(job) {
  const { pending, applied, failed, reverted } = job.counts;
  if (job.status === "preview") {
    const count = countChanges(job);
    if (count === null) return "Not started. Discard it, and undo the job again";
    if (job.action === "revert" && count === 0) {
      return "Not started. It would unblock nobody, because no block belongs to the job alone";
    }
    const verb = job.action === "block" ? "block" : "unblock";
    return `Not started. It would ${verb} ${countWords(count, "account")}`;
  }
  if (job.started_at === null) return "Discarded";
  const isSettled = !isActive(job) && pending === 0 && failed === 0;
  if (job.action === "block" && isSettled && applied === 0 && reverted > 0) {
    return "Undone. None of its blocks is left";
  }
  const { done, total } = countProgress(job);
  return `${STATUS_WORDS[job.status]}, ${formatCount(done)} of ${formatCount(total)} done`;
}

/** Say whether a job can still change by itself. */
export function isActive(job) {
  return ["queued", "running", "cancelling"].includes(job.status);
}

/** Return the undo of a job that has not ended yet, or null. */
export function findUndo(job, jobs) {
  const isOpen = (other) => other.status === "preview" || isActive(other);
  return jobs.findLast((other) => other.target_job_id === job.job_id && isOpen(other)) ?? null;
}

/** Say whether the server would let an undo go on. Only one can run, and not while its job runs. */
function isTargetReady(undo, jobs) {
  const target = jobs.find((other) => other.job_id === undo.target_job_id);
  if (target === undefined || isActive(target)) return false;
  return !jobs.some((other) => other.target_job_id === target.job_id && isActive(other));
}

/**
 * Return what a person can do with a job now: start, discard, stop, resume, undo, or rerun.
 *
 * While a start, resume, or revert task for the job waits, nothing, because the task would then
 * fail or surprise. A pending rerun hides only "rerun" so Stop, Start, and Undo stay reachable.
 */
export function listActions(job, jobs, task, rerunTask = null) {
  if (task?.status === "pending") return [];
  const rerun = job.can_rerun && rerunTask?.status !== "pending" ? ["rerun"] : [];
  if (job.status === "preview") {
    // An undo without a block to delete still matters. It leaves the blocks to the other jobs.
    const canStart =
      job.action === "block"
        ? countChanges(job) > 0
        : countChanges(job) !== null && isTargetReady(job, jobs);
    return canStart ? ["start", ...rerun, "discard"] : [...rerun, "discard"];
  }
  if (job.status === "queued" || job.status === "running") return ["stop", ...rerun];
  if (job.started_at === null || job.status === "cancelling") return rerun;

  const canChange =
    job.action === "block" ? findUndo(job, jobs) === null : isTargetReady(job, jobs);
  const actions = [];
  const hasStopped = job.status === "cancelled" || job.status === "failed";
  const itemsLeft = job.counts.pending + job.counts.failed;
  if (hasStopped && itemsLeft > 0 && canChange) actions.push("resume");
  if (job.action === "block" && job.counts.applied > 0 && canChange) actions.push("undo");
  actions.push(...rerun);
  return actions;
}

/** Sort the jobs into groups for the list, the newest first, without those that were discarded. */
export function groupJobs(jobs) {
  const kept = jobs.filter((job) => job.status !== "cancelled" || job.started_at !== null).reverse();
  const groups = [
    { title: "Running", jobs: kept.filter(isActive) },
    { title: "Not started", jobs: kept.filter((job) => job.status === "preview") },
    {
      title: "Earlier",
      jobs: kept.filter((job) => !isActive(job) && job.status !== "preview"),
    },
  ];
  return groups.filter((group) => group.jobs.length > 0);
}
