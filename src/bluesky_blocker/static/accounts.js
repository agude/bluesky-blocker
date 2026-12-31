import {
  callApi,
  find,
  make,
  makeLink,
  replaceContent,
  runAction,
  show,
} from "./common.js";
import {
  countAccounts,
  countBulkChanges,
  countChange,
  countTies,
  describeBulkResult,
  describeItem,
  describeTie,
  findChange,
  formatCount,
  haveSameCounts,
  listBulkChoices,
  listFilters,
  TIE_KINDS,
} from "./logic.js";
import { findPicture, readProfiles } from "./profiles.js";

const PAGE_SIZE = 50;
const BULK_PAGE_SIZE = 1000;

/**
 * Show the accounts of a job in parts, and let a person change a preview.
 *
 * Return an object whose `update` takes the newest state of the job. `onChange` runs after each
 * change, because the numbers of the job are then new.
 */
export function showAccounts(jobId, onChange) {
  const list = find("items");
  const bulkActions = find("bulk-actions");
  const bulkStatus = find("bulk-status");
  const moreButton = find("more");
  const problem = find("item-problem");
  const rows = new Map();
  let job = null;
  // The counts that belong to the rows on the page.
  let shownCounts = {};
  let shownTieCount = 0;
  let filterQuery = null;
  let nextCursor = null;
  // The kinds of tie that are still to be listed, one after the other. The first is under way.
  let tieKinds = [];
  let canChange = false;
  // Grows with each new list, so that a late answer for an earlier one is dropped.
  let listNumber = 0;
  // Grows before and after each choice of this page.
  let choiceNumber = 0;
  let isBulkRunning = false;
  let mustReload = false;

  async function readMore() {
    const number = listNumber;
    const items = [];
    // Also after a failure, for the rows that are there already.
    const showProfiles = () => {
      const dids = items.map((item) => item.did).filter((did) => did !== null);
      readProfiles(dids, (part, profiles) => {
        for (const did of number === listNumber ? part : []) rows.get(did)?.showProfile(profiles);
      });
    };
    try {
      await readParts(number, items);
    } finally {
      if (number === listNumber) showProfiles();
    }
  }

  /** Read until the page is full or the list ends, and add each account to `items`. */
  async function readParts(number, items) {
    do {
      const query = [filterQuery, `limit=${PAGE_SIZE - items.length}`];
      if (tieKinds.length > 0) query.push(`tie=${tieKinds[0]}`);
      if (nextCursor !== null) query.push(`after=${nextCursor}`);
      const page = await callApi(`jobs/${jobId}/items?${query.join("&")}`);
      if (number !== listNumber) return;
      addHeading(page.items);
      for (const item of page.items) addRow(item);
      items.push(...page.items);
      nextCursor = page.next_cursor;
      if (nextCursor === null) tieKinds.shift();
    } while (items.length < PAGE_SIZE && tieKinds.length > 0);
    moreButton.hidden = nextCursor === null && tieKinds.length === 0;
    find("empty").hidden = list.children.length > 0;
  }

  async function startList(query, { keepStatus = false } = {}) {
    filterQuery = query;
    shownCounts = countAccounts(job);
    shownTieCount = countTies(job);
    nextCursor = null;
    tieKinds = countTies(job) > 0 && !query.includes("tie=") ? [...TIE_KINDS] : [];
    listNumber += 1;
    rows.clear();
    list.replaceChildren();
    find("empty").hidden = true;
    // The next part has no place before the first one is there.
    moreButton.hidden = true;
    if (!keepStatus) show(bulkStatus, null);
    showFilters();
    showBulkActions();
    const number = listNumber;
    try {
      show(problem, null);
      await readMore();
    } catch (error) {
      if (number !== listNumber) return;
      // Then the button reads the first part again.
      moreButton.hidden = false;
      show(problem, `${error.message}.`);
    }
  }

  /** Tell apart the accounts that the user may know from the others, which follow them. */
  function addHeading(items) {
    if (tieKinds.length === 0 || items.length === 0) return;
    const text = tieKinds[0] === "none" ? "Everybody else" : "People you may know";
    const headings = [...list.querySelectorAll("h3")].map((heading) => heading.textContent);
    // Without anybody to know, the others need no name.
    if (headings.includes(text) || (tieKinds[0] === "none" && headings.length === 0)) return;
    list.append(make("li", {}, make("h3", {}, text)));
  }

  function addRow(firstItem) {
    // If the worker learns something between two parts, an account can be in both.
    if (rows.has(firstItem.did)) return;
    const row = makeRow(firstItem, problem, async (did, choice) => {
      choiceNumber += 1;
      try {
        const { items } = await callApi(`jobs/${jobId}/choices`, { dids: [did], choice });
        shownCounts = countChange(shownCounts, row.item, items[0]);
        // The account stays where it is, so that a wrong tap is easy to undo.
        row.showItem(items[0], canChange);
      } finally {
        choiceNumber += 1;
        // After a failure too, because another browser can have started the job.
        onChange();
      }
    });
    row.showItem(firstItem, canChange);
    if (firstItem.did !== null) rows.set(firstItem.did, row);
    list.append(row.element);
  }

  /** Collect every account that matches `query`, across all pages. */
  async function readAllMatchingItems(query) {
    const all = [];
    let cursor = null;
    do {
      const parts = [query, `limit=${BULK_PAGE_SIZE}`];
      if (cursor !== null) parts.push(`after=${cursor}`);
      const page = await callApi(`jobs/${jobId}/items?${parts.join("&")}`);
      all.push(...page.items);
      cursor = page.next_cursor;
    } while (cursor !== null);
    return all;
  }

  async function applyBulkChoice(action) {
    choiceNumber += 1;
    isBulkRunning = true;
    show(bulkStatus, null);
    try {
      const matched = await readAllMatchingItems(action.query);
      const beforeByDid = new Map();
      for (const item of matched) {
        if (item.did !== null) beforeByDid.set(item.did, rows.get(item.did)?.item ?? item);
      }
      const dids = [...beforeByDid.keys()];
      if (dids.length === 0) {
        show(bulkStatus, describeBulkResult(action.choice, 0));
        return;
      }
      const { items } = await callApi(`jobs/${jobId}/choices`, { dids, choice: action.choice });
      shownCounts = countBulkChanges(shownCounts, beforeByDid, items);
      for (const updated of items) rows.get(updated.did)?.showItem(updated, canChange);
      if (action.reloadAfter) mustReload = true;
      show(bulkStatus, describeBulkResult(action.choice, items.length));
    } finally {
      isBulkRunning = false;
      choiceNumber += 1;
      onChange();
    }
  }

  function showBulkActions() {
    const actions = listBulkChoices(job, filterQuery, canChange);
    const hadFocus = bulkActions.contains(document.activeElement);
    bulkActions.hidden = actions.length === 0;
    const buttons = actions.map((action) => {
      const button = make(
        "button",
        { type: "button", key: action.key, disabled: isBulkRunning },
        action.label,
      );
      button.addEventListener("click", () => {
        const controls = [
          ...bulkActions.querySelectorAll("button"),
          ...find("filters").querySelectorAll("button"),
          ...list.querySelectorAll("button"),
          moreButton,
        ];
        runAction(controls, problem, () => applyBulkChoice(action));
      });
      return button;
    });
    replaceContent(bulkActions, ...buttons);
    // When the clicked bulk button disappears, keep keyboard focus on the remaining one.
    if (hadFocus && !bulkActions.contains(document.activeElement)) {
      bulkActions.querySelector("button")?.focus();
    }
  }

  function showFilters() {
    const buttons = listFilters(job, filterQuery).map(({ label, query, count }) => {
      const text = `${label} (${formatCount(count)})`;
      const button = make("button", { type: "button", key: query }, text);
      button.setAttribute("aria-pressed", String(query === filterQuery));
      button.addEventListener("click", () => startList(query));
      return button;
    });
    replaceContent(find("filters"), ...buttons);
  }

  /** Say whether the rows can be wrong now, because something else changed the job. */
  function isOutdated(newJob) {
    if (job === null || job.status !== newJob.status) return true;
    // A job that runs changes all the time. A new list each time would move under the reader.
    if (newJob.status !== "preview") return false;
    // When the worker finds more people whom the user may know, they belong at the top.
    if (countTies(newJob) !== shownTieCount) return true;
    return !haveSameCounts(shownCounts, countAccounts(newJob));
  }

  moreButton.addEventListener("click", () => runAction([moreButton], problem, readMore));

  return {
    /** Read this before the job is read, and pass it to `update`. */
    get choiceNumber() {
      return choiceNumber;
    },
    update(newJob, options) {
      find("accounts").hidden = newJob.action !== "block";
      if (newJob.action !== "block") return;
      // If a choice was made while the job was read, or a bulk action is under way, wait for
      // the refresh that runs when it finishes.
      if (isBulkRunning || options.choiceNumber !== choiceNumber) return;
      const reloadFromBulk = mustReload;
      mustReload = false;
      const mustStart = reloadFromBulk || isOutdated(newJob);
      const hasNewStatus = job?.status !== newJob.status;
      job = newJob;
      if (canChange !== options.canChange) {
        canChange = options.canChange;
        for (const row of rows.values()) row.showItem(null, canChange);
      }
      if (mustStart) {
        startList(hasNewStatus ? listFilters(job)[0]?.query ?? "status=pending" : filterQuery, {
          keepStatus: reloadFromBulk,
        });
      } else {
        showFilters();
        showBulkActions();
      }
    },
  };
}

/** Make the row of one account. `change` sends a choice for it. */
function makeRow(firstItem, problem, change) {
  let item = firstItem;
  const { did, handle } = item;
  const picture = make("img", { className: "avatar", alt: "", loading: "lazy", width: 44, height: 44 });
  const name = make("bdi", { className: "name" }, handle ?? did ?? "");
  const handleText = make("bdi", { className: "handle quiet small" }, handle === null ? "" : did ?? "");
  const about = make("bdi", { className: "about small" });
  const note = make("div", { className: "quiet small" });
  const tie = make("div", { className: "tie small" }, describeTie(item.tie));
  tie.hidden = item.tie === null;
  const button = make("button", { type: "button" });
  button.addEventListener("click", () => {
    runAction([button], problem, () => change(did, findChange(item).choice));
  });
  const title = did === null ? name : makeLink(`https://bsky.app/profile/${did}`, "");
  if (did !== null) title.append(name);
  const words = make("div", { className: "words" }, title, handleText, tie, about, note);
  const className = item.tie === null ? "account" : "account known";
  const element = make("li", { className }, picture, words, button);

  return {
    element,
    get item() {
      return item;
    },
    /** Show a new state of the account, or the same one if it is null. */
    showItem(newItem, canChange) {
      item = newItem ?? item;
      const possibleChange = did === null || !canChange ? null : findChange(item);
      button.hidden = possibleChange === null;
      button.textContent = possibleChange?.label ?? "";
      button.setAttribute("aria-label", `${button.textContent}: ${name.textContent}`);
      show(note, describeItem(item));
      element.classList.toggle("out", item.status === "skipped");
    },
    /** Show the profile from a map, which is null if Bluesky did not answer. */
    showProfile(profiles) {
      if (profiles === null) return;
      const profile = profiles.get(did);
      if (profile === undefined) {
        about.textContent = "Bluesky does not show this account.";
        return;
      }
      name.textContent = profile.displayName?.trim() || profile.handle;
      handleText.textContent = `@${profile.handle}`;
      about.textContent = profile.description ?? "";
      const url = findPicture(profile);
      if (url !== null) picture.src = url;
      button.setAttribute("aria-label", `${button.textContent}: ${name.textContent}`);
    },
  };
}
