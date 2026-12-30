import { callApi, find, make, makeLink, runAction, show } from "./common.js";
import { describeItem, findChange, formatCount, listFilters } from "./logic.js";
import { findPicture, readProfiles } from "./profiles.js";

const PAGE_SIZE = 50;

/**
 * Show the accounts of a job in parts, and let a person change a preview.
 *
 * Return an object whose `update` takes the newest state of the job. `onChange` runs after each
 * change, because the numbers of the job are then new.
 */
export function showAccounts(jobId, onChange) {
  const list = find("items");
  const moreButton = find("more");
  const problem = find("item-problem");
  const rows = new Map();
  let filterQuery = null;
  let nextCursor = null;
  let canChange = false;
  let lastStatus = null;
  // Grows with each new list, so that a late answer for an earlier one is dropped.
  let listNumber = 0;

  async function readMore() {
    const number = listNumber;
    const after = nextCursor === null ? "" : `&after=${nextCursor}`;
    const page = await callApi(`jobs/${jobId}/items?${filterQuery}&limit=${PAGE_SIZE}${after}`);
    if (number !== listNumber) return;
    for (const item of page.items) addRow(item);
    nextCursor = page.next_cursor;
    moreButton.hidden = nextCursor === null;
    find("empty").hidden = list.children.length > 0;
    const dids = page.items.map((item) => item.did).filter((did) => did !== null);
    readProfiles(dids, (part, profiles) => {
      for (const did of number === listNumber ? part : []) rows.get(did)?.showProfile(profiles);
    });
  }

  function startList(query) {
    filterQuery = query;
    nextCursor = null;
    listNumber += 1;
    rows.clear();
    list.replaceChildren();
    find("empty").hidden = true;
    return runAction(moreButton, problem, readMore);
  }

  function addRow(item) {
    const row = makeRow(item, async (did, choice) => {
      const { items } = await callApi(`jobs/${jobId}/choices`, { dids: [did], choice });
      // The account stays where it is, so that a wrong tap is easy to undo.
      row.showItem(items[0], canChange);
      onChange();
    }, problem);
    row.showItem(item, canChange);
    if (item.did !== null) rows.set(item.did, row);
    list.append(row.element);
  }

  function showFilters(job) {
    const buttons = listFilters(job).map(({ label, query, count }) => {
      const button = make("button", { type: "button" }, `${label} (${formatCount(count)})`);
      button.setAttribute("aria-pressed", String(query === filterQuery));
      button.addEventListener("click", () => {
        startList(query);
        showFilters(job);
      });
      return button;
    });
    find("filters").replaceChildren(...buttons);
  }

  moreButton.addEventListener("click", () => runAction(moreButton, problem, readMore));

  return {
    update(job, options) {
      find("accounts").hidden = job.action !== "block";
      if (job.action !== "block") return;
      if (canChange !== options.canChange) {
        canChange = options.canChange;
        for (const row of rows.values()) row.showItem(null, canChange);
      }
      // Most accounts of a job change when it starts. Later, only a new list shows what is new.
      const hasStarted = lastStatus === "preview" && job.status !== "preview";
      lastStatus = job.status;
      if (filterQuery === null || hasStarted) {
        startList(listFilters(job)[0]?.query ?? "status=pending");
      }
      showFilters(job);
    },
  };
}

/** Make the row of one account. `change` sends a choice for it. */
function makeRow(firstItem, change, problem) {
  let item = firstItem;
  const { did, handle } = item;
  const picture = make("img", { className: "avatar", alt: "", loading: "lazy", width: 44, height: 44 });
  const name = make("bdi", { className: "name" }, handle ?? did ?? "");
  const handleText = make("bdi", { className: "handle quiet small" }, handle === null ? "" : did ?? "");
  const about = make("bdi", { className: "about small" });
  const note = make("div", { className: "quiet small" });
  const button = make("button", { type: "button" });
  button.addEventListener("click", () => {
    runAction(button, problem, () => change(did, findChange(item).choice));
  });
  const title = did === null ? name : makeLink(`https://bsky.app/profile/${did}`, "");
  if (did !== null) title.append(name);
  const words = make("div", { className: "words" }, title, handleText, about, note);
  const element = make("li", { className: "account" }, picture, words, button);

  return {
    element,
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
