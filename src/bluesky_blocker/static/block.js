import {
  callApi,
  find,
  formatTime,
  keepFresh,
  make,
  replaceContent,
  runAction,
  show,
  showObstacle,
} from "./common.js";
import {
  describeJob,
  describeObstacle,
  describeTask,
  describeTaskState,
  findPageType,
  summarizePosts,
} from "./logic.js";

const form = find("collect");
const urlInput = find("url");
// The search that was started on this page. When it ends, the page goes to its accounts.
let ownTaskId = null;

function showChoices() {
  const pageType = findPageType(urlInput.value);
  for (const element of form.querySelectorAll("[data-page]")) {
    element.hidden = element.dataset.page !== pageType;
  }
}

/** Return the kinds of account to look for. A profile and a list have only one. */
function readKinds(pageType) {
  switch (pageType) {
    case "post":
      return {
        author: form.elements.author.checked,
        likers: form.elements.likers.checked,
        reposters: form.elements.reposters.checked,
      };
    case "profile":
      return { followers: true };
    case "list":
      return { members: true };
    default:
      throw new Error("That is not the address of a post, a profile, or a list on bsky.app");
  }
}

async function startSearch() {
  const kinds = readKinds(findPageType(urlInput.value));
  if (!Object.values(kinds).includes(true)) {
    throw new Error("Choose the author, the people who liked it, or the people who reposted it");
  }
  const task = await callApi("collections", {
    url: urlInput.value.trim(),
    include_followed: form.elements.include_followed.checked,
    ...kinds,
  });
  ownTaskId = task.task_id;
  // So that a second tap does not start the same search again.
  urlInput.value = "";
  showChoices();
  await refresh();
}

function makeSearch(task, jobs) {
  // The same words as for the job that the search becomes.
  const { title, url } = describeJob({ action: "block", description: describeTask(task) }, []);
  const job = jobs.find((candidate) => candidate.job_id === task.result?.job_id);
  const summary = (job === undefined ? null : summarizePosts(job, jobs)) ?? url;
  const state = [describeTaskState(task)];
  if (task.status === "pending") {
    state.push("You can close this page");
  }
  const link =
    task.status === "done"
      ? make(
          "a",
          { href: `/jobs/${task.result.job_id}`, className: "button", key: task.task_id },
          "Look at them",
        )
      : null;
  return make(
    "li",
    {},
    make("div", {}, title),
    summary === null ? null : make("bdi", { className: "quiet small lines" }, summary),
    make("div", { className: "quiet small" }, `${formatTime(task.created_at)}. ${state.join(". ")}.`),
    link === null ? null : make("div", { className: "actions" }, link),
  );
}

const refresh = keepFresh(async () => {
  const [report, { tasks }] = await Promise.all([callApi("status"), callApi("tasks?limit=50")]);
  showObstacle(find("obstacle"), describeObstacle(report));
  const searches = tasks.filter((task) => ["collect", "preview"].includes(task.operation));
  const ownTask = searches.find((task) => task.task_id === ownTaskId);
  if (ownTask?.status === "done") {
    // Otherwise, the way back to this page would lead to the accounts again.
    ownTaskId = null;
    location.assign(`/jobs/${ownTask.result.job_id}`);
    return null;
  }
  replaceContent(
    find("searches"),
    ...searches.slice(0, 10).map((task) => makeSearch(task, report.jobs)),
  );
  find("recent").hidden = searches.length === 0;
  return searches.some((task) => task.status === "pending") ? 1 : 30;
}, find("refresh-problem"));

urlInput.addEventListener("input", showChoices);
form.addEventListener("submit", (event) => {
  event.preventDefault();
  runAction([find("find")], find("collect-problem"), startSearch);
});
// After a reload, a browser can fill in the last address.
showChoices();
