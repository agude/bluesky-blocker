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
  buildCollectionRequest,
  classifyCollectionInput,
  countWords,
  describeJob,
  describeObstacle,
  describeTask,
  describeTaskState,
  summarizePosts,
} from "./logic.js";

const form = find("collect");
const urlInput = find("url");
const urlCount = find("url-count");
const likersLabel = find("likers-label");
const repostersLabel = find("reposters-label");
const authorLabel = find("author-label");
// The search that was started on this page. When it ends, the page goes to its accounts.
let ownTaskId = null;

function showChoices(showProblem = false) {
  const { urls, pageType, hasPost, problem } = classifyCollectionInput(urlInput.value);
  const showPost = pageType === "post" || (urls.length > 1 && hasPost);
  const isMultiple = urls.length > 1 && hasPost;
  for (const element of form.querySelectorAll("[data-page]")) {
    element.hidden =
      element.dataset.page === "post" ? !showPost : element.dataset.page !== pageType;
  }
  likersLabel.textContent = isMultiple ? "People who liked them" : "People who liked it";
  repostersLabel.textContent = isMultiple ? "People who reposted them" : "People who reposted it";
  authorLabel.textContent = isMultiple ? "The authors" : "The author";
  if (urls.length > 1 && problem !== null && showProblem) {
    show(urlCount, `${problem}.`);
  } else if (urls.length > 1 && pageType === "post") {
    show(urlCount, `${countWords(urls.length, "post")} will be combined into one job.`);
  } else {
    show(urlCount, null);
  }
}

function restoreFailedUrls(task) {
  if (urlInput.value.trim() !== "") return;
  const request = task.request ?? {};
  if (Array.isArray(request.urls) && request.urls.length > 0) {
    urlInput.value = request.urls.join("\n");
  } else if (typeof request.url === "string") {
    urlInput.value = request.url;
  } else {
    return;
  }
  showChoices();
}

async function startSearch() {
  const { path, body } = buildCollectionRequest(urlInput.value, {
    author: form.elements.author.checked,
    likers: form.elements.likers.checked,
    reposters: form.elements.reposters.checked,
    includeFollowed: form.elements.include_followed.checked,
  });
  const task = await callApi(path, body);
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
  const summary = (job === undefined ? null : summarizePosts(job)) ?? url;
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
  const searches = tasks.filter((task) =>
    ["collect", "collect_posts", "preview"].includes(task.operation),
  );
  const ownTask = searches.find((task) => task.task_id === ownTaskId);
  if (ownTask?.status === "done") {
    // Otherwise, the way back to this page would lead to the accounts again.
    ownTaskId = null;
    location.assign(`/jobs/${ownTask.result.job_id}`);
    return null;
  }
  if (ownTask?.status === "failed") {
    ownTaskId = null;
    restoreFailedUrls(ownTask);
  }
  replaceContent(
    find("searches"),
    ...searches.slice(0, 10).map((task) => makeSearch(task, report.jobs)),
  );
  find("recent").hidden = searches.length === 0;
  return searches.some((task) => task.status === "pending") ? 1 : 30;
}, find("refresh-problem"));

urlInput.addEventListener("input", () => showChoices(false));
urlInput.addEventListener("change", () => showChoices(true));
urlInput.addEventListener("keydown", (event) => {
  if ((event.ctrlKey || event.metaKey) && event.key === "Enter") {
    event.preventDefault();
    form.requestSubmit();
  }
});
form.addEventListener("submit", (event) => {
  event.preventDefault();
  showChoices(true);
  runAction([find("find")], find("collect-problem"), startSearch);
});
// After a reload, a browser can fill in the last address.
showChoices();
