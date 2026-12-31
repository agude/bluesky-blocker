import { showAccounts } from "./accounts.js";
import { showPosts } from "./posts.js";
import {
  callApi,
  find,
  formatTime,
  keepFresh,
  makeLink,
  makeProgress,
  replaceContent,
  runAction,
  show,
  showObstacle,
} from "./common.js";
import {
  askToStart,
  countChanges,
  countProgress,
  describeJob,
  describeJobTask,
  describeObstacle,
  describeState,
  findJobTask,
  findRerunTask,
  findUndo,
  isActive,
  listActions,
  summarizePosts,
} from "./logic.js";

const INCOMPLETE_TIES =
  "The worker is still finding out whom you may know. In a few minutes, more people can be marked here.";

const jobId = Number(location.pathname.split("/").at(-1));
let job = null;
let maximumSize = 0;
// An undo or rerun asked for on this page. When it ends, the page goes to the new job.
let ownTaskId = null;

const ACTIONS = {
  async start() {
    // What the person sees now, even if another browser changes the job during the question.
    const count = countChanges(job);
    const { question, answer, extra } = askToStart(job, maximumSize);
    if (await confirm(question, answer, extra)) {
      await callApi(`jobs/${jobId}/start`, { expected_count: count, allow_large: extra !== null });
    }
  },
  async discard() {
    const question = "Discard this? Nothing was changed yet, and you can make it again.";
    // Another browser can have started the job during the question. Then it must go on.
    if (await confirm(question, "Discard")) {
      await callApi(`jobs/${jobId}/cancel`, { only_preview: true });
    }
  },
  stop: () => callApi(`jobs/${jobId}/cancel`, {}),
  resume: () => callApi(`jobs/${jobId}/resume`, {}),
  async undo() {
    const task = await callApi(`jobs/${jobId}/revert`, {});
    ownTaskId = task.task_id;
  },
  async rerun() {
    const task = await callApi(`jobs/${jobId}/rerun`, {});
    ownTaskId = task.task_id;
  },
};

function showJob(jobs) {
  const { title, url } = describeJob(job, jobs);
  show(find("title"), title);
  document.title = `${title} - bluesky-blocker`;
  const source = [`Job ${jobId}, made ${formatTime(job.created_at)}`];
  // The card of a post has its own link.
  const isPostShown = summarizePosts(job) !== null;
  if (url !== null && !isPostShown) source.push(" for ", makeLink(url, url, "source"));
  replaceContent(find("source"), ...source);

  const state = [describeState(job)];
  if (job.finish_estimate !== null) state.push(`Ends at about ${formatTime(job.finish_estimate)}`);
  if (job.preview_estimate !== null) {
    state.push(`If you start it now, it ends at about ${formatTime(job.preview_estimate)}`);
  }
  if (job.error !== null) state.push(job.error);
  show(find("state"), `${state.join(". ")}.`);
  const hasProgress = job.started_at !== null && countProgress(job).total > 0;
  replaceContent(find("progress"), ...(hasProgress ? [makeProgress(job)] : []));

  const undo = findUndo(job, jobs);
  find("undo-link").hidden = undo === null;
  if (undo !== null) find("undo-link").firstElementChild.href = `/jobs/${undo.job_id}`;
}

function showActions(actions) {
  for (const name of Object.keys(ACTIONS)) find(name).hidden = !actions.includes(name);
  if (actions.includes("start")) find("start").textContent = askToStart(job, maximumSize).answer;
}

/**
 * Ask before something that is hard to take back. Return whether the answer was yes.
 *
 * With `extra`, the answer is only possible after a tick next to that text.
 */
function confirm(question, answer, extra = null) {
  const dialog = find("confirm");
  find("question").textContent = question;
  find("yes").textContent = answer;
  const agree = find("agree");
  find("extra").hidden = extra === null;
  find("extra-text").textContent = extra ?? "";
  agree.checked = false;
  find("yes").disabled = extra !== null;
  agree.onchange = () => {
    find("yes").disabled = !agree.checked;
  };
  dialog.showModal();
  return new Promise((resolve) => {
    // A browser can hold back the event of the dialog until it draws the page again.
    find("yes").onclick = () => resolve(true);
    dialog.onclose = () => resolve(false);
  });
}

const accounts = showAccounts(jobId, () => refresh());
const posts = showPosts(jobId, find("posts"));

const refresh = keepFresh(async () => {
  const { choiceNumber } = accounts;
  const [report, { tasks }] = await Promise.all([callApi("status"), callApi("tasks?limit=100")]);
  const ownTask = tasks.find((task) => task.task_id === ownTaskId);
  if (ownTask?.status === "done") {
    // Otherwise, the way back to this page would lead to the new job again.
    ownTaskId = null;
    location.assign(`/jobs/${ownTask.result.job_id}`);
    return null;
  }
  maximumSize = report.maximum_job_size;
  job = report.jobs.find((candidate) => candidate.job_id === jobId) ?? null;
  find("unknown").hidden = job !== null;
  find("job").hidden = job === null;
  if (job === null) return null;

  const task = findJobTask(tasks, job);
  const rerunTask = findRerunTask(tasks, job);
  const isOpen = job.status === "preview" || isActive(job);
  showJob(report.jobs);
  showObstacle(find("obstacle"), isOpen ? describeObstacle(report) : null);
  show(find("task"), task === null ? null : describeJobTask(task));
  show(find("rerun-task"), rerunTask === null ? null : describeJobTask(rerunTask));
  showActions(listActions(job, report.jobs, task, rerunTask));
  const canChange = job.status === "preview" && task?.status !== "pending";
  accounts.update(job, { canChange, choiceNumber });
  const mustWait = job.status === "preview" && !report.are_ties_complete;
  show(find("ties"), mustWait ? INCOMPLETE_TIES : null);
  await posts.update(job);
  if (task?.status === "pending" || rerunTask?.status === "pending") return 1;
  // A small job takes only a few seconds.
  return isActive(job) ? 3 : 60;
}, find("refresh-problem"));

// All of them are off during an action, because two actions at once would contradict each other.
const buttons = Object.keys(ACTIONS).map(find);
for (const [name, act] of Object.entries(ACTIONS)) {
  const button = find(name);
  button.addEventListener("click", () => {
    runAction(buttons, find("action-problem"), async () => {
      try {
        await act();
      } finally {
        await refresh();
      }
    });
  });
}
