import { showAccounts } from "./accounts.js";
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
  findUndo,
  isActive,
  listActions,
} from "./logic.js";

const jobId = Number(location.pathname.split("/").at(-1));
let job = null;
// The count for an undo that was asked for on this page. When it ends, the page goes to the undo.
let ownTaskId = null;

const ACTIONS = {
  async start() {
    // What the person sees now, even if another browser changes the job during the question.
    const count = countChanges(job);
    const { question, answer } = askToStart(job);
    if (await confirm(question, answer)) {
      await callApi(`jobs/${jobId}/start`, { expected_count: count });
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
};

function showJob(jobs) {
  const { title, url } = describeJob(job, jobs);
  show(find("title"), title);
  document.title = `${title} - bluesky-blocker`;
  const source = [`Job ${jobId}, made ${formatTime(job.created_at)}`];
  if (url !== null) source.push(" for ", makeLink(url, url, "source"));
  replaceContent(find("source"), ...source);

  const state = [describeState(job)];
  if (job.finish_estimate !== null) state.push(`Ends at about ${formatTime(job.finish_estimate)}`);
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
  if (actions.includes("start")) find("start").textContent = askToStart(job).answer;
}

/** Ask before something that is hard to take back. Return whether the answer was yes. */
function confirm(question, answer) {
  const dialog = find("confirm");
  find("question").textContent = question;
  find("yes").textContent = answer;
  dialog.showModal();
  return new Promise((resolve) => {
    // A browser can hold back the event of the dialog until it draws the page again.
    find("yes").onclick = () => resolve(true);
    dialog.onclose = () => resolve(false);
  });
}

const accounts = showAccounts(jobId, () => refresh());

const refresh = keepFresh(async () => {
  const { choiceNumber } = accounts;
  const [report, { tasks }] = await Promise.all([callApi("status"), callApi("tasks?limit=100")]);
  const ownTask = tasks.find((task) => task.task_id === ownTaskId);
  if (ownTask?.status === "done") {
    // Otherwise, the way back to this page would lead to the undo again.
    ownTaskId = null;
    location.assign(`/jobs/${ownTask.result.job_id}`);
    return null;
  }
  job = report.jobs.find((candidate) => candidate.job_id === jobId) ?? null;
  find("unknown").hidden = job !== null;
  find("job").hidden = job === null;
  if (job === null) return null;

  const task = findJobTask(tasks, job);
  const isOpen = job.status === "preview" || isActive(job);
  showJob(report.jobs);
  show(find("obstacle"), isOpen ? describeObstacle(report) : null);
  show(find("task"), task === null ? null : describeJobTask(task));
  showActions(listActions(job, report.jobs, task));
  const canChange = job.status === "preview" && task?.status !== "pending";
  accounts.update(job, { canChange, choiceNumber });
  if (task?.status === "pending") return 2;
  return isActive(job) ? 10 : 60;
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
