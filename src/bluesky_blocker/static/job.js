import { showAccounts } from "./accounts.js";
import { callApi, find, formatTime, keepFresh, makeLink, runAction, show } from "./common.js";
import {
  STATUS_WORDS,
  askToBlock,
  countProgress,
  countWords,
  describeJob,
  describeJobTask,
  describeObstacle,
  findJobTask,
  formatCount,
  isActive,
} from "./logic.js";

const jobId = Number(location.pathname.split("/").at(-1));
const startButton = find("start");
let job = null;

function showHeader() {
  const { title, url } = describeJob(job);
  show(find("title"), title);
  const parts = [`Job ${jobId}, made ${formatTime(job.created_at)}`];
  if (url !== null) parts.push(" for ", makeLink(url, url));
  find("source").replaceChildren(...parts);
}

function describeState() {
  if (job.status === "preview") {
    const count = countWords(job.counts.pending, "account");
    return `Not started. It would block ${count}.`;
  }
  const { done, total } = countProgress(job);
  const parts = [`${STATUS_WORDS[job.status]}, ${formatCount(done)} of ${formatCount(total)} done`];
  if (job.finish_estimate !== null) parts.push(`Ends at about ${formatTime(job.finish_estimate)}`);
  if (job.error !== null) parts.push(job.error);
  return `${parts.join(". ")}.`;
}

function showProgress() {
  const progress = find("progress");
  const { done, total } = countProgress(job);
  progress.hidden = job.status === "preview" || total === 0;
  progress.max = Math.max(total, 1);
  progress.value = done;
}

function showActions(task) {
  const count = job.counts.pending;
  startButton.hidden = job.status !== "preview" || count === 0 || task?.status === "pending";
  startButton.textContent = `Block ${countWords(count, "account")}`;
}

/** Ask before something that is hard to take back. Return whether the answer was yes. */
function confirm(question, answer) {
  const dialog = find("confirm");
  find("question").textContent = question;
  find("yes").textContent = answer;
  dialog.returnValue = "no";
  dialog.showModal();
  return new Promise((resolve) => {
    dialog.addEventListener("close", () => resolve(dialog.returnValue === "yes"), { once: true });
  });
}

async function start() {
  // The number that the person sees now, even if another browser changes the job meanwhile.
  const count = job.counts.pending;
  const { question, answer } = askToBlock(job);
  if (!(await confirm(question, answer))) return;
  await callApi(`jobs/${jobId}/start`, { expected_count: count });
  await refresh();
}

const refresh = keepFresh(async () => {
  const [report, { tasks }] = await Promise.all([
    callApi(`jobs/${jobId}`),
    callApi("tasks?limit=100"),
  ]);
  [job] = report.jobs;
  const task = findJobTask(tasks, job);
  showHeader();
  show(find("obstacle"), describeObstacle(report));
  show(find("state"), describeState());
  showProgress();
  show(find("task"), task === null ? null : describeJobTask(task));
  showActions(task);
  accounts.update(job, { canChange: job.status === "preview" && task?.status !== "pending" });
  find("job").hidden = false;
  document.title = `${find("title").textContent} - bluesky-blocker`;
  if (task?.status === "pending") return 2;
  return isActive(job) ? 10 : 60;
}, find("refresh-problem"));

const accounts = showAccounts(jobId, () => refresh());
startButton.addEventListener("click", () => {
  runAction(startButton, find("action-problem"), start);
});
