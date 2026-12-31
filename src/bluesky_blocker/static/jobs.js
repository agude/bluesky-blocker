import {
  callApi,
  find,
  formatTime,
  keepFresh,
  make,
  makeProgress,
  replaceContent,
  runAction,
  showObstacle,
} from "./common.js";
import {
  describeJob,
  describeJobTask,
  describeObstacle,
  describeState,
  findJobTask,
  findRerunTask,
  groupJobs,
  isActive,
  summarizePosts,
} from "./logic.js";

// The rerun that was started on this page. When it ends, the page goes to the new preview.
let ownTaskId = null;

function rerunJob(jobId) {
  const buttons = [...find("groups").querySelectorAll("button")];
  runAction(buttons, find("action-problem"), async () => {
    try {
      const task = await callApi(`jobs/${jobId}/rerun`, {});
      ownTaskId = task.task_id;
    } finally {
      await refresh();
    }
  });
}

function makeJob(job, jobs, tasks) {
  const { title, url } = describeJob(job, jobs);
  const summary = summarizePosts(job) ?? url;
  const parts = [describeState(job)];
  if (job.finish_estimate !== null) parts.push(`Ends at about ${formatTime(job.finish_estimate)}`);
  const task = findJobTask(tasks, job);
  const rerunTask = findRerunTask(tasks, job);
  const rerunButton =
    job.can_rerun && rerunTask?.status !== "pending"
      ? make(
          "button",
          {
            type: "button",
            key: `rerun-${job.job_id}`,
            onclick: () => rerunJob(job.job_id),
          },
          "Rerun",
        )
      : null;
  return make(
    "li",
    {},
    make("a", { href: `/jobs/${job.job_id}`, key: job.job_id }, title),
    summary === null ? null : make("bdi", { className: "quiet small lines" }, summary),
    make("div", {}, `${parts.join(". ")}.`),
    isActive(job) ? makeProgress(job) : null,
    task === null ? null : make("div", { className: "quiet small", role: "status" }, describeJobTask(task)),
    rerunTask === null
      ? null
      : make("div", { className: "quiet small", role: "status" }, describeJobTask(rerunTask)),
    make("div", { className: "quiet small" }, `Job ${job.job_id}, ${formatTime(job.created_at)}`),
    rerunButton === null ? null : make("div", { className: "actions" }, rerunButton),
  );
}

const refresh = keepFresh(async () => {
  const [report, { tasks }] = await Promise.all([callApi("status"), callApi("tasks?limit=100")]);
  const ownTask = tasks.find((task) => task.task_id === ownTaskId);
  if (ownTask?.status === "done") {
    // Otherwise, the way back to this page would lead to the rerun again.
    ownTaskId = null;
    location.assign(`/jobs/${ownTask.result.job_id}`);
    return null;
  }
  const groups = groupJobs(report.jobs);
  const isWorkOpen = report.jobs.some(isActive);
  const hasPendingRerun = tasks.some(
    (task) => task.operation === "rerun" && task.status === "pending",
  );
  showObstacle(find("obstacle"), isWorkOpen || hasPendingRerun ? describeObstacle(report) : null);
  replaceContent(
    find("groups"),
    ...groups.flatMap((group) => [
      make("h2", {}, group.title),
      make("ul", { className: "list" }, ...group.jobs.map((job) => makeJob(job, report.jobs, tasks))),
    ]),
  );
  find("empty").hidden = groups.length > 0;
  if (hasPendingRerun) return 1;
  return isWorkOpen ? 10 : 30;
}, find("refresh-problem"));
