import {
  callApi,
  find,
  formatTime,
  keepFresh,
  make,
  makeProgress,
  replaceContent,
  showObstacle,
} from "./common.js";
import {
  describeJob,
  describeObstacle,
  describeState,
  groupJobs,
  isActive,
  summarizePosts,
} from "./logic.js";

function makeJob(job, jobs) {
  const { title, url } = describeJob(job, jobs);
  const summary = summarizePosts(job, jobs) ?? url;
  const parts = [describeState(job)];
  if (job.finish_estimate !== null) parts.push(`Ends at about ${formatTime(job.finish_estimate)}`);
  return make(
    "li",
    {},
    make("a", { href: `/jobs/${job.job_id}`, key: job.job_id }, title),
    summary === null ? null : make("bdi", { className: "quiet small lines" }, summary),
    make("div", {}, `${parts.join(". ")}.`),
    isActive(job) ? makeProgress(job) : null,
    make("div", { className: "quiet small" }, `Job ${job.job_id}, ${formatTime(job.created_at)}`),
  );
}

keepFresh(async () => {
  const report = await callApi("status");
  const groups = groupJobs(report.jobs);
  const isWorkOpen = report.jobs.some(isActive);
  showObstacle(find("obstacle"), isWorkOpen ? describeObstacle(report) : null);
  replaceContent(
    find("groups"),
    ...groups.flatMap((group) => [
      make("h2", {}, group.title),
      make("ul", { className: "list" }, ...group.jobs.map((job) => makeJob(job, report.jobs))),
    ]),
  );
  find("empty").hidden = groups.length > 0;
  return isWorkOpen ? 10 : 30;
}, find("refresh-problem"));
