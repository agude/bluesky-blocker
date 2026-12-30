import { callApi, formatTime, make, makeLink, replaceContent } from "./common.js";
import { countWords, nameAuthor } from "./logic.js";

const PICTURE_ORIGIN = "https://cdn.bsky.app/";
// A job from a candidates file can have many. The others are behind one tap.
const OPEN_COUNT = 1;

/** Show the posts that led to a job. The ledger has their words, so they stay after a block. */
export function showPosts(jobId, element) {
  let shownCount = 0;

  return {
    /** Read the posts again if the worker has read more of them since. */
    async update(job, jobs) {
      const source = jobs.find((candidate) => candidate.job_id === job.target_job_id) ?? job;
      if (source.post_count === shownCount) return;
      const { posts } = await callApi(`jobs/${jobId}/posts`);
      shownCount = source.post_count;
      const cards = posts.map((post) => makePost(post, post.url));
      const others = cards.splice(OPEN_COUNT);
      if (others.length > 0) {
        const summary = make("summary", {}, `Show ${countWords(others.length, "more post")}`);
        cards.push(make("details", {}, summary, ...others));
      }
      replaceContent(element, ...cards);
    },
  };
}

/** Make the card of a post. `url` is null for a quoted one, which has no address here. */
function makePost(post, url) {
  const name = make("bdi", { className: "name" }, post.author_name || nameAuthor(post));
  const time = Number.isNaN(Date.parse(post.created_at)) ? "" : `, ${formatTime(post.created_at)}`;
  const place = make("span", { className: "quiet small" }, " ", nameAuthor(post), time);
  return make(
    "article",
    { className: "card post" },
    make("div", { className: "author" }, name, place),
    post.text === "" ? null : make("bdi", { className: "text" }, post.text),
    makePictures(post.pictures),
    post.has_video ? make("div", { className: "quiet small" }, "With a video") : null,
    // Only its words, because a stranger chose where it leads.
    post.link === null
      ? null
      : make("bdi", { className: "quiet small lines" }, `Links to ${post.link.title} ${post.link.url}`),
    post.quoted === null ? null : makePost(post.quoted, null),
    url === null ? null : make("div", { className: "small" }, makeLink(url, "Open on Bluesky")),
  );
}

function makePictures(pictures) {
  const shown = pictures.filter(({ url }) => url.startsWith(PICTURE_ORIGIN));
  if (shown.length === 0) return null;
  return make(
    "div",
    { className: "pictures" },
    ...shown.map(({ url, description }) =>
      make("img", { src: url, alt: description || "A picture without a description", loading: "lazy" }),
    ),
  );
}
