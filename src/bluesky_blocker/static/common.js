// What every page needs: requests to the API, elements, and waiting.
//
// Names and descriptions come from strangers. They only ever become text, never HTML. The
// Content-Security-Policy of the pages makes a browser refuse the other way too.

import { countProgress } from "./logic.js";

/** An error with the name that the API gives it. */
export class ApiError extends Error {
  constructor({ name, message }) {
    super(message);
    this.name = name;
  }
}

/** Send a request to the API, and return its document. With a body, the request is a POST. */
export async function callApi(path, body) {
  const options = body === undefined ? {} : { method: "POST", body: JSON.stringify(body) };
  let response;
  try {
    response = await fetch(`/api/${path}`, options);
  } catch {
    throw new ApiError({ name: "no_connection", message: "The website does not answer" });
  }
  if (response.status === 401) {
    // The start page has the button to sign in.
    location.assign("/");
    return new Promise(() => {});
  }
  const document = await response.json().catch(() => ({
    error: { name: "no_connection", message: `The website answered with ${response.status}` },
  }));
  // A task or a connection that failed has an error too, but the request for it did not fail.
  if (document.error && Object.keys(document).length === 1) throw new ApiError(document.error);
  return document;
}

/** Make an element. Children are elements or text, and text stays text. `key` is its data-key. */
export function make(name, { key, ...properties } = {}, ...children) {
  const element = Object.assign(document.createElement(name), properties);
  if (key !== undefined) element.dataset.key = key;
  element.append(...children.filter((child) => child !== null));
  return element;
}

export function find(id) {
  return document.getElementById(id);
}

/** Show a text in an element, or hide the element if there is none. */
export function show(element, text) {
  element.hidden = !text;
  element.textContent = text ?? "";
}

/**
 * Replace the content of an element, unless it would stay the same.
 *
 * The new element with the same `data-key` gets the focus back. Otherwise, a person who uses a
 * keyboard or a screen reader would start again at the top each time that the page is refreshed.
 */
export function replaceContent(parent, ...children) {
  if (make("div", {}, ...children).innerHTML === parent.innerHTML) return;
  const focused = parent.contains(document.activeElement) ? document.activeElement : null;
  const key = focused?.dataset.key;
  parent.replaceChildren(...children);
  if (key !== undefined) parent.querySelector(`[data-key="${CSS.escape(key)}"]`)?.focus();
}

/** Show what keeps every job from going on, with a way to the remedy, or hide the notice. */
export function showObstacle(element, obstacle) {
  element.hidden = obstacle === null;
  if (obstacle === null) return;
  const link = make("a", { href: "/account", key: "account" }, "Connect it");
  replaceContent(element, obstacle.text, ...(obstacle.needsAccount ? [" ", link] : []));
}

/** Make a link to a page of bsky.app, which opens in a new tab. */
export function makeLink(url, text, key) {
  return make("a", { href: url, target: "_blank", rel: "noopener noreferrer", key }, text);
}

/** Make a bar that shows how much of a started job is done. */
export function makeProgress(job) {
  const { done, total } = countProgress(job);
  const progress = make("progress", { max: Math.max(total, 1), value: done });
  progress.setAttribute("aria-label", "Progress");
  return progress;
}

export function formatTime(text) {
  return new Date(text).toLocaleString(undefined, { dateStyle: "medium", timeStyle: "short" });
}

/**
 * Run an action for some buttons, which are off until the action ends.
 *
 * Two quick taps must not send a request twice. An error is shown in `problem`.
 */
export async function runAction(buttons, problem, action) {
  for (const button of buttons) button.disabled = true;
  show(problem, null);
  try {
    await action();
  } catch (error) {
    show(problem, `${error.message}.`);
  } finally {
    for (const button of buttons) button.disabled = false;
  }
}

/**
 * Call `refresh` now, and again after the number of seconds that it returns, or never if it
 * returns null. A hidden page waits until somebody looks at it. The result starts it again at
 * once.
 */
export function keepFresh(refresh, problem) {
  let timer = null;
  let running = null;
  let isWanted = false;

  async function run() {
    clearTimeout(timer);
    // One at a time, so that an old answer never replaces a newer one.
    if (running !== null) {
      isWanted = true;
      return running;
    }
    running = (async () => {
      let seconds;
      do {
        isWanted = false;
        try {
          seconds = await refresh();
          show(problem, null);
        } catch (error) {
          show(problem, `${error.message}. Trying again.`);
          seconds = 10;
        }
      } while (isWanted);
      running = null;
      if (seconds !== null) timer = setTimeout(() => document.hidden || run(), seconds * 1000);
    })();
    return running;
  }

  document.addEventListener("visibilitychange", () => document.hidden || run());
  // Safari and Firefox keep a page that was left, and show it again as it was.
  window.addEventListener("pageshow", (event) => event.persisted && run());
  run();
  return run;
}
