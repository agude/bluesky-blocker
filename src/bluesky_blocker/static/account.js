import { callApi, find, formatTime, keepFresh, runAction, show } from "./common.js";
import { describeAccount, describeConnection } from "./logic.js";

const POLL_MILLISECONDS = 500;
// A worker that runs answers much sooner.
const LONGEST_WAIT_MILLISECONDS = 40_000;

const button = find("connect");

/** Ask for a connection until the worker is done with this step, and return it. */
async function waitForWorker(id) {
  const endsAt = Date.now() + LONGEST_WAIT_MILLISECONDS;
  while (Date.now() < endsAt) {
    const connection = await callApi(`connections/${id}`);
    if (connection.status !== "requested" && connection.status !== "answered") return connection;
    show(find("progress"), describeConnection(connection));
    await new Promise((resolve) => setTimeout(resolve, POLL_MILLISECONDS));
  }
  throw new Error("The worker does not answer. Check that it is running");
}

/** Show the end of a connection. A failure becomes the error of the action. */
function showEnd(connection) {
  if (connection.status === "failed") throw new Error(`Not connected: ${connection.error.message}`);
  show(find("progress"), describeConnection(connection));
}

async function connect() {
  try {
    const { connection_id: id } = await callApi("connections", {});
    const connection = await waitForWorker(id);
    // The link comes from the worker, and leads to the server that signs in this account.
    if (connection.status === "ready" && connection.link.startsWith("https://")) {
      // The way back from Bluesky can show this page as it was left.
      show(find("progress"), null);
      location.assign(connection.link);
      return;
    }
    showEnd(connection);
  } catch (error) {
    show(find("progress"), null);
    throw error;
  }
}

/** Follow the connection with which the browser came back from Bluesky. */
async function finish(id) {
  // A reload must not show the end again.
  history.replaceState(null, "", "/account");
  if (!/^\d+$/.test(id)) throw new Error("That sign-in was not started here, or it was used already");
  try {
    showEnd(await waitForWorker(id));
  } catch (error) {
    show(find("progress"), null);
    throw error;
  } finally {
    await refresh();
  }
}

const refresh = keepFresh(async () => {
  const report = await callApi("status");
  const { state, action } = describeAccount(report, formatTime);
  show(find("state"), state);
  button.textContent = action;
  button.hidden = false;
  return 30;
}, find("refresh-problem"));

button.addEventListener("click", () => runAction([button], find("problem"), connect));

const id = new URLSearchParams(location.search).get("connection");
if (id !== null) runAction([button], find("problem"), () => finish(id));
