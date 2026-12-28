"use strict";

const REFRESH_MS = 5000;
const PAGE_SIZE = 50;
const VIEWS = { jobs: showJobs, schedules: showSchedules, queues: showQueues, nodes: showNodes };
const STATUS_STYLE = {
  SUCCEEDED: "good", ALIVE: "good", ACTIVE: "good",
  RUNNING: "active",
  PENDING: "waiting",
  LOST: "warning", INTERRUPTED: "warning",
  DEAD: "critical", FAILED: "critical", TIMED_OUT: "critical",
  CANCELLED: "off", STOPPED: "off", PAUSED: "off",
};

const $ = id => document.getElementById(id);
const filters = $("job-filters");

let key = sessionStorage.getItem("apiKey");
let pages = [null]; // The "before" value of each page visited, the current one last.
let selectedJob = null;
let refreshNumber = 0;

// ---- Talking to the API

class ApiError extends Error {
  constructor(status, message) {
    super(message);
    this.status = status;
  }
}

async function api(path, method = "GET") {
  const headers = key ? { Authorization: "Bearer " + key } : {};
  let response;
  try {
    response = await fetch(path, { method, headers });
  } catch (e) {
    throw new ApiError(0, "This node cannot be reached.");
  }
  const text = await response.text();
  if (!response.ok) {
    let detail = "The request failed with status " + response.status + ".";
    try {
      detail = JSON.parse(text).detail || detail;
    } catch (e) { /* Not JSON. */ }
    throw new ApiError(response.status, detail);
  }
  return text ? JSON.parse(text) : null;
}

// ---- Building elements. Text is only ever set as text, never as HTML, because it comes from clients.

function el(tag, properties = {}, ...children) {
  const element = Object.assign(document.createElement(tag), properties);
  element.append(...children.filter(child => child !== null && child !== undefined));
  return element;
}

function status(name) {
  const label = name.charAt(0) + name.slice(1).toLowerCase().replace("_", " ");
  return el("span", { className: "status " + (STATUS_STYLE[name] || "off") }, label);
}

function time(iso) {
  return iso ? el("time", { dateTime: iso, title: iso }, new Date(iso).toLocaleString()) : "–";
}

function duration(seconds) {
  if (seconds < 1) return Math.round(seconds * 1000) + " ms";
  if (seconds < 60) return seconds.toFixed(1) + " s";
  if (seconds < 3600) return Math.floor(seconds / 60) + " min " + Math.floor(seconds % 60) + " s";
  if (seconds < 86400) return Math.floor(seconds / 3600) + " h " + Math.floor(seconds % 3600 / 60) + " min";
  return Math.floor(seconds / 86400) + " d " + Math.floor(seconds % 86400 / 3600) + " h";
}

// Columns are [title, function from row to content, optional class].
function table(columns, rows, empty) {
  if (rows.length === 0) return el("p", { className: "empty" }, empty);
  const head = el("tr", {}, ...columns.map(([title, , style]) => el("th", { scope: "col", className: style || "" }, title)));
  const body = rows.map(row => el("tr", {}, ...columns.map(([, content, style]) => {
    const cell = el("td", { className: style || "" });
    const value = content(row);
    cell.append(...(Array.isArray(value) ? value : [value]));
    return cell;
  })));
  return el("div", { className: "table" }, el("table", {}, el("thead", {}, head), el("tbody", {}, ...body)));
}

// A button that changes something, optionally after asking, and then shows the new state.
function action(label, path, question, method = "POST") {
  const button = el("button", { type: "button" }, label);
  button.addEventListener("click", async () => {
    if (question && !confirm(question)) return;
    button.disabled = true;
    try {
      await api(path, method);
      await refresh();
    } catch (e) {
      showError(e);
    } finally {
      button.disabled = false;
    }
  });
  return button;
}

// Leaves the page alone if nothing changed, which keeps the keyboard focus and text selection.
function render(target, data, build) {
  const version = JSON.stringify(data);
  if (target.dataset.version === version) return;
  target.dataset.version = version;
  target.replaceChildren(...build());
}

// ---- Views. Each loads its data first and returns a function that shows it.

async function showJobs() {
  const query = new URLSearchParams({ limit: PAGE_SIZE });
  for (const name of ["status", "type", "queue"]) {
    const field = filters.elements[name];
    if (field.value && field.checkValidity()) query.set(name, field.value);
  }
  if (pages.at(-1)) query.set("before", pages.at(-1));
  const page = await api("/jobs?" + query);
  return () => render($("view"), ["jobs", page, pages.length], () => {
    const newer = el("button", { type: "button", disabled: pages.length === 1 }, "Newer");
    newer.addEventListener("click", () => { pages.pop(); refresh(); });
    const older = el("button", { type: "button", disabled: !page.nextBefore }, "Older");
    older.addEventListener("click", () => { pages.push(page.nextBefore); refresh(); });
    return [
      table([
        ["Job", job => jobLink(job.id)],
        ["Type", job => job.type],
        ["Queue", job => job.queue],
        ["Status", job => status(job.status)],
        ["Attempts", job => job.attempts + " of " + job.maxAttempts, "number"],
        ["Priority", job => job.priority, "number"],
        ["Run at", job => time(job.runAt)],
        ["", jobActions, "actions"],
      ], page.jobs, "No jobs match these filters."),
      el("div", { className: "pages" }, newer, older),
    ];
  });
}

function jobLink(id) {
  const link = el("button", { type: "button", className: "link", title: id }, id.slice(0, 8));
  link.addEventListener("click", async () => {
    selectedJob = id;
    await refresh();
    $("details").scrollIntoView({ block: "nearest" });
  });
  return link;
}

function jobActions(job) {
  if (job.status === "DEAD") return [action("Replay", "/jobs/" + job.id + "/replay")];
  if (job.status === "RUNNING" && job.cancelRequested) return ["Cancelling"];
  if (job.status === "PENDING" || job.status === "RUNNING") {
    return [action("Cancel", "/jobs/" + job.id + "/cancel", "Cancel this " + job.type + " job? It cannot be replayed afterwards.")];
  }
  return [];
}

async function showDetails() {
  const id = selectedJob;
  if (!id) return () => { $("details").hidden = true; };
  const [job, executions] = await Promise.all([api("/jobs/" + id), api("/jobs/" + id + "/executions")]);
  return () => {
    $("details").hidden = false;
    render($("details"), [job, executions], () => {
      const close = el("button", { type: "button" }, "Close");
      close.addEventListener("click", () => { selectedJob = null; refresh(); });
      return [
        el("div", { className: "bar" }, el("h2", {}, job.type + " job " + job.id),
          el("div", {}, ...jobActions(job), " ", close)),
        el("div", {}, status(job.status)),
        job.nextAttemptAt ? el("div", {}, "Next attempt: ", time(job.nextAttemptAt)) : null,
        el("div", {}, "Timeout per attempt: " + duration(job.timeoutSeconds)),
        job.idempotencyKey ? el("div", {}, "Idempotency key: " + job.idempotencyKey) : null,
        el("h3", {}, "Payload"),
        el("pre", {}, JSON.stringify(job.payload, null, 2)),
        el("h3", {}, "Runs"),
        table([
          ["Status", run => status(run.status)],
          ["Node", run => run.nodeId],
          ["Started", run => time(run.startedAt)],
          ["Duration", run => run.finishedAt ? duration((new Date(run.finishedAt) - new Date(run.startedAt)) / 1000) : "–", "number"],
          ["Error", run => run.error || "–", "long"],
        ], executions, "This job has not run yet."),
      ].filter(Boolean);
    });
  };
}

async function showSchedules() {
  const schedules = await api("/schedules");
  return () => render($("view"), ["schedules", schedules], () => [table([
    ["Name", schedule => schedule.name],
    ["Cron", schedule => schedule.cron],
    ["Time zone", schedule => schedule.timeZone],
    ["Job type", schedule => schedule.type],
    ["Queue", schedule => schedule.queue],
    ["Status", schedule => status(schedule.paused ? "PAUSED" : "ACTIVE")],
    ["Next run", schedule => schedule.paused ? "–" : time(schedule.nextRunAt)],
    ["", schedule => [
      schedule.paused
        ? action("Resume", "/schedules/" + schedule.id + "/resume")
        : action("Pause", "/schedules/" + schedule.id + "/pause"),
      action("Delete", "/schedules/" + schedule.id,
        "Delete the schedule " + schedule.name + "? Jobs it has already created are kept.", "DELETE"),
    ], "actions"],
  ], schedules, "There are no schedules.")]);
}

async function showQueues(stats) {
  const limits = await api("/limits");
  const limitOf = queue => limits.find(limit => limit.scope === "QUEUE" && limit.name === queue)?.maxRunning ?? "None";
  return () => render($("view"), ["queues", stats, limits], () => [
    el("h2", {}, "Queues"),
    table([
      ["Queue", queue => queue.queue],
      ["Due", queue => queue.due.toLocaleString(), "number"],
      ["Longest wait", queue => queue.due ? duration(queue.oldestDueSeconds) : "–", "number"],
      ["Scheduled", queue => queue.scheduled.toLocaleString(), "number"],
      ["Running", queue => queue.running.toLocaleString(), "number"],
      ["Limit", queue => limitOf(queue.queue), "number"],
    ], stats.queues, "No queue has unfinished jobs."),
    el("h3", {}, "Limits"),
    table([
      ["Applies to", limit => (limit.scope === "QUEUE" ? "Queue " : "Type ") + limit.name],
      ["Running", limit => limit.running, "number"],
      ["Limit", limit => limit.maxRunning, "number"],
    ], limits, "There are no concurrency limits."),
  ]);
}

async function showNodes(stats, nodes) {
  return () => render($("view"), ["nodes", nodes], () => [table([
    ["Node", node => node.id],
    ["Status", node => status(node.status)],
    ["Started", node => time(node.startedAt)],
    ["Last heartbeat", node => time(node.lastHeartbeatAt)],
    ["Stopped", node => time(node.stoppedAt)],
  ], nodes, "No nodes were seen in the last week.")]);
}

function showTiles(stats, nodes) {
  const sum = name => stats.queues.reduce((total, queue) => total + queue[name], 0).toLocaleString();
  const tiles = {
    "Due now": sum("due"),
    "Running": sum("running"),
    "Dead": stats.deadJobs.toLocaleString(),
    "Nodes alive": nodes.filter(node => node.status === "ALIVE").length.toLocaleString(),
  };
  render($("tiles"), tiles, () =>
    Object.entries(tiles).map(([name, value]) => el("div", {}, el("dt", {}, name), el("dd", {}, value))));
}

// ---- Page state

function currentView() {
  const name = location.hash.slice(1);
  return Object.hasOwn(VIEWS, name) ? name : "jobs";
}

function showError(error) {
  $("message").textContent = error.message;
  $("message").hidden = false;
}

async function refresh() {
  const number = ++refreshNumber;
  const view = currentView();
  if (view !== "jobs") selectedJob = null;
  try {
    const [stats, nodes] = await Promise.all([api("/stats"), api("/nodes")]);
    const show = await Promise.all([VIEWS[view](stats, nodes), showDetails()]);
    if (number !== refreshNumber) return; // A newer refresh has started meanwhile.
    for (const link of document.querySelectorAll("nav a")) {
      if (link.hash === "#" + view) link.setAttribute("aria-current", "page");
      else link.removeAttribute("aria-current");
    }
    filters.hidden = view !== "jobs";
    showTiles(stats, nodes);
    show.forEach(apply => apply());
    $("message").hidden = true;
    $("key-form").hidden = true;
    $("content").hidden = false;
    $("forget-key").hidden = !key;
  } catch (e) {
    if (number !== refreshNumber) return;
    if (e.status === 401) {
      askForKey(key ? "This API key is not valid." : null);
    } else if (e.status === 404 && selectedJob) {
      selectedJob = null;
      showError(e);
    } else {
      showError(e);
    }
  }
}

function askForKey(message) {
  key = null;
  sessionStorage.removeItem("apiKey");
  $("content").hidden = true;
  $("forget-key").hidden = true;
  $("message").hidden = !message;
  $("message").textContent = message || "";
  if ($("key-form").hidden) {
    $("key-form").hidden = false;
    $("key").focus();
  }
}

$("key-form").addEventListener("submit", event => {
  event.preventDefault();
  key = $("key").value.trim();
  $("key").value = "";
  sessionStorage.setItem("apiKey", key);
  refresh();
});
$("forget-key").addEventListener("click", () => askForKey(null));
filters.addEventListener("submit", event => event.preventDefault());
filters.addEventListener("change", () => { pages = [null]; refresh(); });
window.addEventListener("hashchange", () => { pages = [null]; refresh(); });
document.addEventListener("visibilitychange", () => { if (!document.hidden) refresh(); });
setInterval(() => { if (!document.hidden && $("key-form").hidden) refresh(); }, REFRESH_MS);
refresh();
