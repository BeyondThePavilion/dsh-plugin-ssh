/**
 * Queue placeholders in the native job panel.
 *
 * A queued GPU request is not a running job, so the panel row must say what is
 * true — "排队第 N 位" — and end cleanly when the request is dispatched,
 * explicitly cancelled, or when DSH exits (the queue itself persists).
 */

import { QueuePlaceholders } from "../lib/queue-jobs.js";

let passed = 0;
let failed = 0;
const failures = [];

function check(name, condition, detail) {
  if (condition) {
    passed += 1;
    return;
  }
  failed += 1;
  failures.push(`${name}${detail === undefined ? "" : ` :: ${JSON.stringify(detail).slice(0, 600)}`}`);
  console.error(`✗ ${name}`, detail === undefined ? "" : detail);
}

function fakeJobs() {
  const spec = { specs: [], progress: [], handles: new Map(), seq: 0 };
  spec.api = {
    start(jobSpec) {
      const id = `ssh-queue-${(spec.seq += 1)}`;
      spec.specs.push(jobSpec);
      const handle = { updateProgress: (line) => spec.progress.push(line) };
      spec.handles.set(id, jobSpec.run(handle));
      return id;
    }
  };
  return spec;
}

/* registration ---------------------------------------------------------- */
{
  const jobs = fakeJobs();
  const cancels = [];
  const manager = new QueuePlaceholders({
    getJobs: () => jobs.api,
    onCancel: (id, reason) => cancels.push({ id, reason })
  });
  const record = { id: "gq-1", label: "train-a" };
  const row = manager.open({ sessionId: "s1", record, position: 2, reason: "独占需要 1 张完全空闲的卡" });
  check("a queued request registers a panel row", typeof row?.jobId === "string" && jobs.specs.length === 1, { row, jobs: jobs.specs });
  check("the row says it is queued, not that it runs", /排队/.test(jobs.specs[0].label), jobs.specs[0].label);
  check("its progress line carries position and reason",
    jobs.progress[0]?.includes("第 2 位") && jobs.progress[0]?.includes("完全空闲"), jobs.progress);
  check("the row is owned by the submitting session", jobs.specs[0].owner === "s1", jobs.specs[0].owner);
  const again = manager.open({ sessionId: "s1", record, position: 3, reason: "again" });
  check("opening the same request twice reuses the row", again === row && jobs.specs.length === 1, { again, count: jobs.specs.length });
}

/* dispatch -------------------------------------------------------------- */
{
  const jobs = fakeJobs();
  const manager = new QueuePlaceholders({ getJobs: () => jobs.api });
  const row = manager.open({ sessionId: "s1", record: { id: "gq-2", label: "b" }, position: 1, reason: "wait" });
  manager.dispatched("gq-2", "ssh-real");
  const outcome = await jobs.handles.get(row.jobId).done;
  check("dispatch settles the placeholder as completed and links the real job",
    outcome.status === "completed" && outcome.result.includes("ssh-real"), outcome);
  check("the dispatched row is forgotten", manager.has("gq-2") === false);
}

/* explicit cancel ------------------------------------------------------- */
{
  const jobs = fakeJobs();
  const cancels = [];
  const manager = new QueuePlaceholders({ getJobs: () => jobs.api, onCancel: (id, reason) => cancels.push({ id, reason }) });
  const row = manager.open({ sessionId: "s1", record: { id: "gq-3", label: "c" }, position: 1, reason: "wait" });
  jobs.handles.get(row.jobId).cancel("cancelled by the user");
  const outcome = await jobs.handles.get(row.jobId).done;
  check("an explicit cancel removes the queued request", cancels.length === 1 && cancels[0].id === "gq-3", cancels);
  check("the placeholder settles as killed", outcome.status === "killed", outcome);
}

/* teardown -------------------------------------------------------------- */
{
  const jobs = fakeJobs();
  const cancels = [];
  const manager = new QueuePlaceholders({ getJobs: () => jobs.api, onCancel: (id) => cancels.push(id) });
  const row = manager.open({ sessionId: "s1", record: { id: "gq-4", label: "d" }, position: 1, reason: "wait" });
  jobs.handles.get(row.jobId).cancel("owner disposed");
  const outcome = await jobs.handles.get(row.jobId).done;
  check("teardown ends the row without cancelling the queued request",
    cancels.length === 0 && outcome.status === "completed" && outcome.result === "queued-persisted", { cancels, outcome });
}

/* no jobs service ------------------------------------------------------- */
{
  const manager = new QueuePlaceholders({ getJobs: () => undefined });
  const row = manager.open({ sessionId: "s1", record: { id: "gq-5", label: "e" }, position: 1, reason: "wait" });
  check("without a job controller nothing is registered", row === undefined);
}

console.log(`\nqueue-jobs: ${passed} passed, ${failed} failed`);
if (failed > 0) {
  console.error(failures.join("\n"));
  process.exitCode = 1;
}
