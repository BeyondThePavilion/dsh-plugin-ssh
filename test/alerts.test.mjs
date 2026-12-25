/**
 * Offline anomaly-alert tests for the detached-job mirror: log lines are scanned
 * as they arrive, one alert per kind, and the marker is visible in the ring.
 */

import { mirrorDetachedJob, scanAlerts } from "../lib/remote/detach.js";

let passed = 0;
let failed = 0;
const failures = [];

function check(name, condition, detail) {
  if (condition) {
    passed += 1;
    return;
  }
  failed += 1;
  failures.push(`${name}${detail === undefined ? "" : ` :: ${JSON.stringify(detail).slice(0, 700)}`}`);
  console.error(`✗ ${name}`, detail === undefined ? "" : detail);
}

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

class FakeRunner {
  constructor(chunks) {
    this.chunks = chunks;
    this.index = 0;
    this.statusCalls = 0;
    this.calls = [];
  }

  async callRaw(_server, request) {
    this.calls.push(request);
    if (request.op === "job.status") {
      this.statusCalls += 1;
      const finished = this.index >= this.chunks.length;
      return { ok: true, result: { state: finished ? "succeeded" : "running", rc: finished ? 0 : null, log_bytes: 0 } };
    }
    if (request.op === "job.log") {
      const text = this.chunks[this.index] ?? "";
      if (text.length > 0) this.index += 1;
      const offset = request.offset ?? 0;
      return {
        ok: true,
        result: {
          text,
          offset,
          next_offset: offset + text.length,
          eof: this.index >= this.chunks.length,
          state: "running"
        }
      };
    }
    return { ok: false, code: "REMOTE_UNSUPPORTED", message: request.op };
  }
}

function createJobs() {
  let seq = 0;
  const map = new Map();
  const api = {
    start(spec) {
      const id = `alert-job-${++seq}`;
      const handle = { id, updateProgress() {} };
      const piece = spec.run(handle);
      map.set(id, { id, spec, piece, done: piece.done });
      return id;
    },
    get(id) {
      const entry = map.get(id);
      return entry === undefined ? undefined : { status: "running" };
    }
  };
  return { api, map };
}

async function main() {
  /* split-line scanning ------------------------------------------------- */
  {
    const row = { alerts: [], alertSeen: new Map(), scanTail: "" };
    const seen = [];
    scanAlerts(row, "step 1 loss: na", (alert) => seen.push(alert));
    check("partial line is buffered", seen.length === 0 && row.scanTail.endsWith("na"), row.scanTail);
    scanAlerts(row, "n\n", (alert) => seen.push(alert));
    check("split line triggers alert", seen.length === 1 && seen[0].kind === "loss-nan", seen);
    scanAlerts(row, "loss: nan again\n", () => {});
    check("same kind counted once", row.alerts[0]?.count === 2, row.alerts);
  }

  /* mirror end-to-end --------------------------------------------------- */
  {
    const runner = new FakeRunner(["step 1 loss: 1.2\n", "step 2 loss: nan\n", "CUDA out of memory\n", "done\n"]);
    const jobs = createJobs();
    const alerts = [];
    let settled;
    const settledPromise = new Promise((resolve) => { settled = resolve; });
    const mirrored = mirrorDetachedJob({
      jobs: jobs.api,
      runner,
      server: { id: "s1", name: "S1" },
      secret: undefined,
      remoteJobId: "remote-1",
      command: "train",
      label: "train",
      owner: "sess",
      pollMs: 20,
      onAlert: (alert) => alerts.push(alert),
      onSettle: (result) => settled(result)
    });
    check("mirror started", mirrored.ok === true, mirrored);
    const result = await Promise.race([settledPromise, sleep(5000).then(() => ({ status: "timeout" }))]);
    check("job settled", result?.status === "completed", result);
    check("two alert kinds", alerts.length === 2 && alerts.some((a) => a.kind === "loss-nan") && alerts.some((a) => a.kind === "cuda-oom"), alerts);
    check("settle carries alerts", Array.isArray(result?.alerts) && result.alerts.length === 2, result?.alerts);
    const entry = jobs.map.get(mirrored.jobId);
    const output = entry.spec.output[0].read(0).text;
    check("ring has marker", output.includes("[alert] loss-nan") && output.includes("[alert] cuda-oom"), output);
  }

  /* metric lines through the mirror -------------------------------------- */
  {
    const chunks = [];
    for (let step = 0; step < 8; step += 1) chunks.push(`{"step": ${step}, "loss": 0.5}\n`);
    chunks.push('{"step": 8, "loss": 3.0}\n');
    const runner = new FakeRunner(chunks);
    const jobs = createJobs();
    const alerts = [];
    const snapshots = [];
    let settled;
    const settledPromise = new Promise((resolve) => { settled = resolve; });
    const mirrored = mirrorDetachedJob({
      jobs: jobs.api,
      runner,
      server: { id: "s1", name: "S1" },
      secret: undefined,
      remoteJobId: "remote-metrics",
      command: "train",
      label: "train",
      owner: "sess",
      pollMs: 20,
      onAlert: (alert) => alerts.push(alert),
      onMetrics: (snapshot) => snapshots.push(snapshot),
      onSettle: (result) => settled(result)
    });
    check("metrics mirror started", mirrored.ok === true, mirrored);
    const result = await Promise.race([settledPromise, sleep(5000).then(() => ({ status: "timeout" }))]);
    check("metric job settled", result?.status === "completed", result);
    check("a loss spike is raised while the job runs",
      alerts.some((alert) => alert.kind === "loss-spike"), alerts);
    check("the mirror publishes metric snapshots",
      snapshots.length > 0 && snapshots[snapshots.length - 1]?.step === 8, snapshots.slice(-1));
    check("settlement carries the newest metrics",
      result?.metrics?.step === 8 && result?.metrics?.values?.loss === 3, result?.metrics);
  }

  /* teardown vs an explicit kill ----------------------------------------- */
  {
    const runner = new FakeRunner(["running\n", "running\n", "running\n"]);
    const jobs = createJobs();
    let settled;
    const settledPromise = new Promise((resolve) => { settled = resolve; });
    const mirrored = mirrorDetachedJob({
      jobs: jobs.api,
      runner,
      server: { id: "s1", name: "S1" },
      secret: undefined,
      remoteJobId: "remote-teardown",
      command: "train",
      label: "train",
      owner: "sess",
      pollMs: 20,
      ownerIsLive: () => false,
      onSettle: (result) => settled(result)
    });
    check("teardown mirror started", mirrored.ok === true, mirrored);
    // Registry teardown cancels without a reason; that must never reach the host.
    jobs.map.get(mirrored.jobId).piece.cancel();
    const result = await Promise.race([settledPromise, sleep(1500).then(() => ({ status: "timeout" }))]);
    check("teardown settles as detached, not killed", result?.status === "detached" && result?.teardown === true, result);
    check("teardown never cancels the remote job",
      !runner.calls.some((call) => call.op === "job.cancel"), runner.calls);

    const runner2 = new FakeRunner(["running\n", "running\n", "running\n"]);
    const jobs2 = createJobs();
    let settled2;
    const settledPromise2 = new Promise((resolve) => { settled2 = resolve; });
    const mirrored2 = mirrorDetachedJob({
      jobs: jobs2.api,
      runner: runner2,
      server: { id: "s1", name: "S1" },
      secret: undefined,
      remoteJobId: "remote-kill",
      command: "train",
      label: "train",
      owner: "sess",
      pollMs: 20,
      ownerIsLive: () => true,
      onSettle: (result) => settled2(result)
    });
    check("live-owner mirror started", mirrored2.ok === true, mirrored2);
    jobs2.map.get(mirrored2.jobId).piece.cancel("ssh_job_kill");
    // A reason-less cancel must stay mirror-only even while the owner is alive:
    // that is exactly the DSH-exit shape.
    const runner3 = new FakeRunner(["running\n", "running\n", "running\n"]);
    const jobs3 = createJobs();
    const mirrored3 = mirrorDetachedJob({
      jobs: jobs3.api,
      runner: runner3,
      server: { id: "s1", name: "S1" },
      secret: undefined,
      remoteJobId: "remote-exit",
      command: "train",
      label: "train",
      owner: "sess",
      pollMs: 20,
      ownerIsLive: () => true,
      onSettle: () => {}
    });
    jobs3.map.get(mirrored3.jobId).piece.cancel();
    await sleep(600);
    check("a reason-less cancel never kills the remote job",
      !runner3.calls.some((call) => call.op === "job.cancel"), runner3.calls);
    await Promise.race([settledPromise2, sleep(2000)]);
    check("a live owner's cancel still forwards job.cancel",
      runner2.calls.some((call) => call.op === "job.cancel"), runner2.calls);
  }

  console.log(`\nalerts: ${passed} passed, ${failed} failed`);
  if (failed > 0) {
    console.error(failures.join("\n"));
    process.exitCode = 1;
  }
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
