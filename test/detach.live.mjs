/**
 * Live G3 smoke: detached jobs must outlive the SSH connection that started
 * them, stream their log through the mirror, and be cancellable remotely.
 *
 *   DSH_SSH_LIVE=1 DSH_SSH_LIVE_SERVERS='[...]' node test/detach.live.mjs
 */

import { registerRemoteTools } from "../lib/remote/tools.js";
import { launchDetachedJob, mirrorDetachedJob } from "../lib/remote/detach.js";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createLocalSubprocess, createToolkit } from "./support/toolkit.mjs";

import { servers } from "./support/live-servers.mjs";

// Keep live tests from writing bindings/cache into the real profile state.
const liveHome = mkdtempSync(join(tmpdir(), "dsh-live-"));
process.env.DSH_HOME = liveHome;
const subprocess = createLocalSubprocess();
const { ctx } = createToolkit({ subprocess });
const config = { servers, useControlMaster: false, commandTimeoutMs: 60000 };
const runtime = registerRemoteTools({
  ctx,
  config,
  findServer: (key) => servers.find((server) => server.id === key || server.name === key),
  resolveSecret: async () => ({ secret: undefined }),
  serversNow: () => servers,
  log: ctx.logger
});

let passed = 0;
let failed = 0;

function check(name, condition, detail) {
  if (condition) {
    passed += 1;
    console.log(`  ✓ ${name}`);
    return;
  }
  failed += 1;
  console.error(`  ✗ ${name}`, detail === undefined ? "" : JSON.stringify(detail).slice(0, 900));
}

/** The subset of ctx.jobs this test needs, with a stable done handle. */
function createJobs() {
  let sequence = 0;
  const map = new Map();
  const api = {
    start(spec) {
      const id = `fake-${++sequence}`;
      const handle = { id, updateProgress() {} };
      const piece = spec.run(handle);
      const entry = { id, spec, piece, status: "running", detail: undefined, done: piece.done };
      map.set(id, entry);
      piece.done.then((value) => {
        entry.status = value?.status ?? "unknown";
        entry.detail = value?.detail;
      });
      return id;
    },
    get(id) {
      const entry = map.get(id);
      return entry === undefined ? undefined : { status: entry.status, detail: entry.detail };
    },
    kill(id, _owner, reason) {
      const entry = map.get(id);
      if (entry === undefined) return "unknown";
      entry.piece.cancel(reason);
      return "requested";
    }
  };
  return { api, map };
}

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const watchdog = setTimeout(() => { console.error("WATCHDOG: detach live test exceeded 45s"); process.exit(4); }, 45000);

for (const server of servers) {
  console.error(`\n=== ${server.id} ===`);
  const ensured = await runtime.runner.ensure(server, { secret: undefined });
  check("runner ready", ensured.ok === true, ensured);
  if (ensured.ok !== true) continue;

  /* 1. completion + streamed output ---------------------------------- */
  {
    const jobs = createJobs();
    const command = "for i in 1 2 3; do echo step-$i; sleep 0.4; done";
    const launched = await launchDetachedJob({
      runner: runtime.runner, server, secret: undefined, command, label: "count-to-three"
    });
    check("job launched", launched.ok === true, launched);
    if (launched.ok !== true) continue;
    const mirrored = mirrorDetachedJob({
      jobs: jobs.api, runner: runtime.runner, server, secret: undefined,
      remoteJobId: launched.remoteJobId, command, label: "count-to-three", owner: "live", pollMs: 300
    });
    check("job mirrored", mirrored.ok === true, mirrored);
    const entry = jobs.map.get(mirrored.jobId);
    const result = await Promise.race([entry.done, sleep(30000).then(() => ({ status: "timeout" }))]);
    check("job completed", result?.status === "completed", result);
    const output = entry.spec.output[0].read(0).text;
    check("job output streamed", /step-1[\s\S]*step-2[\s\S]*step-3/.test(output), output);
  }

  /* 1b. metrics from a real log --------------------------------------- */
  {
    const jobs = createJobs();
    const command = `for i in 0 1 2 3 4 5 6 7; do echo '{"step": '$i', "loss": 0.5}'; sleep 0.2; done; echo '{"step": 8, "loss": 3.0}'`;
    const launched = await launchDetachedJob({
      runner: runtime.runner, server, secret: undefined, command, label: "metric-spike"
    });
    check("metric job launched", launched.ok === true, launched);
    if (launched.ok === true) {
      const alerts = [];
      const snapshots = [];
      let settle;
      const settled = new Promise((resolve) => { settle = resolve; });
      const mirrored = mirrorDetachedJob({
        jobs: jobs.api, runner: runtime.runner, server, secret: undefined,
        remoteJobId: launched.remoteJobId, command, label: "metric-spike", owner: "live", pollMs: 200,
        onAlert: (alert) => alerts.push(alert),
        onMetrics: (snapshot) => snapshots.push(snapshot),
        onSettle: (result) => settle(result)
      });
      check("metric job mirrored", mirrored.ok === true, mirrored);
      const result = await Promise.race([settled, sleep(40000).then(() => ({ status: "timeout" }))]);
      check("metric job completed", result?.status === "completed", result);
      check("a loss spike is detected on the real log",
        alerts.some((alert) => alert.kind === "loss-spike"), alerts);
      check("the mirror publishes the newest step",
        snapshots.length > 0 && snapshots[snapshots.length - 1]?.step === 8, snapshots.slice(-1));
      check("settlement carries the metrics",
        result?.metrics?.step === 8 && result?.metrics?.values?.loss === 3, result?.metrics);
    }
  }

  /* 2. cancel --------------------------------------------------------- */
  {
    const jobs = createJobs();
    const command = "sleep 30";
    const launched = await launchDetachedJob({
      runner: runtime.runner, server, secret: undefined, command, label: "sleepy"
    });
    if (launched.ok !== true) {
      check("cancel job launched", false, launched);
      continue;
    }
    const mirrored = mirrorDetachedJob({
      jobs: jobs.api, runner: runtime.runner, server, secret: undefined,
      remoteJobId: launched.remoteJobId, command, label: "sleepy", owner: "live", pollMs: 300
    });
    const entry = jobs.map.get(mirrored.jobId);
    await sleep(800);
    jobs.api.kill(mirrored.jobId, "live", "test");
    const result = await Promise.race([entry.done, sleep(30000).then(() => ({ status: "timeout" }))]);
    check("cancel settles as killed", result?.status === "killed", result);
    const remote = await runtime.runner.callRaw(server, { op: "job.status", job_id: launched.remoteJobId }, { secret: undefined });
    check("remote job cancelled", remote.ok === true && remote.result?.state === "cancelled", remote);
  }

  /* 3. detachment across connections ---------------------------------- */
  {
    const jobs = createJobs();
    const command = "sleep 4";
    const launched = await launchDetachedJob({
      runner: runtime.runner, server, secret: undefined, command, label: "survive"
    });
    // The launch ssh process has already exited; this is a brand-new
    // connection asking about the same job.
    const status = await runtime.runner.callRaw(server, { op: "job.status", job_id: launched.remoteJobId }, { secret: undefined });
    check("job survives its launching connection", status.ok === true && status.result?.state === "running", status);
    const cancelled = await runtime.runner.callRaw(server, { op: "job.cancel", job_id: launched.remoteJobId }, { secret: undefined });
    check("cancel on new connection", cancelled.ok === true, cancelled);
    await sleep(1500);
    const after = await runtime.runner.callRaw(server, { op: "job.status", job_id: launched.remoteJobId }, { secret: undefined });
    check("job reaches cancelled state", after.ok === true && after.result?.state === "cancelled", after);
    void jobs;
  }
}

clearTimeout(watchdog);
console.log(`\ndetach live: ${passed} passed, ${failed} failed`);
process.exitCode = failed > 0 ? 1 : 0;
rmSync(liveHome, { recursive: true, force: true });
