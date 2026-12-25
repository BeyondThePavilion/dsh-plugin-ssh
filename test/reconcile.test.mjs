/**
 * Offline contract test for restart reconciliation: ledger → remote status →
 * settled record or re-attached mirror, never touching a server without records.
 */

import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { appendJob, readServerJobs, findJobRecord } from "../lib/remote/job-ledger.js";
import { reconcileRemoteJobs } from "../lib/remote/reconcile.js";
import { deliverPendingJobNotices, pendingJobNotices } from "../lib/remote/notice.js";
import { LocalState } from "../lib/remote/state.js";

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
  constructor(states) {
    this.states = states;
    this.calls = [];
  }

  async hello() {
    return { ok: true, hello: { runner: "1.0.0", protocol: 1 } };
  }

  async callRaw(_server, request) {
    this.calls.push(request);
    if (request.op === "job.status") {
      const entry = this.states[request.job_id];
      if (entry === undefined) return { ok: false, code: "REMOTE_NOT_FOUND", message: "missing" };
      return { ok: true, result: { job_id: request.job_id, state: entry.state, rc: entry.rc ?? null, log_bytes: 20 } };
    }
    if (request.op === "job.log") {
      return { ok: true, result: { job_id: request.job_id, text: "output\n", offset: 0, next_offset: 7, eof: true, state: "succeeded" } };
    }
    return { ok: false, code: "REMOTE_UNSUPPORTED", message: request.op };
  }
}

function createJobs() {
  let seq = 0;
  const map = new Map();
  const api = {
    start(spec) {
      const id = `mirror-${++seq}`;
      const handle = { id, updateProgress() {} };
      const piece = spec.run(handle);
      map.set(id, { id, spec, piece, done: piece.done, status: "running" });
      piece.done.then((value) => {
        const entry = map.get(id);
        entry.status = value?.status;
        entry.detail = value?.detail;
      });
      return id;
    },
    get(id) {
      const entry = map.get(id);
      return entry === undefined ? undefined : { status: entry.status, detail: entry.detail };
    }
  };
  return { api, map };
}

async function main() {
  const root = mkdtempSync(join(tmpdir(), "dsh-reconcile-"));
  const state = new LocalState(root);
  try {
    const created = new Date().toISOString();
    // A server that must NOT be dialed: no ledger records.
    appendJob(state, "s1", {
      job_id: "j-live", remote_job_id: "r-live", server_id: "s1", session: "sess-live",
      label: "live", command: "sleep 9", state: "started", created,
      gpu: { mode: "exclusive", cards: [{ index: 0, uuid: "GPU-0aaaa", name: "RTX", total_mb: 24576 }], vram_mb: 0 }
    });
    appendJob(state, "s1", { job_id: "j-offline", remote_job_id: "r-offline", server_id: "s1", session: "sess-gone", label: "offline", command: "sleep 9", state: "started", created });
    appendJob(state, "s1", { job_id: "j-done", remote_job_id: "r-done", server_id: "s1", session: "sess-live", label: "done", command: "echo hi", state: "started", created });
    // Finished while DSH was down, owned by a session that is not open yet.
    appendJob(state, "s1", { job_id: "j-away", remote_job_id: "r-away", server_id: "s1", session: "sess-away", label: "away-run", command: "train.py", state: "started", created });

    const runner = new FakeRunner({
      "r-live": { state: "running" },
      "r-offline": { state: "running" },
      "r-done": { state: "succeeded", rc: 0 },
      "r-away": { state: "succeeded", rc: 0, log_bytes: 40 }
    });
    runner.callRaw = ((original) => async (server, request) => {
      if (request.op === "job.log" && request.job_id === "r-away") {
        return { ok: true, result: { job_id: request.job_id, text: "epoch 3 loss nan\n", offset: 0, next_offset: 40, eof: true, state: "succeeded" } };
      }
      if (request.op === "job.status" && request.job_id === "r-live") {
        // First observation running; the re-attached mirror then sees success.
        const count = (runner.livePolls = (runner.livePolls ?? 0) + 1);
        if (count > 1) runner.states["r-live"] = { state: "succeeded", rc: 0 };
      }
      return original.call(runner, server, request);
    })(runner.callRaw);

    const jobs = createJobs();
    const rowSessions = new Map();
    const inbox = [];
    const liveAgent = { id: "sess-live", inject: (message) => inbox.push(message) };
    const agents = { get: (id) => (id === "sess-live" ? liveAgent : undefined) };
    const servers = [{ id: "s1", name: "S1", host: "h", user: "u", port: 22, auth: "agent" }];

    const attached = [];
    const summary = await reconcileRemoteJobs({
      state,
      runner,
      gpuAttach: (jobId, record) => attached.push({ jobId, gpu: record?.gpu?.mode ?? null }),
      findServer: (id) => servers.find((server) => server.id === id),
      resolveSecret: async () => ({ secret: undefined }),
      jobs: jobs.api,
      agents,
      rowSessions,
      pollMs: 50,
      log: { info() {} }
    });

    check("summary", summary.servers === 1 && summary.settled === 2 && summary.mirrored === 1 && summary.skipped === 1, summary);
    check("only recorded jobs are queried", runner.calls.every((call) => ["r-live", "r-offline", "r-done", "r-away"].includes(call.job_id)), runner.calls);
    check("mirror registered for live owner", rowSessions.size === 1, [...rowSessions.values()]);
    const row = [...rowSessions.values()][0];
    check("mirror row", row.sessionId === "sess-live" && row.recovered === true && row.remoteJobId === "r-live", row);

    const merged = readServerJobs(state, "s1");
    const liveRecord = merged.find((record) => record.job_id === "j-live");
    const offlineRecord = merged.find((record) => record.job_id === "j-offline");
    const doneRecord = merged.find((record) => record.job_id === "j-done");
    check(
      "live job recorded from its remote state",
      liveRecord?.recovered === true && ["running-observed", "settled"].includes(liveRecord?.state),
      liveRecord
    );
    check("offline owner skipped honestly", offlineRecord?.state === "running-observed" && String(offlineRecord?.note).includes("不在线"), offlineRecord);
    check("terminal job settled", doneRecord?.state === "settled" && doneRecord?.result === "completed" && doneRecord?.rc === 0, doneRecord);
    check("findJobRecord works", findJobRecord(state, "j-done")?.remote_job_id === "r-done", findJobRecord(state, "j-done"));
    check("reconcile re-attaches the reservation for a re-mirrored job",
      attached.some((row) => row.jobId === "j-live" && row.gpu === "exclusive"), attached);

    /* offline result delivery -------------------------------------------- */
    check("a job settled while its owner was offline is announced to a live owner", summary.notified === 1 && inbox.length === 1, { notified: summary.notified, inbox: inbox.length });
    const notice = inbox[0];
    check("the notice is a producer-owned notice message", notice?.role === "user" && notice?.source?.kind === "ssh" && notice?.source?.form === "notice", notice);
    check("the notice names the finished job", String(notice?.content?.[0]?.text ?? "").includes("j-done") && String(notice?.source?.summary ?? "").includes("done"), notice?.source);
    check("an announced job is marked, so it is not repeated",
      readServerJobs(state, "s1").find((row) => row.job_id === "j-done")?.notified === true, readServerJobs(state, "s1").find((row) => row.job_id === "j-done"));

    const awayPending = pendingJobNotices(state, "sess-away");
    check("the closed session's result waits in the ledger", awayPending.length === 1 && awayPending[0].record.alerts?.length === 1, awayPending);
    check("settled alerts are scanned from the log tail", awayPending[0]?.record.alerts?.[0]?.kind === "loss-nan", awayPending[0]?.record.alerts);

    const awayInbox = [];
    const awayAgent = { id: "sess-away", inject: (message) => awayInbox.push(message) };
    const delivered = deliverPendingJobNotices({ state, sessionId: "sess-away", agent: awayAgent, log: { info() {} } });
    check("opening the session delivers its pending result once", delivered === 1 && awayInbox.length === 1, { delivered, inbox: awayInbox.length });
    check("the delivered text carries the alert", String(awayInbox[0]?.content?.[0]?.text ?? "").includes("loss-nan"), awayInbox[0]);
    check("a second delivery is silent", deliverPendingJobNotices({ state, sessionId: "sess-away", agent: awayAgent }) === 0 && awayInbox.length === 1, awayInbox.length);

    // The re-attached mirror should settle and write a settled ledger row.
    await sleep(400);
    const afterMirror = readServerJobs(state, "s1").find((record) => record.job_id === "j-live");
    check("mirror settle updates ledger", afterMirror?.state === "settled" && afterMirror?.result === "completed", afterMirror);
    check("no server without records", summary.servers === 1, summary);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }

  console.log(`\nreconcile: ${passed} passed, ${failed} failed`);
  if (failed > 0) {
    console.error(failures.join("\n"));
    process.exitCode = 1;
  }
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
