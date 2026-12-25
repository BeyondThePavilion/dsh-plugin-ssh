/**
 * The background-job mirror.
 *
 * This suite encodes a REAL provider behaviour that an idealised mock hides: the
 * live `ctx.subprocess` provider advances an internal cursor as its collected
 * stdout is consumed, so re-reading `collected.stdout.readFrom(0)` AFTER the
 * registry has pumped the job returns nothing. The first version of this plugin
 * read both streams post-hoc, and the Jobs panel showed stderr while stdout had
 * silently vanished. The mirror now streams `handle.stdout`/`handle.stderr` as
 * bytes arrive, which is immune to that bookkeeping.
 *
 * The mock below therefore models the DESTRUCTIVE reader for stdout and a stable
 * one for stderr, so a regression back to post-hoc reading fails here.
 */
import { EventEmitter } from "node:events";
import { startRemoteJob, pushChunk, readRing, RING_MAX_BYTES } from "../lib/job-runner.js";

let pass = 0, fail = 0;
const check = (n, c, x) => { if (c) { pass++; console.log("  ok  " + n); } else { fail++; console.log("FAIL  " + n + (x !== undefined ? " :: " + JSON.stringify(x) : "")); } };

/**
 * A fake job registry that drives a spec the way the real one does: it calls
 * `run(handle)`, awaits the returned `done` hook to settle the record, and can
 * invoke the returned `cancel` hook to request cancellation.
 */
function makeJobs() {
  const jobs = new Map();
  let seq = 0;
  return {
    jobs: {
      start(spec) {
        const id = `ssh-test-${++seq}`;
        let settle;
        const settled = new Promise((r) => { settle = r; });
        const view = { id, status: "running", label: spec.label, kind: spec.kind };
        const rec = { spec, view, settled };
        jobs.set(id, rec);
        const hooks = spec.run({
          id,
          append: () => {},
          updateProgress: (line) => { view.progress = line; },
        });
        rec.hooks = hooks;
        hooks.done.then((outcome) => {
          view.status = outcome?.status ?? "completed";
          view.detail = outcome?.detail;
          settle(outcome);
        });
        return id;
      },
      get(id) { return jobs.get(id)?.view; },
      kill(id) { const rec = jobs.get(id); rec.hooks?.cancel?.("test kill"); return "requested"; },
    },
    entry: (id) => jobs.get(id),
    /** Drain every declared source, as the registry does before settlement. */
    drain(id) {
      const rec = jobs.get(id);
      if (!rec) return "";
      let text = "";
      for (const src of rec.spec.output ?? []) text += src.read(0).text;
      return text;
    },
  };
}

/**
 * A subprocess handle whose stdout reader is destructive and stderr is stable.
 * `manual` keeps the child "alive" (its `done` unresolved) until the returned
 * release() is called, which is what a cancellation test needs.
 */
function makeSubprocess({ stdoutCode = 0, stderrText = "", stdoutText = "", manual = false } = {}) {
  const control = { release: null };
  return {
    control,
    spawn(spec) {
      const stdout = new EventEmitter();
      const stderr = new EventEmitter();
      selector: {
        stdout.setEncoding = () => {};
        stderr.setEncoding = () => {};
      }
      // Emit asynchronously so the caller has attached its listeners first.
      setImmediate(() => {
        if (stdoutText) stdout.emit("data", stdoutText);
        if (stderrText) stderr.emit("data", stderrText);
      });
      // Model the provider's destructive cursor: the first readFrom(0) yields
      // the bytes, later reads yield nothing (this is what broke the first draft).
      let stdoutConsumed = false;
      let release;
      const done = manual
        ? new Promise((r) => { release = r; })
        : Promise.resolve({ exitCode: stdoutCode, signal: null });
      control.release = () => release?.({ exitCode: stdoutCode, signal: null });
      return {
        stdout, stderr,
        done,
        terminate: () => {},
        collected: {
          stdout: { readFrom: () => { if (stdoutConsumed) return { text: "", nextOffset: 0, lossy: false }; stdoutConsumed = true; return { text: stdoutText, nextOffset: stdoutText.length, lossy: false }; } },
          stderr: { readFrom: () => ({ text: stderrText, nextOffset: stderrText.length, lossy: false }) },
        },
      };
    },
  };
}

const server = { id: "s1", host: "h", user: "u", port: 22, connectTimeoutMs: 5000, timeoutMs: 5000, maxOutputBytes: 65536 };

console.log("-- streaming survives a destructive collected-stdout cursor --");
{
  const { jobs, drain, entry } = makeJobs();
  const started = startRemoteJob({
    jobs, subprocess: makeSubprocess({ stdoutText: "OUT-A\nOUT-B\n", stderrText: "ERR-X\n", stdoutCode: 0 }),
    server, command: "echo hi", label: "L", owner: "sess", secret: undefined, env: undefined,
  });
  check("started", started.ok === true, started);
  check("returns a job id", typeof started.jobId === "string" && started.jobId.length > 0, started.jobId);
  await new Promise((r) => setTimeout(r, 30));
  const text = drain(started.jobId);
  check("stdout line A preserved", text.includes("OUT-A"), text);
  check("stdout line B preserved", text.includes("OUT-B"), text);
  check("stderr preserved", text.includes("ERR-X"), text);
  check("settled completed", entry(started.jobId).view.status === "completed", entry(started.jobId).view.status);
}

console.log("-- non-zero exit settles failed with the code --");
{
  const { jobs, drain, entry } = makeJobs();
  const started = startRemoteJob({
    jobs, subprocess: makeSubprocess({ stdoutText: "partial\n", stderrText: "boom\n", stdoutCode: 3 }),
    server, command: "exit 3", label: "L", owner: "sess", secret: undefined, env: undefined,
  });
  await new Promise((r) => setTimeout(r, 30));
  const view = entry(started.jobId).view;
  check("settled failed", view.status === "failed", view);
  check("detail names the exit code", /3/.test(String(view.detail)), view.detail);
  const text = drain(started.jobId);
  check("pre-failure stdout kept", text.includes("partial"), text);
}

console.log("-- cancellation settles killed and terminates the child --");
{
  const { jobs, entry, drain: drainOf } = makeJobs();
  let terminated = false;
  const sub = makeSubprocess({ stdoutText: "working\n", manual: true });
  const origSpawn = sub.spawn.bind(sub);
  sub.spawn = (spec) => {
    const h = origSpawn(spec);
    const t = h.terminate;
    h.terminate = () => { terminated = true; t(); };
    return h;
  };
  const started = startRemoteJob({ jobs, subprocess: sub, server, command: "sleep 999", label: "L", owner: "sess", secret: undefined, env: undefined });
  await new Promise((r) => setTimeout(r, 20));
  check("still running while the child is alive", entry(started.jobId).view.status === "running", entry(started.jobId).view);
  check("live output already visible before settlement", drainOf(started.jobId).includes("working"), drainOf(started.jobId));
  jobs.kill(started.jobId);
  await new Promise((r) => setTimeout(r, 40));
  check("settled killed, not failed", entry(started.jobId).view.status === "killed", entry(started.jobId).view);
  check("the SSH child was terminated", terminated === true);
  check("cancellation recorded in the output", /取消/.test(drainOf(started.jobId)), drainOf(started.jobId));
}

console.log("-- a settled job ignores a late producer outcome --");
{
  const { jobs, entry } = makeJobs();
  const sub = makeSubprocess({ stdoutText: "late\n", manual: true });
  const started = startRemoteJob({ jobs, subprocess: sub, server, command: "x", label: "L", owner: "sess", secret: undefined, env: undefined });
  await new Promise((r) => setTimeout(r, 20));
  jobs.kill(started.jobId);
  await new Promise((r) => setTimeout(r, 30));
  const firstStatus = entry(started.jobId).view.status;
  sub.control.release();
  await new Promise((r) => setTimeout(r, 30));
  check("first settlement wins (killed stays killed)", entry(started.jobId).view.status === firstStatus && firstStatus === "killed", entry(started.jobId).view);
}

console.log("-- ring byte accounting (unit) --");
{
  const row = { chunks: [], bytesTotal: 0, bytesStart: 0 };
  pushChunk(row, "abc");
  pushChunk(row, "中文");
  const r0 = readRing(row, 0);
  check("all bytes readable", r0.text === "abc中文", r0);
  check("nextOffset counts UTF-8 bytes", r0.nextOffset === 3 + 6, r0.nextOffset);
  check("not lossy from 0", r0.lossy === false);
  const r1 = readRing(row, 3);
  check("mid-ring read returns the tail only", r1.text === "中文", r1.text);
  for (let i = 0; i < 200; i += 1) pushChunk(row, "x".repeat(4096));
  check("ring bounded", row.bytesTotal - row.bytesStart <= RING_MAX_BYTES + 4096, row.bytesTotal - row.bytesStart);
  const r2 = readRing(row, 0);
  check("dropped head reads as lossy, not an error", r2.lossy === true, r2.lossy);
  check("tail still served", r2.text.length > 0 && r2.nextOffset === row.bytesTotal);
}

console.log(`\n${pass} passed, ${fail} failed`);
process.exit(fail === 0 ? 0 : 1);
