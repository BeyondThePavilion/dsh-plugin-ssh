import { servers as liveServers } from "./support/live-servers.mjs";
/**
 * Live tool-layer test for the queue-backed tools (opt-in).
 *
 * It calls the plugin's own `apply()` with a minimal host harness and a real
 * system-ssh subprocess, then drives `ssh_exec_bg`/`ssh_batch`/`ssh_job_status`/
 * `ssh_job_log`/`ssh_job_kill`/`ssh_queue` exactly as the agent would.
 *
 *   node test/queue.live.mjs
 *
 * Uses the first configured live server. Creates real tasks on that host and removes their
 * job/queue artifacts at the end; the broker stays running (that is the point).
 */

import { spawn } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const here = fileURLToPath(new URL(".", import.meta.url));
const serverId = liveServers[0].id;
const sleep = (ms) => new Promise((resolvePromise) => setTimeout(resolvePromise, ms));

let passed = 0;
let failed = 0;
const failures = [];
function check(name, condition, detail) {
  if (condition) {
    passed += 1;
    console.log(`  ok  ${name}`);
    return;
  }
  failed += 1;
  failures.push(`${name}${detail === undefined ? "" : ` :: ${JSON.stringify(detail).slice(0, 700)}`}`);
  console.log(`FAIL  ${name}`, detail === undefined ? "" : JSON.stringify(detail).slice(0, 700));
}

function createSubprocess() {
  const max = (value, fallback) => Math.max(4096, Number(value ?? fallback));
  return {
    spawn({ argv, cwd, stdio = {}, env, signal }) {
      const child = spawn(argv[0], argv.slice(1), { cwd, env: env ?? process.env, stdio: ["pipe", "pipe", "pipe"] });
      const outCap = max(stdio.stdout?.maxBytes, 262144);
      const errCap = max(stdio.stderr?.maxBytes, 65536);
      let stdout = "";
      let stderr = "";
      child.stdout.on("data", (chunk) => {
        if (Buffer.byteLength(stdout) + chunk.length <= outCap) stdout += chunk.toString("utf8");
      });
      child.stderr.on("data", (chunk) => {
        if (Buffer.byteLength(stderr) + chunk.length <= errCap) stderr += chunk.toString("utf8");
      });
      if (stdio.stdin === "ignore") child.stdin.end();
      else if (stdio.stdin !== null && typeof stdio.stdin === "object" && typeof stdio.stdin.data === "string") {
        child.stdin.end(stdio.stdin.data);
      }
      if (signal !== undefined) {
        const kill = () => { try { child.kill("SIGTERM"); } catch { /* gone */ } };
        if (signal.aborted) kill();
        else signal.addEventListener("abort", kill, { once: true });
      }
      return {
        stdout: child.stdout,
        stderr: child.stderr,
        stdin: child.stdin,
        done: new Promise((resolvePromise) => child.on("close", (code, sig) => resolvePromise({ exitCode: code, signal: sig }))),
        terminate: () => { try { child.kill("SIGTERM"); } catch { /* gone */ } },
        collected: {
          stdout: { readFrom: () => ({ text: stdout, lossy: false }) },
          stderr: { readFrom: () => ({ text: stderr, lossy: false }) }
        }
      };
    }
  };
}

function createJobs() {
  const jobs = new Map();
  let seq = 0;
  return {
    jobs: {
      start(spec) {
        const id = `live-${++seq}`;
        let settle;
        const settled = new Promise((resolvePromise) => { settle = resolvePromise; });
        const view = { id, status: "running", label: spec.label, kind: spec.kind };
        const rec = { spec, view, settled };
        jobs.set(id, rec);
        const hooks = spec.run({
          id,
          append: () => {},
          updateProgress: (line) => { view.progress = line; }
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
      kill(id, _owner, reason) { jobs.get(id)?.hooks?.cancel?.(reason); return "requested"; }
    },
    drain(id) {
      const rec = jobs.get(id);
      if (rec === undefined) return "";
      let text = "";
      for (const source of rec.spec.output ?? []) text += source.read(1e9).text;
      return text;
    }
  };
}

async function main() {
  const home = mkdtempSync(join(tmpdir(), "dsh-queue-live-"));
  const previousHome = process.env.DSH_HOME;
  process.env.DSH_HOME = home;
  const { Config, apply } = await import("../lib/index.js");
  const toolDefs = new Map();
  const registry = createJobs();
  const sessionId = "sess-live-queue";
  const agent = { id: sessionId, session: { id: sessionId } };
  const ctx = {
    logger: { info: () => {}, warn: () => {}, error: () => {} },
    tools: { register: (tool) => { if (typeof tool?.name === "string") toolDefs.set(tool.name, tool); } },
    timer: { timeout: (fn, ms) => setTimeout(fn, ms), interval: () => 0 },
    effect: (fn) => { try { fn(); } catch { /* no-op */ } return () => {}; },
    credentials: { resolve: async () => undefined, describe: async () => ({ configured: false }), set: async () => {} },
    get(name) {
      if (name === "subprocess") return createSubprocess();
      if (name === "jobs") return registry.jobs;
      if (name === "agents") {
        const known = new Set([sessionId, "live-s1", "live-s2"]);
        return { get: (id) => (known.has(id) ? { id, session: { id } } : undefined) };
      }
      return undefined;
    }
  };
  apply(ctx, Config({
    servers: [liveServers[0]],
    useControlMaster: true,
    pollIntervalSeconds: 5
  }));
  await sleep(300);

  const device = { agent };
  const call = async (name, args) => {
    const def = toolDefs.get(name);
    if (def === undefined) throw new Error(`tool not registered: ${name}`);
    return def.execute(args, device);
  };
  const callAs = async (id, name, args) => {
    const def = toolDefs.get(name);
    if (def === undefined) throw new Error(`tool not registered: ${name}`);
    return def.execute(args, { agent: { id, session: { id } } });
  };
  const taskIds = [];
  const waitSettled = async (jobId, timeoutMs = 40000) => {
    const deadline = Date.now() + timeoutMs;
    let last;
    while (Date.now() < deadline) {
      last = await call("ssh_job_status", {});
      const row = (last.jobs ?? []).find((entry) => entry.job_id === jobId);
      if (row !== undefined && row.phase === "settled") return row;
      if (row !== undefined && row.tasks !== undefined) {
        for (const task of row.tasks) if (!taskIds.includes(task.task_id)) taskIds.push(task.task_id);
      }
      await sleep(500);
    }
    return last;
  };

  try {
    const queue = await call("ssh_queue", { server: serverId, op: "status" });
    check("ssh_queue reports policy and counts",
      queue.ok === true && typeof queue.policy === "object" && typeof queue.queue?.pending === "number", queue);

    const single = await call("ssh_exec_bg", {
      server: serverId,
      command: "echo live-tool-ok; sleep 0.5",
      label: "tool-live"
    });
    check("ssh_exec_bg submits and returns a coordinator",
      single.ok === true && typeof single.job_id === "string" && typeof single.task_id === "string", single);
    check("ssh_exec_bg tells the agent to end the turn", /结束本回合/.test(single.note ?? ""), single.note);
    taskIds.push(single.task_id);

    const settled = await waitSettled(single.job_id);
    check("the submission reaches settled", settled?.phase === "settled", settled);

    const log = await call("ssh_job_log", { job_id: single.job_id, offset: 0 });
    check("ssh_job_log reads the remote log",
      log.ok === true && String(log.text).includes("live-tool-ok") && log.total_bytes > 0, log);

    const batch = await call("ssh_batch", {
      server: serverId,
      label: "tool-live-batch",
      members: [
        { command: "echo batch-a; sleep 0.3", label: "a" },
        { command: "echo batch-b; sleep 0.3", label: "b" }
      ]
    });
    check("ssh_batch submits one coordinator with members",
      batch.ok === true && batch.members?.length === 2 && batch.members.every((row) => typeof row.task_id === "string"), batch);
    for (const row of batch.members ?? []) taskIds.push(row.task_id);
    const batchSettled = await waitSettled(batch.job_id);
    check("the batch settles after all members", batchSettled?.phase === "settled", batchSettled);
    const memberLog = await call("ssh_job_log", { job_id: batch.job_id, member: "1" });
    check("a batch member log is addressable", memberLog.ok === true && String(memberLog.text).includes("batch-b"), memberLog);

    const queued = await call("ssh_exec_bg", {
      server: serverId,
      command: "nvidia-smi",
      label: "tool-live-queued",
      gpu: { mode: "shared", vram_mb: 999999 }
    });
    check("an impossible GPU request queues", queued.ok === true && queued.phase === "queued", queued);
    taskIds.push(queued.task_id);
    const killed = await call("ssh_job_kill", { job_id: queued.job_id });
    check("ssh_job_kill removes the queued task",
      killed.ok === true && (killed.cancelled ?? []).length > 0, killed);
    const afterKill = await waitSettled(queued.job_id, 15000);
    check("the killed submission settles", afterKill?.phase === "settled", afterKill);
    /* attach: owner disposal cancels the remote task --------------------- */
    {
      const attach = await call("ssh_exec_bg", {
        server: serverId,
        command: "sleep 30; echo attach-should-not-finish",
        label: "attach-teardown",
        mode: "attach"
      });
      check("an attach submission runs", attach.ok === true && attach.phase === "running", attach);
      taskIds.push(attach.task_id);
      // Simulate owner/session disposal: the registry cancels with a teardown
      // reason, which for mode=attach must cancel the remote task.
      registry.jobs.kill(attach.job_id, sessionId, "owner disposed");
      let lastLog;
      let cancelled = false;
      for (let attempt = 0; attempt < 40; attempt += 1) {
        lastLog = await call("ssh_job_log", { job_id: attach.job_id, offset: 0 });
        if (lastLog.ok === true && lastLog.state === "cancelled") {
          cancelled = true;
          break;
        }
        await sleep(500);
      }
      check("attach teardown cancels the remote task", cancelled, lastLog);
    }

    /* two sessions share one server-side limit ---------------------------- */
    {
      await call("ssh_queue", { server: serverId, op: "set_policy", policy: { max_cards: 1 } });
      const first = await callAs("live-s1", "ssh_exec_bg", {
        server: serverId,
        command: "sleep 12; echo lock-a",
        label: "lock-a",
        gpu: { mode: "exclusive", count: 1 }
      });
      const second = await callAs("live-s2", "ssh_exec_bg", {
        server: serverId,
        command: "sleep 3; echo lock-b",
        label: "lock-b",
        gpu: { mode: "exclusive", count: 1 }
      });
      check("session 1 takes the only allowed card", first.ok === true && first.phase === "running", first);
      check("session 2 queues behind the same limit",
        second.ok === true && second.phase === "queued" && Number.isInteger(second.position), second);
      taskIds.push(first.task_id, second.task_id);

      const deadline = Date.now() + 60000;
      let secondRow;
      while (Date.now() < deadline) {
        const status = await callAs("live-s2", "ssh_job_status", {});
        secondRow = (status.jobs ?? []).find((row) => row.job_id === second.job_id);
        if (secondRow !== undefined && secondRow.phase === "settled") break;
        await sleep(1000);
      }
      check("the queued session eventually settles", secondRow?.phase === "settled", secondRow);
      const log = await callAs("live-s2", "ssh_job_log", { job_id: second.job_id, offset: 0 });
      check("the queued session ran after the first released the card",
        log.ok === true && String(log.text).includes("lock-b"), log);
      await call("ssh_queue", { server: serverId, op: "set_policy", policy: { max_cards: 0 } });
    }

  } finally {
    // Remove the test tasks' artifacts; the broker itself stays up.
    if (taskIds.length > 0) {
      const jobs = taskIds.map((id) => `$HOME/.dsh/remote/state/jobs/${id}`).join(" ");
      const records = taskIds
        .map((id) => `$HOME/.dsh/remote/queue/pending/${id}.json $HOME/.dsh/remote/queue/running/${id}.json $HOME/.dsh/remote/queue/done/${id}.json`)
        .join(" ");
      const cleaned = await call("ssh_run", { server: serverId, command: `rm -rf ${jobs}; rm -f ${records}; echo cleaned` });
      if (cleaned.ok !== true || !String(cleaned.stdout ?? "").includes("cleaned")) {
        console.error("cleanup failed:", JSON.stringify(cleaned).slice(0, 800));
      }
    }
    if (previousHome === undefined) delete process.env.DSH_HOME;
    else process.env.DSH_HOME = previousHome;
    rmSync(home, { recursive: true, force: true });
  }

  console.log(`\nqueue live: ${passed} passed, ${failed} failed`);
  if (failed > 0) console.error(failures.join("\n"));
  // The harness keeps a persistent shell and timers alive; a live test must
  // terminate the process explicitly or it waits on those handles forever.
  process.exit(failed > 0 ? 1 : 0);
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
