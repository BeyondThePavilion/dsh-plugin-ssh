/**
 * Coordinator and submission tests (QUEUE-v3 P0-4).
 *
 * These drive the native job contract the way `dsh-jobs-local` does — `run()`
 * returns `{done, cancel}`, settlement resolves `done` — with a fake broker
 * that scripts `queue.wait` responses. The point is the wake contract: one
 * coordinator settles exactly once, after every member is terminal.
 */

import { gpuFromTool, phaseOf, resolveSubmittedTask, startCoordinator, submitTasks, taskSpec } from "../lib/remote/submission.js";

let passed = 0;
let failed = 0;
const failures = [];

function check(name, condition, detail) {
  if (condition) {
    passed += 1;
    return;
  }
  failed += 1;
  failures.push(`${name}${detail === undefined ? "" : ` :: ${JSON.stringify(detail).slice(0, 800)}`}`);
  console.error(`✗ ${name}`, detail === undefined ? "" : detail);
}

function makeJobs() {
  const jobs = new Map();
  let seq = 0;
  return {
    jobs: {
      start(spec) {
        const id = `ssh-coord-${++seq}`;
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
    entry: (id) => jobs.get(id),
    drain(id) {
      const rec = jobs.get(id);
      if (rec === undefined) return "";
      let text = "";
      for (const source of rec.spec.output ?? []) text += source.read(0).text;
      return text;
    }
  };
}

function task(id, state, extra = {}) {
  return { task_id: id, label: id, state, ...extra };
}

/** A broker whose wait responses come from a script; defaults to "running". */
function makeBroker({ finalTasks, terminalAfter = 1, cancelTasks = undefined, waitDelayMs = 10 } = {}) {
  const calls = [];
  let waits = 0;
  return {
    calls,
    async call(_server, op, payload) {
      calls.push({ op, payload });
      if (op === "queue.cancel") {
        return { ok: true, result: { task_id: payload.task_id, cancelled: true, was: "queued" } };
      }
      if (op === "queue.wait") {
        if (payload.hold_seconds === 2) {
          return { ok: true, result: { terminal: true, tasks: cancelTasks ?? finalTasks ?? [] } };
        }
        waits += 1;
        if (waits >= terminalAfter) {
          return { ok: true, result: { terminal: true, tasks: finalTasks ?? [] } };
        }
        await new Promise((resolvePromise) => setTimeout(resolvePromise, waitDelayMs));
        return {
          ok: true,
          result: { terminal: false, tasks: (finalTasks ?? []).map((row) => ({ ...row, state: "running" })) }
        };
      }
      return { ok: true, result: {} };
    }
  };
}

async function main() {
  /* gpuFromTool / taskSpec ------------------------------------------------ */
  {
    check("shared maps to allow", gpuFromTool({ mode: "shared", vram_mb: 8000 })?.mode === "allow");
    check("exclusive maps to deny", gpuFromTool({ mode: "exclusive", count: 2 })?.mode === "deny");
    check("shared without vram is rejected", typeof gpuFromTool({ mode: "shared" })?.error === "string");
    check("an unknown mode is rejected", typeof gpuFromTool({ mode: "maybe" })?.error === "string");
    const spec = taskSpec({ taskId: "t-1", command: "echo hi", label: "hi", gpu: { mode: "deny", count: 1 }, session: "s" });
    check("taskSpec uses the broker field names",
      spec.task_id === "t-1" && spec.cmd === "echo hi" && spec.gpus.mode === "deny" && spec.session === "s", spec);
    check("phaseOf reports settled and queued",
      phaseOf([task("a", "succeeded"), task("b", "failed")]) === "settled"
        && phaseOf([task("a", "queued")]) === "queued"
        && phaseOf([task("a", "running")]) === "running");
    const deduped = resolveSubmittedTask("proposed", {
      task_id: "original", state: "succeeded", deduped: true
    });
    check("a deduped submit resolves to the broker's original task_id",
      deduped.task_id === "original" && deduped.deduped === true, deduped);
    const fresh = resolveSubmittedTask("proposed", { state: "queued" });
    check("a result without task_id falls back to the proposed id",
      fresh.task_id === "proposed" && fresh.deduped === undefined, fresh);
  }

  /* submitTasks: all-or-nothing ------------------------------------------ */
  {
    const calls = [];
    const broker = {
      async call(_server, op, payload) {
        calls.push({ op, payload });
        if (payload.task_id === "t-b") return { ok: false, code: "QUEUE_FULL", message: "队列已满" };
        return { ok: true, result: { task_id: payload.task_id, state: "queued" } };
      }
    };
    const result = await submitTasks({
      broker,
      server: { id: "s1" },
      secret: undefined,
      tasks: [{ task_id: "t-a", cmd: "a" }, { task_id: "t-b", cmd: "b" }]
    });
    check("a partial submit fails", result.ok === false && result.code === "QUEUE_FULL", result);
    check("the accepted task is rolled back",
      calls.some((call) => call.op === "queue.cancel" && call.payload.task_id === "t-a"), calls);
  }

  /* batch success: one settle, one notice --------------------------------- */
  {
    const registry = makeJobs();
    const finalTasks = [task("t1", "succeeded", { rc: 0 }), task("t2", "succeeded", { rc: 0 })];
    const broker = makeBroker({ finalTasks });
    const settled = [];
    const started = startCoordinator({
      jobs: registry.jobs,
      broker,
      server: { id: "s1" },
      secret: undefined,
      taskIds: ["t1", "t2"],
      label: "batch",
      owner: "sess",
      onSettle: (result) => settled.push(result)
    });
    check("the coordinator registers", started.ok === true, started);
    const outcome = await registry.entry(started.jobId).settled;
    check("all-success settles completed", outcome.status === "completed", outcome);
    check("settlement fires exactly once", settled.length === 1, settled);
    const text = registry.drain(started.jobId);
    check("the ring reports submission and members", /已提交 2 个任务/.test(text) && /t1 · succeeded/.test(text), text);
    check("one long-poll was enough", broker.calls.filter((call) => call.op === "queue.wait").length === 1, broker.calls);
  }

  /* batch failure --------------------------------------------------------- */
  {
    const registry = makeJobs();
    const broker = makeBroker({
      finalTasks: [task("t1", "succeeded", { rc: 0 }), task("t2", "failed", { rc: 1 })]
    });
    const started = startCoordinator({
      jobs: registry.jobs, broker, server: { id: "s1" }, secret: undefined,
      taskIds: ["t1", "t2"], label: "batch", owner: "sess"
    });
    const outcome = await registry.entry(started.jobId).settled;
    check("a failed member fails the batch", outcome.status === "failed" && /失败 1/.test(outcome.detail), outcome);
  }

  /* explicit kill verifies instead of claiming success -------------------- */
  {
    const registry = makeJobs();
    const finalTasks = [task("t1", "running"), task("t2", "running")];
    const broker = makeBroker({
      finalTasks,
      terminalAfter: 99,
      cancelTasks: [task("t1", "cancelled", { rc: 143 }), task("t2", "cancelled", { rc: 143 })]
    });
    const started = startCoordinator({
      jobs: registry.jobs, broker, server: { id: "s1" }, secret: undefined,
      taskIds: ["t1", "t2"], label: "kill", owner: "sess"
    });
    registry.entry(started.jobId).hooks.cancel("ssh_job_kill");
    const outcome = await registry.entry(started.jobId).settled;
    check("kill settles killed after verification", outcome.status === "killed", outcome);
    check("kill cancels every member",
      broker.calls.filter((call) => call.op === "queue.cancel").length === 2, broker.calls);
    check("kill runs a verification wait",
      broker.calls.some((call) => call.op === "queue.wait" && call.payload.hold_seconds === 2), broker.calls);
  }

  /* teardown: detach keeps the remote work, attach cancels it ------------- */
  {
    const registry = makeJobs();
    const broker = makeBroker({ finalTasks: [task("t1", "running")], terminalAfter: 99 });
    const started = startCoordinator({
      jobs: registry.jobs, broker, server: { id: "s1" }, secret: undefined,
      taskIds: ["t1"], label: "teardown", owner: "sess", teardown: "detach"
    });
    registry.entry(started.jobId).hooks.cancel(undefined);
    const outcome = await registry.entry(started.jobId).settled;
    check("teardown settles as completed", outcome.status === "completed", outcome);
    check("detach never cancels the remote task",
      !broker.calls.some((call) => call.op === "queue.cancel"), broker.calls);
  }
  {
    const registry = makeJobs();
    const broker = makeBroker({ finalTasks: [task("t1", "running")], terminalAfter: 99 });
    const started = startCoordinator({
      jobs: registry.jobs, broker, server: { id: "s1" }, secret: undefined,
      taskIds: ["t1"], label: "attach", owner: "sess", teardown: "cancel"
    });
    registry.entry(started.jobId).hooks.cancel("owner disposed");
    const outcome = await registry.entry(started.jobId).settled;
    check("attach settles completed after cancelling", outcome.status === "completed", outcome);
    check("attach asks the broker to cancel",
      broker.calls.some((call) => call.op === "queue.cancel" && call.payload.task_id === "t1"), broker.calls);
  }

  /* keep_remote stops only the mirror ------------------------------------- */
  {
    const registry = makeJobs();
    const broker = makeBroker({ finalTasks: [task("t1", "running")], terminalAfter: 99 });
    const started = startCoordinator({
      jobs: registry.jobs, broker, server: { id: "s1" }, secret: undefined,
      taskIds: ["t1"], label: "keep", owner: "sess"
    });
    registry.entry(started.jobId).hooks.cancel("ssh_job_kill:keep_remote");
    const outcome = await registry.entry(started.jobId).settled;
    check("keep_remote settles completed", outcome.status === "completed", outcome);
    check("keep_remote never cancels", !broker.calls.some((call) => call.op === "queue.cancel"), broker.calls);
  }

  /* a deduped submit waits on the original broker task_id and settles ------ */
  {
    const registry = makeJobs();
    const broker = makeBroker({ finalTasks: [task("original", "succeeded", { rc: 0 })] });
    const started = startCoordinator({
      jobs: registry.jobs, broker, server: { id: "s1" }, secret: undefined,
      taskIds: ["original"], label: "deduped", owner: "sess"
    });
    const outcome = await registry.entry(started.jobId).settled;
    check("a deduped task settles once the original task is terminal",
      outcome.status === "completed", outcome);
    check("the deduped coordinator waits on the original id",
      broker.calls.some((call) => call.op === "queue.wait" && call.payload.task_ids?.includes("original")),
      broker.calls);
  }

  /* unknown task ids fail instead of wedging the coordinator -------------- */
  {
    const registry = makeJobs();
    let waited = 0;
    const broker = {
      async call(_server, op) {
        if (op !== "queue.wait") return { ok: true, result: {} };
        waited += 1;
        return { ok: true, result: { terminal: false, tasks: [] } };
      }
    };
    const started = startCoordinator({
      jobs: registry.jobs, broker, server: { id: "s1" }, secret: undefined,
      taskIds: ["t-missing"], label: "missing", owner: "sess"
    });
    const outcome = await registry.entry(started.jobId).settled;
    check("an unknown task id settles failed instead of looping",
      outcome.status === "failed" && /找不到任务/.test(outcome.detail ?? ""), outcome);
    check("the missing-task failure does not long-poll forever", waited === 1, { waited });
  }

  /* on_failure=stop cancels members that have not started ------------------ */
  {
    const registry = makeJobs();
    const calls = [];
    let round = 0;
    const broker = {
      async call(_server, op, payload) {
        calls.push({ op, payload });
        if (op === "queue.cancel") return { ok: true, result: { task_id: payload.task_id, cancelled: true } };
        if (op === "queue.wait") {
          round += 1;
          if (round === 1) {
            return {
              ok: true,
              result: {
                terminal: false,
                tasks: [task("t1", "failed"), task("t2", "queued"), task("t3", "running")]
              }
            };
          }
          return { ok: true, result: { terminal: true, tasks: [task("t1", "failed"), task("t2", "cancelled"), task("t3", "succeeded")] } };
        }
        return { ok: true, result: {} };
      }
    };
    const started = startCoordinator({
      jobs: registry.jobs, broker, server: { id: "s1" }, secret: undefined,
      taskIds: ["t1", "t2", "t3"], label: "stop", owner: "sess", onFailure: "stop"
    });
    const outcome = await registry.entry(started.jobId).settled;
    check("stop-on-failure settles failed", outcome.status === "failed", outcome);
    check("only the queued member is cancelled",
      calls.some((call) => call.op === "queue.cancel" && call.payload.task_id === "t2")
        && !calls.some((call) => call.op === "queue.cancel" && call.payload.task_id === "t3"),
      calls);
  }

  /* gpuFromTool placement passthrough / validation ------------------------- */
  {
    const gpu = gpuFromTool({ mode: "shared", vram_mb: 4096, placement: "busy_first" });
    check("gpuFromTool passes a valid shared placement", gpu?.placement === "busy_first", gpu);
    check("gpuFromTool rejects an unknown placement",
      typeof gpuFromTool({ mode: "shared", vram_mb: 4096, placement: "pack" })?.error === "string");
    check("gpuFromTool omits placement when unset",
      gpuFromTool({ mode: "exclusive" })?.placement === undefined);
  }

  /* explicit cancel frees the session slot synchronously ------------------- */
  {
    const registry = makeJobs();
    const finalTasks = [task("t1", "running")];
    const broker = makeBroker({
      finalTasks,
      terminalAfter: 99,
      cancelTasks: [task("t1", "cancelled", { rc: 143 })]
    });
    const cancelRequested = [];
    const started = startCoordinator({
      jobs: registry.jobs, broker, server: { id: "s1" }, secret: undefined,
      taskIds: ["t1"], label: "cancel-slot", owner: "sess",
      onCancelRequested: (info) => cancelRequested.push(info)
    });
    const before = cancelRequested.length;
    registry.entry(started.jobId).hooks.cancel("ssh_job_kill");
    check("explicit cancel fires onCancelRequested synchronously, before verify finishes",
      before === 0 && cancelRequested.length === 1 && cancelRequested[0].keepRemote !== true,
      cancelRequested);
    await registry.entry(started.jobId).settled;
    check("onCancelRequested still fires only once", cancelRequested.length === 1, cancelRequested);
    const cancelRequested2 = [];
    const started2 = startCoordinator({
      jobs: registry.jobs, broker, server: { id: "s1" }, secret: undefined,
      taskIds: ["t1"], label: "teardown-slot", owner: "sess",
      onCancelRequested: (info) => cancelRequested2.push(info)
    });
    registry.entry(started2.jobId).hooks.cancel("owner disposed");
    check("teardown does not fire onCancelRequested", cancelRequested2.length === 0, cancelRequested2);
    const cancelRequested3 = [];
    const started3 = startCoordinator({
      jobs: registry.jobs, broker, server: { id: "s1" }, secret: undefined,
      taskIds: ["t1"], label: "keep-slot", owner: "sess",
      onCancelRequested: (info) => cancelRequested3.push(info)
    });
    registry.entry(started3.jobId).hooks.cancel("ssh_job_kill:keep_remote");
    check("keep_remote frees the slot too", cancelRequested3.length === 1 && cancelRequested3[0].keepRemote === true, cancelRequested3);
  }

  /* queue progress + remote log pump -------------------------------------- */
  {
    const registry = makeJobs();
    let logPolls = 0;
    let round = 0;
    const broker = {
      async call(_server, op, payload) {
        if (op === "queue.wait") {
          round += 1;
          if (round === 1) {
            return {
              ok: true,
              result: {
                terminal: false,
                tasks: [
                  task("t1", "queued", { position: 3, reason: "共享需要 1 张剩余显存 ≥ 8192MB 的卡，现在只有 0 张。" }),
                  task("t2", "running", { label: "train-b" })
                ]
              }
            };
          }
          return { ok: true, result: { terminal: true, tasks: [task("t1", "succeeded", { rc: 0 }), task("t2", "succeeded", { rc: 0 })] } };
        }
        if (op === "queue.log") {
          logPolls += 1;
          if (payload.task_id === "t1") return { ok: true, result: { text: "", next_offset: 0, total_bytes: 0, state: "queued" } };
          if (payload.offset === 0) return { ok: true, result: { text: "step 1 loss 0.5\n", next_offset: 16, total_bytes: 16, state: "running" } };
          return { ok: true, result: { text: "step 2 loss 0.4\n", next_offset: 32, total_bytes: 32, state: "succeeded", rc: 0 } };
        }
        return { ok: true, result: {} };
      }
    };
    const progressSeen = [];
    const started = startCoordinator({
      jobs: {
        start(spec) {
          // capture updateProgress through a wrapper on the handle
          const origRun = spec.run;
          spec.run = (handle) => origRun({
            ...handle,
            updateProgress: (line) => { progressSeen.push(line); handle.updateProgress(line); }
          });
          return registry.jobs.start(spec);
        }
      },
      broker, server: { id: "s1" }, secret: undefined,
      taskIds: ["t1", "t2"], label: "logs", owner: "sess"
    });
    const outcome = await registry.entry(started.jobId).settled;
    check("the coordinator still settles once", outcome.status === "completed", outcome);
    const text = registry.drain(started.jobId);
    check("remote task log lines are pumped into the coordinator output", text.includes("step 1 loss 0.5") && text.includes("step 2 loss 0.4"), text);
    check("queue position and wait reason are surfaced in progress",
      progressSeen.some((line) => /排队第 3 位/.test(line) && /剩余显存/.test(line)), progressSeen);
    check("log polling used queue.log with advancing offsets",
      logPolls >= 3 && broker.calls === undefined, logPolls);
  }

  console.log(`\nsubmission: ${passed} passed, ${failed} failed`);
  if (failed > 0) {
    console.error(failures.join("\n"));
    process.exitCode = 1;
  }
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
