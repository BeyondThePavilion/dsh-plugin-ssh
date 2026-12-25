/**
 * Submission and coordination for broker-backed remote tasks (QUEUE-v3 P0-4).
 *
 * One user submission becomes exactly one native background job (the
 * coordinator). The coordinator long-polls the server queue and settles once,
 * after every member is terminal, so the owner gets exactly one completion
 * notice — the whole point of the queue's batch semantics.
 *
 * The coordinator never owns the truth: tasks live in the broker's
 * pending/running/done buckets, and their logs live in the remote job
 * directories. Losing the mirror loses neither.
 */

import { pushChunk, readRing } from "../job-runner.js";

const TEARDOWN_REASON = /teardown|dispos|shutdown|shutting|session archived/i;
const WAIT_HOLD_SECONDS = 60;
const WAIT_TIMEOUT_MS = 90_000;
const CANCEL_VERIFY_MS = 12_000;
const RETRY_MS = 3000;
const TERMINAL_STATES = new Set(["succeeded", "failed", "cancelled"]);

const sleep = (ms) => new Promise((resolvePromise) => setTimeout(resolvePromise, ms));

/**
 * Map a tool `gpu` object onto the broker's task request.
 * Returns `undefined` for no GPU request, or `{error}` for invalid input.
 */
export function gpuFromTool(raw) {
  if (raw === undefined || raw === null) return undefined;
  if (typeof raw !== "object") return { error: "gpu 必须是对象。" };
  const mode = raw.mode === "shared" ? "allow" : raw.mode === "exclusive" ? "deny" : undefined;
  if (mode === undefined) return { error: "gpu.mode 只能是 shared 或 exclusive。" };
  const count = Math.max(1, Math.min(64, Math.floor(Number(raw.count ?? 1) || 1)));
  const vram = Math.max(0, Math.floor(Number(raw.vram_mb ?? 0) || 0));
  if (mode === "allow" && vram <= 0) {
    return { error: "共享模式必须给 gpu.vram_mb（预计显存 MB），否则服务器无法判断能不能放进去。" };
  }
  const preferred = Array.isArray(raw.cards) && raw.cards.length > 0
    ? raw.cards.map((value) => Number(value)).filter((value) => Number.isFinite(value))
    : undefined;
  const placement = raw.placement === "own_first" || raw.placement === "busy_first" || raw.placement === "spread"
    ? raw.placement
    : undefined;
  if (raw.placement !== undefined && placement === undefined) {
    return { error: "gpu.placement 只能是 own_first / busy_first / spread。" };
  }
  return {
    mode,
    count,
    vram_mb: vram,
    ...(preferred === undefined ? {} : { cards: preferred }),
    ...(placement === undefined ? {} : { placement })
  };
}

/**
 * Normalize one `queue.submit` result to the task that actually exists on the
 * server.
 *
 * A duplicate single submission inside the dedupe window is answered with the
 * ORIGINAL task record (`deduped: true`) whose task_id differs from the id we
 * proposed. The coordinator must wait on that authoritative id; waiting on the
 * locally proposed id would never settle because the server never stored it.
 */
export function resolveSubmittedTask(requestedTaskId, result) {
  const row = result !== null && typeof result === "object" ? result : {};
  const taskId = typeof row.task_id === "string" && row.task_id.length > 0
    ? row.task_id
    : requestedTaskId;
  return {
    ...row,
    task_id: taskId,
    ...(row.deduped === true ? { deduped: true } : {})
  };
}

/** One broker `queue.submit` payload. */
export function taskSpec({ taskId, command, cwd, env, conda, label, gpu, provenance, batchId, session }) {
  const spec = { task_id: taskId, cmd: command, label, session };
  if (typeof cwd === "string" && cwd.length > 0) spec.cwd = cwd;
  if (env !== undefined && env !== null) spec.env = env;
  if (typeof conda === "string" && conda.length > 0) spec.conda = conda;
  if (gpu !== undefined) spec.gpus = gpu;
  if (typeof batchId === "string" && batchId.length > 0) spec.batch_id = batchId;
  if (provenance !== undefined) spec.provenance = provenance;
  return spec;
}

/**
 * Submit every task or none. A partial failure rolls the accepted ones back,
 * so the caller never has to reason about a half-created batch.
 */
export async function submitTasks({ broker, server, secret, tasks, timeoutMs = 90_000 }) {
  const submitted = [];
  for (const task of tasks) {
    const response = await broker.call(server, "queue.submit", task, { secret, timeoutMs });
    if (response.ok !== true) {
      for (const row of submitted) {
        try {
          await broker.call(server, "queue.cancel", { task_id: row.task_id }, { secret, timeoutMs: 20_000 });
        } catch { /* rollback is best effort */ }
      }
      return {
        ok: false,
        code: response.code ?? "QUEUE_SUBMIT_FAILED",
        message: response.message ?? "提交到服务器队列失败。",
        submitted: submitted.length
      };
    }
    submitted.push(resolveSubmittedTask(task.task_id, response.result));
  }
  return { ok: true, tasks: submitted };
}

export function summarizeTasks(tasks) {
  const rows = Array.isArray(tasks) ? tasks.filter((row) => row !== null && row !== undefined) : [];
  const states = rows.map((row) => String(row.state ?? ""));
  const succeeded = states.filter((state) => state === "succeeded").length;
  const failed = states.filter((state) => state === "failed").length;
  const cancelled = states.filter((state) => state === "cancelled").length;
  const detail = `${rows.length} 个任务：成功 ${succeeded}，失败 ${failed}，取消 ${cancelled}`;
  if (failed > 0) return { status: "failed", detail };
  if (succeeded === 0 && cancelled > 0) return { status: "killed", detail };
  if (cancelled > 0) return { status: "killed", detail };
  return { status: "completed", detail };
}

/**
 * Register the single native job that mirrors one submission (one task or a
 * whole batch). It settles exactly once, after every member is terminal.
 *
 * `onCancelRequested(info)` fires SYNCHRONOUSLY when an explicit cancellation
 * (a non-teardown reason) reaches the producer. The caller can release its
 * per-session concurrency slot right there, instead of waiting for the
 * coordinator's cancel→verify→finish path (which may take up to
 * CANCEL_VERIFY_MS while the remote side settles). The remote cancel itself is
 * still issued and verified; the slot is local admission, not truth.
 *
 * @returns {{ok:true, jobId:string} | {ok:false, code:string, message:string}}
 */
export function startCoordinator({
  jobs,
  broker,
  server,
  secret,
  taskIds,
  label,
  owner,
  batchId,
  teardown = "detach",
  onFailure = "continue",
  ownerIsLive,
  onSettle,
  onCancelRequested,
  onCancelAudit,
  log
}) {
  if (jobs === undefined || typeof jobs.start !== "function") {
    return { ok: false, code: "jobs_unavailable", message: "本会话没有 job 控制器，无法协调任务。" };
  }
  if (!Array.isArray(taskIds) || taskIds.length === 0) {
    return { ok: false, code: "invalid_rule", message: "协调任务需要至少一个 task_id。" };
  }
  const row = {
    chunks: [],
    bytesTotal: 0,
    bytesStart: 0,
    pendingTerminal: undefined,
    settled: false,
    lastStates: new Map(),
    stopRequested: false,
    logOffsets: new Map(),
    logUnavailable: new Set()
  };
  const LOG_CHUNK = 128 * 1024;

  /**
   * Copy each non-terminal member's NEW remote log bytes into the native job
   * ring. The coordinator's output is what the task panel and the model's
   * `job_output` read; without this the expanded row only carried status lines
   * ("submitted", "running", "succeeded") and never the training output.
   */
  const pumpLogs = async (tasks) => {
    for (const task of tasks) {
      const taskId = String(task.task_id ?? "");
      if (taskId.length === 0 || row.logUnavailable.has(taskId)) continue;
      const state = String(task.state ?? "");
      // Once a job is terminal its log is read once more by the settle path;
      // while pending there is no log yet.
      if (state === "queued") continue;
      const offset = row.logOffsets.get(taskId) ?? 0;
      const response = await broker
        .call(server, "queue.log", { task_id: taskId, offset, max_bytes: LOG_CHUNK }, { secret, timeoutMs: 30_000 })
        .catch(() => undefined);
      if (response?.ok !== true) {
        if (response?.code === "REMOTE_NOT_FOUND" || response?.code === "BROKER_UNSUPPORTED") {
          row.logUnavailable.add(taskId);
        }
        continue;
      }
      const result = response.result ?? {};
      if (typeof result.text === "string" && result.text.length > 0) {
        const prefix = taskIds.length > 1 ? `[${task.label ?? taskId}] ` : "";
        pushChunk(row, prefix.length > 0 ? result.text.split("\n").map((line) => `${prefix}${line}`).join("\n") : result.text, "stdout");
      }
      if (typeof result.next_offset === "number" && Number.isFinite(result.next_offset)) {
        row.logOffsets.set(taskId, Math.max(offset, result.next_offset));
      }
    }
  };
  const startedAt = Date.now();

  const jobId = jobs.start({
    kind: "ssh",
    label: `SSH ${server.id} · ${label}`,
    owner,
    output: [{
      read(fromByte) {
        if (row.pendingTerminal !== undefined) {
          pushChunk(row, row.pendingTerminal);
          row.pendingTerminal = undefined;
        }
        return readRing(row, fromByte);
      }
    }],
    run: (handle) => {
      let finished = false;
      let decide;
      const done = new Promise((resolvePromise) => { decide = resolvePromise; });

      const finish = (status, detail, extra = {}) => {
        if (finished) return;
        finished = true;
        row.settled = true;
        const seconds = ((Date.now() - startedAt) / 1000).toFixed(1);
        row.pendingTerminal = `\n[ssh] ${detail}（${seconds}s）\n`;
        try { handle.updateProgress(detail); } catch { /* settled */ }
        try {
          onSettle?.({ status, detail, taskIds, batchId, seconds, ...extra });
        } catch { /* the ledger must not break settlement */ }
        decide({ status, detail });
      };

      const cancelTasks = async (ids) => {
        const results = [];
        for (const taskId of ids) {
          const response = await broker
            .call(server, "queue.cancel", { task_id: taskId }, { secret, timeoutMs: 30_000 })
            .catch((error) => ({ ok: false, message: String(error?.message ?? error) }));
          results.push({
            task_id: taskId,
            ...(response.ok === true ? response.result : { error: response.message ?? response.code })
          });
        }
        return results;
      };

      const verify = async (deadline) => {
        let latest = [];
        while (Date.now() < deadline) {
          const waited = await broker
            .call(server, "queue.wait", { task_ids: taskIds, hold_seconds: 2 }, { secret, timeoutMs: 30_000 })
            .catch(() => undefined);
          if (waited?.ok === true) {
            latest = waited.result?.tasks ?? [];
            if (waited.result?.terminal === true) return { terminal: true, tasks: latest };
          }
          await sleep(300);
        }
        return { terminal: false, tasks: latest };
      };

      pushChunk(row, `\n[ssh] 已提交 ${taskIds.length} 个任务（${label}）\n`);

      const loop = async () => {
        while (!finished) {
          const waited = await broker
            .call(server, "queue.wait", {
              task_ids: taskIds,
              hold_seconds: WAIT_HOLD_SECONDS,
              // Stream live output: the server returns early when a member's
              // state or log_bytes changes, instead of holding us for the
              // whole 60 s and showing nothing until the next poll.
              wake_on_growth: true
            }, { secret, timeoutMs: WAIT_TIMEOUT_MS })
            .catch((error) => ({ ok: false, code: "BROKER_CALL_FAILED", message: String(error?.message ?? error) }));
          if (waited.ok !== true) {
            if (waited.code === "BROKER_UNAVAILABLE" || waited.code === "REMOTE_OFFLINE") {
              finish("failed", `无法读取任务状态：${waited.message ?? waited.code}`);
              break;
            }
            try { handle.updateProgress(`broker 暂时不可用，重试中：${waited.message ?? waited.code}`); } catch { /* settled */ }
            await sleep(RETRY_MS);
            continue;
          }
          const tasks = waited.result?.tasks ?? [];
          // queue.wait silently skips task_ids the server does not know. If any
          // expected member is absent, it can never become terminal, so waiting
          // on it would wedge the coordinator forever (e.g. a stale id from a
          // deduped submit or a task pruned remotely). Fail honestly instead.
          const present = new Set(tasks.map((task) => String(task.task_id ?? "")));
          const missing = taskIds.filter((taskId) => !present.has(String(taskId)));
          if (missing.length > 0) {
            finish("failed", `服务器队列中找不到任务 ${missing.join(", ")}（可能已过期、被清理，或提交没有生效）`);
            break;
          }
          // Emit state changes FIRST, even on an early output-only wake.
          for (const task of tasks) {
            const state = String(task.state ?? "unknown");
            if (row.lastStates.get(task.task_id) === state) continue;
            row.lastStates.set(task.task_id, state);
            const rc = task.rc === null || task.rc === undefined ? "" : ` · rc=${task.rc}`;
            pushChunk(row, `- ${task.label ?? task.task_id} · ${state}${rc}\n`);
          }
          if (waited.result?.grew === true) {
            // Early wake purely for new output: pump it and go back to waiting
            // with a tiny pause so a chatty job cannot spin the loop.
            await pumpLogs(tasks).catch(() => {});
            const waitingRow = tasks.find((task) => String(task.state ?? "") === "queued");
            if (waitingRow === undefined) {
              const doneNow = tasks.filter((task) => TERMINAL_STATES.has(String(task.state))).length;
              try { handle.updateProgress(`${doneNow}/${tasks.length || taskIds.length} 完成`); } catch { /* settled */ }
            }
            await sleep(300);
            continue;
          }
          await pumpLogs(tasks).catch(() => { /* the mirror must never block settlement */ });
          const doneCount = tasks.filter((task) => TERMINAL_STATES.has(String(task.state))).length;
          const waiting = tasks.find((task) => String(task.state ?? "") === "queued");
          const progress = waiting === undefined
            ? `${doneCount}/${tasks.length || taskIds.length} 完成`
            : `排队第 ${waiting.position ?? "?"} 位 · ${String(waiting.reason ?? "等待分配显卡").slice(0, 120)}`
              + (doneCount > 0 ? ` · ${doneCount}/${tasks.length || taskIds.length} 完成` : "");
          try { handle.updateProgress(progress); } catch { /* settled */ }

          if (waited.result?.terminal === true) {
            // One last pump after the terminal state so the last log lines land
            // in the ring before settlement.
            await pumpLogs(tasks).catch(() => {});
            const outcome = summarizeTasks(tasks);
            finish(outcome.status, outcome.detail, { tasks });
            break;
          }

          if (onFailure === "stop" && !row.stopRequested) {
            const failed = tasks.filter((task) => String(task.state) === "failed");
            if (failed.length > 0) {
              row.stopRequested = true;
              const queued = tasks.filter((task) => String(task.state) === "queued").map((task) => task.task_id);
              if (queued.length > 0) {
                pushChunk(row, `\n[ssh] 有成员失败，正在取消 ${queued.length} 个尚未启动的成员\n`);
                void cancelTasks(queued);
              }
            }
          }
        }
      };

      loop().catch((error) => finish("failed", `协调失败：${String(error?.message ?? error)}`));

      return {
        done,
        cancel: (reason) => {
          if (finished) return;
          const explicit = typeof reason === "string" && reason.trim().length > 0;
          const teardownToken = explicit && TEARDOWN_REASON.test(reason);
          const ownerGone = typeof ownerIsLive === "function" && ownerIsLive() === false;
          const isTeardown = !explicit || teardownToken || ownerGone;
          const keepRemote = typeof reason === "string" && /keep_remote/i.test(reason);
          try {
            onCancelAudit?.({ reason: reason ?? null, teardown: isTeardown, keepRemote });
          } catch { /* audit only */ }

          if (isTeardown) {
            if (teardown === "cancel") {
              // attach semantics: stop the work when the owning session ends.
              void cancelTasks(taskIds);
              finish("completed", "会话结束，已请求取消远端任务", { teardown: true });
            } else {
              finish("completed", "镜像已停止，远端任务继续（重启后可续管）", { teardown: true });
            }
            return;
          }
          if (keepRemote) {
            try {
              onCancelRequested?.({ reason, keepRemote: true });
            } catch { /* slot bookkeeping must not break cancel */ }
            finish("completed", "已停止镜像，远端任务继续运行", { keepRemote: true });
            return;
          }
          // Explicit kill: cancel, then verify rather than claiming success.
          try {
            onCancelRequested?.({ reason, keepRemote });
          } catch { /* slot bookkeeping must not break cancellation */ }
          void (async () => {
            const cancelled = await cancelTasks(taskIds);
            const verified = await verify(Date.now() + CANCEL_VERIFY_MS);
            const outcome = summarizeTasks(verified.tasks.length > 0 ? verified.tasks : cancelled);
            const suffix = verified.terminal ? "，已确认终态" : "（未在时限内确认终态，稍后用 ssh_job_status 复核）";
            finish(outcome.status === "completed" ? "killed" : outcome.status, `已请求取消${suffix}`, {
              tasks: verified.tasks,
              cancel: cancelled,
              verified: verified.terminal
            });
          })();
        }
      };
    }
  });

  log?.info?.(`ssh: coordinator ${jobId} started for ${taskIds.length} task(s) on ${server.id}`);
  return { ok: true, jobId };
}

/** Compact phase for the tool projection: queued / running / settled. */
export function phaseOf(tasks) {
  const rows = Array.isArray(tasks) ? tasks : [];
  if (rows.length === 0) return "unknown";
  const states = rows.map((row) => String(row.state ?? ""));
  if (states.every((state) => TERMINAL_STATES.has(state))) return "settled";
  if (states.some((state) => state === "running")) return "running";
  return "queued";
}
