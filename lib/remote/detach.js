/**
 * Detached remote jobs, mirrored into the native DSH job registry.
 *
 * The truth is on the remote host: `~/.dsh/remote/state/jobs/<id>/{pid,rc,log}`.
 * `ctx.jobs` is only a mirror: it gives the Jobs panel a row, live output and a
 * cancel path, and it wakes the owning session on settle. Killing the mirror
 * (DSH exit, fiber teardown) never kills the remote job — that is the point.
 */

import { pushChunk, readRing } from "../job-runner.js";
import { newOpId } from "./protocol.js";
import { MetricTracker } from "./metrics.js";

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

export const DEFAULT_POLL_MS = 2000;

/** Training-log anomalies worth surfacing while a job is still running. */
export const ALERT_PATTERNS = [
  { kind: "cuda-oom", re: /cuda(?: error:)? out of memory|out of memory \(oom\)|cuda_error_out_of_memory/i },
  { kind: "loss-nan", re: /\b(?:loss|train_loss|val_loss|ppl|perplexity)\b[^\d\n]{0,24}(?:nan|inf)\b/i },
  { kind: "cuda-error", re: /cuda error|nccl error|device-side assert|illegal memory access/i },
  { kind: "oom-killed", re: /killed process|out of memory: kill|oom-killer/i },
  { kind: "crash", re: /segmentation fault|core dumped|traceback \(most recent call last\)/i }
];

const ALERT_LINE_MAX = 300;
const ALERT_MAX = 20;

/**
 * Record one alert kind for a job: first sighting notifies, later sightings
 * only raise its count, so a repeated bad step cannot flood the ledger.
 */
function recordAlert(row, kind, line, onAlert) {
  const existing = row.alertSeen.get(kind);
  if (existing !== undefined) {
    existing.count += 1;
    return existing;
  }
  const entry = { kind, line: String(line).slice(0, ALERT_LINE_MAX), at: new Date().toISOString(), count: 1 };
  row.alertSeen.set(kind, entry);
  if (row.alerts.length < ALERT_MAX) row.alerts.push(entry);
  try {
    onAlert?.(entry);
  } catch { /* alert reporting must not break the mirror */ }
  try {
    pushChunk(row, `\n[alert] ${kind}: ${entry.line}\n`);
  } catch { /* ring not initialized (unit call) */ }
  return entry;
}

/**
 * Scan newly polled log text for anomalies. One entry per kind (with a count),
 * never more than ALERT_MAX per job, and a visible `[alert]` line in the ring.
 *
 * Text patterns catch prose; the metric tracker catches what prose cannot — a
 * loss that is finite but four times the recent baseline.
 */
export function scanAlerts(row, text, onAlert, onMetrics) {
  if (typeof text !== "string" || text.length === 0) return;
  const combined = `${row.scanTail ?? ""}${text}`;
  const lines = combined.split("\n");
  row.scanTail = lines.pop() ?? "";
  if (row.scanTail.length > 4096) row.scanTail = row.scanTail.slice(-4096);
  // A text match already explains that line; the metric pass only sees the
  // rest, so one NaN line is not counted by two detectors at once.
  const metricLines = [];
  for (const line of lines) {
    const trimmed = line.trim();
    if (trimmed.length === 0) continue;
    let matched = false;
    for (const { kind, re } of ALERT_PATTERNS) {
      if (!re.test(trimmed)) continue;
      recordAlert(row, kind, trimmed, onAlert);
      matched = true;
      break;
    }
    if (!matched) metricLines.push(line);
  }
  if (row.metricTracker === undefined) row.metricTracker = new MetricTracker();
  for (const alert of row.metricTracker.observe(metricLines.join("\n"))) {
    recordAlert(row, alert.kind, alert.line, onAlert);
  }
  row.metrics = row.metricTracker.snapshot();
  if (row.metrics !== undefined) {
    try {
      onMetrics?.(row.metrics);
    } catch { /* the mirror must not break on a metrics callback */ }
  }
}
const MAX_LOG_CHUNK = 128 * 1024;

/**
 * Start the remote job first, so a launch failure is reported as a tool error
 * instead of as a Jobs-panel row that never starts.
 */
export async function launchDetachedJob({ runner, server, secret, command, label, cwd, env, conda, jobId, provenance }) {
  const remoteJobId = jobId ?? newOpId("job");
  const request = {
    op: "job.start",
    op_id: remoteJobId,
    job_id: remoteJobId,
    cmd: command,
    label,
    ...(cwd === undefined ? {} : { cwd }),
    ...(env === undefined ? {} : { env }),
    ...(conda === undefined || conda === "" ? {} : { conda }),
    ...(provenance === undefined ? {} : { provenance })
  };
  const response = await runner.callRaw(server, request, { secret, timeoutMs: 60000 });
  if (response.ok !== true) return { ok: false, ...response };
  return {
    ok: true,
    remoteJobId,
    pid: response.result?.pid,
    directory: response.result?.directory ?? null
  };
}

function terminalFor(state, rc) {
  if (state === "succeeded") return { status: "completed", detail: "退出码 0" };
  if (state === "cancelled") return { status: "killed", detail: "已取消" };
  if (state === "failed") return { status: "failed", detail: `退出码 ${rc ?? "?"}` };
  return { status: "failed", detail: "作业状态未知（pid 与 rc 都不见了）" };
}

/**
 * Mirror an already-started remote job into `ctx.jobs`.
 *
 * @returns {{ok: true, jobId: string, remoteJobId: string} | {ok: false, code, message}}
 */
export function mirrorDetachedJob({
  jobs,
  runner,
  server,
  secret,
  remoteJobId,
  command,
  label,
  owner,
  pollMs = DEFAULT_POLL_MS,
  onSettle,
  onAlert,
  onMetrics,
  ownerIsLive,
  onCancel
}) {
  if (jobs === undefined || typeof jobs.start !== "function") {
    return { ok: false, code: "jobs_unavailable", message: "本会话没有 job 控制器，无法镜像后台任务。" };
  }
  const row = {
    chunks: [],
    bytesTotal: 0,
    bytesStart: 0,
    pendingTerminal: undefined,
    offset: 0,
    settled: false,
    remoteState: "running",
    alerts: [],
    alertSeen: new Map(),
    metrics: undefined,
    scanTail: "",
    cancelReason: undefined,
    startedAt: Date.now()
  };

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
      let cancelled = false;
      let finished = false;
      let decide;
      const done = new Promise((resolve) => { decide = resolve; });

      const finish = (status, detail) => {
        if (finished) return;
        finished = true;
        row.settled = true;
        const seconds = ((Date.now() - row.startedAt) / 1000).toFixed(1);
        row.pendingTerminal = `\n[remote] ${detail}（${seconds}s）\n`;
        try {
          handle.updateProgress(detail);
        } catch { /* settled */ }
        try {
          onSettle?.({ status, detail, remoteState: row.remoteState, rc: row.rc, alerts: row.alerts, metrics: row.metrics });
        } catch { /* the ledger must not break settlement */ }
        decide({ status, detail });
      };

      const loop = async () => {
        while (!finished) {
          if (cancelled) {
            await runner.callRaw(server, { op: "job.cancel", job_id: remoteJobId }, { secret, timeoutMs: 15000 }).catch(() => undefined);
          }
          const status = await runner.callRaw(server, { op: "job.status", job_id: remoteJobId }, { secret, timeoutMs: 20000 });
          if (status.ok === true) {
            row.remoteState = status.result?.state ?? "unknown";
            if (status.result?.rc !== undefined) row.rc = status.result.rc;
            const log = await runner.callRaw(server, {
              op: "job.log",
              job_id: remoteJobId,
              offset: row.offset,
              max_bytes: MAX_LOG_CHUNK
            }, { secret, timeoutMs: 30000 });
            if (log.ok === true) {
              if (typeof log.result?.text === "string" && log.result.text.length > 0) {
                pushChunk(row, log.result.text, "stdout");
                scanAlerts(row, log.result.text, onAlert, onMetrics);
              }
              row.offset = Number(log.result?.next_offset ?? row.offset);
            }
            if (row.remoteState !== "running") {
              const terminal = terminalFor(row.remoteState, status.result?.rc);
              finish(terminal.status, terminal.detail);
              break;
            }
            try {
              handle.updateProgress(`远程作业 ${remoteJobId} 运行中（${status.result?.log_bytes ?? row.offset} 字节）`);
            } catch { /* settled */ }
          } else if (status.code !== "REMOTE_OFFLINE" && status.code !== "REMOTE_TRANSPORT") {
            finish("failed", `无法读取远程作业状态：${status.message ?? status.code}`);
            break;
          } else {
            try {
              handle.updateProgress("连接暂时不可用，作业仍在远端运行；恢复后续读。");
            } catch { /* settled */ }
          }
          await sleep(cancelled ? 500 : pollMs);
        }
      };

      loop().catch((error) => finish("failed", `镜像失败：${String(error?.message ?? error)}`));

      return {
        done,
        cancel: (reason) => {
          if (finished) return;
          // A detached job belongs to the remote host, not to this process.
          // Explicit cancellations carry a reason: our own `ssh_job_kill` passes
          // "ssh_job_kill" and the task panel passes "cancelled by the user".
          // Registry teardown (owner/session/service disposal, DSH exit) cancels
          // without a reason — forwarding that would kill the very job that is
          // meant to outlive the connection.
          const explicit = typeof reason === "string" && reason.trim().length > 0;
          const ownerGone = typeof ownerIsLive === "function" && ownerIsLive() === false;
          // Some runtimes spell teardown as a reason token; treat those as
          // teardown too, and record what actually arrived for the audit trail.
          const teardownToken = explicit && /teardown|dispos|shutdown|shutting/i.test(reason);
          try {
            onCancel?.({ reason: reason ?? null, ownerLive: typeof ownerIsLive === "function" ? !ownerGone : null, teardown: !explicit || ownerGone || teardownToken });
          } catch { /* audit only */ }
          if (!explicit || ownerGone || teardownToken) {
            finished = true;
            row.cancelledByTeardown = true;
            row.cancelReason = reason ?? "(teardown)";
            try {
              handle.updateProgress("DSH 正在退出：只停止镜像，远端作业继续运行");
            } catch { /* settled */ }
            try {
              onSettle?.({
                status: "detached",
                detail: "镜像已停止（DSH 退出），远端作业继续运行",
                teardown: true,
                alerts: row.alerts,
                metrics: row.metrics
              });
            } catch { /* teardown must not throw */ }
            decide({ status: "detached", detail: "镜像已停止（DSH 退出）" });
            return;
          }
          cancelled = true;
          row.cancelReason = reason;
          try {
            handle.updateProgress(`取消中：${reason ?? "用户请求"}`);
          } catch { /* settled */ }
          // Send the cancel immediately; the loop also retries it, and the
          // remote side treats repeated cancels as idempotent.
          runner.callRaw(server, { op: "job.cancel", job_id: remoteJobId }, { secret, timeoutMs: 15000 }).catch(() => undefined);
        }
      };
    }
  });

  return { ok: true, jobId, remoteJobId };
}
