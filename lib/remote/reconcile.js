/**
 * Restart reconciliation for detached jobs.
 *
 * After a DSH restart the registry is empty but the remote jobs are not. This
 * pass re-reads the durable ledger, asks each recorded job for its real state,
 * settles the ones that finished while DSH was down, and re-attaches a live
 * mirror for the ones still running **when their owning session is live**.
 *
 * It never installs a runner (a bare `hello` only), never dials a server that
 * has no job records, and never blocks plugin startup: callers schedule it.
 */

import { appendJob, readServerJobs, serversWithJobs } from "./job-ledger.js";
import { mirrorDetachedJob, scanAlerts } from "./detach.js";
import { deliverPendingJobNotices } from "./notice.js";

const MAX_AGE_MS = 7 * 24 * 3600 * 1000;
const MAX_RECORDS_PER_SERVER = 40;
/** Log tail scanned for alerts when a job is found already finished. */
const ALERT_WINDOW_BYTES = 64 * 1024;

const SETTLED_STATES = new Set(["settled"]);

function terminalStatus(remoteState) {
  if (remoteState === "succeeded") return "completed";
  if (remoteState === "cancelled") return "killed";
  return "failed";
}

/**
 * Scan the tail of a finished job's log for the anomalies the live mirror would
 * have reported. A job that OOMed two hours ago should not be announced as a
 * plain failure with the alert left behind on the server.
 */
async function settleScan(runner, server, secret, remoteJobId, remote) {
  const total = Number(remote?.log_bytes ?? 0);
  if (!Number.isFinite(total) || total <= 0) return { alerts: [], metrics: undefined };
  const offset = Math.max(0, total - ALERT_WINDOW_BYTES);
  const log = await runner.callRaw(server, {
    op: "job.log",
    job_id: remoteJobId,
    offset,
    max_bytes: ALERT_WINDOW_BYTES
  }, { secret, timeoutMs: 20000 });
  if (log.ok !== true || typeof log.result?.text !== "string") return { alerts: [], metrics: undefined };
  const row = { scanTail: "", alertSeen: new Map(), alerts: [] };
  scanAlerts(row, log.result.text);
  return { alerts: row.alerts, metrics: row.metrics };
}

/**
 * @returns {Promise<{servers:number, mirrored:number, settled:number, skipped:number, notified:number, errors:number}>}
 */
export async function reconcileRemoteJobs({
  state,
  runner,
  findServer,
  resolveSecret,
  jobs,
  agents,
  rowSessions,
  pollMs,
  gpuRelease,
  gpuAttach,
  log
}) {
  const summary = { servers: 0, mirrored: 0, settled: 0, skipped: 0, notified: 0, errors: 0 };
  const settledSessions = new Set();
  const serverIds = serversWithJobs(state);
  for (const serverId of serverIds) {
    const server = findServer(serverId);
    if (server === undefined) {
      summary.skipped += 1;
      continue;
    }
    const auth = await resolveSecret(server);
    if (auth.error !== undefined) {
      summary.skipped += 1;
      continue;
    }
    // A cheap liveness/capability probe: reconcile must not install anything.
    const hello = await runner.hello(server, { secret: auth.secret });
    if (hello.ok !== true) {
      summary.errors += 1;
      continue;
    }
    summary.servers += 1;
    const records = readServerJobs(state, serverId)
      .filter((record) => !SETTLED_STATES.has(record.state))
      .filter((record) => Date.now() - Date.parse(record.created ?? 0) < MAX_AGE_MS)
      .slice(-MAX_RECORDS_PER_SERVER);
    for (const record of records) {
      if (typeof record.remote_job_id !== "string") continue;
      const status = await runner.callRaw(server, { op: "job.status", job_id: record.remote_job_id }, {
        secret: auth.secret,
        timeoutMs: 20000
      });
      if (status.ok !== true) {
        if (status.code === "REMOTE_NOT_FOUND") {
          // The remote job directory is gone (manual cleanup, host reinstall).
          gpuRelease?.(record.job_id);
          appendJob(state, serverId, {
            job_id: record.job_id,
            remote_job_id: record.remote_job_id,
            server_id: serverId,
            session: record.session ?? null,
            state: "unknown",
            recovered: true,
            ...(record.gpu === undefined ? {} : { gpu: record.gpu }),
            note: "远端作业记录已不存在"
          });
          summary.skipped += 1;
        } else {
          summary.errors += 1;
        }
        continue;
      }
      const remote = status.result ?? {};
      if (remote.state === "running") {
        const ownerId = typeof record.session === "string" ? record.session : undefined;
        const ownerLive = ownerId === undefined ? undefined : agents?.get?.(ownerId);
        if (ownerLive !== undefined && jobs !== undefined && !rowSessions.has(record.job_id)) {
          let mirrorMetrics;
          const mirrored = mirrorDetachedJob({
            jobs,
            runner,
            server,
            secret: auth.secret,
            remoteJobId: record.remote_job_id,
            command: record.command ?? "",
            label: record.label ?? record.remote_job_id,
            owner: ownerId,
            pollMs,
            onMetrics: (metrics) => { mirrorMetrics = metrics; },
            onAlert: (alert) => appendJob(state, serverId, {
              job_id: record.job_id,
              remote_job_id: record.remote_job_id,
              server_id: serverId,
              session: ownerId ?? null,
              state: "running-observed",
              recovered: true,
              last_alert: alert,
              ...(mirrorMetrics === undefined ? {} : { metrics: mirrorMetrics })
            }),
            onSettle: (result) => appendJob(state, serverId, {
              job_id: record.job_id,
              remote_job_id: record.remote_job_id,
              server_id: serverId,
              session: ownerId,
              label: record.label,
              command: record.command,
              state: "settled",
              result: result.status,
              detail: result.detail,
              rc: result.rc,
              ...(Array.isArray(result.alerts) && result.alerts.length > 0 ? { alerts: result.alerts } : {}),
              ...(result.metrics === undefined ? {} : { metrics: result.metrics }),
              ...(record.gpu === undefined ? {} : {
                gpu: { ...record.gpu, usage: gpuRelease?.(record.job_id) ?? null }
              }),
              recovered: true
            })
          });
          if (mirrored.ok === true) {
            gpuAttach?.(record.job_id, record, serverId);
            rowSessions.set(mirrored.jobId, {
              sessionId: ownerId,
              serverId,
              label: record.label ?? record.remote_job_id,
              command: record.command ?? "",
              startedAt: Date.parse(record.created ?? "") || Date.now(),
              remoteJobId: record.remote_job_id,
              mode: "detach",
              recovered: true,
              ...(record.provenance === undefined ? {} : { provenance: record.provenance })
            });
            appendJob(state, serverId, {
              job_id: record.job_id,
              remote_job_id: record.remote_job_id,
              server_id: serverId,
              session: ownerId,
              state: "running-observed",
              recovered: true,
              note: "镜像已重建"
            });
            summary.mirrored += 1;
            continue;
          }
        }
        const last = readServerJobs(state, serverId).find((row) => row.job_id === record.job_id);
        const duplicate = last?.state === "running-observed" && last?.remote_state === remote.state;
        if (!duplicate) {
          appendJob(state, serverId, {
            job_id: record.job_id,
            remote_job_id: record.remote_job_id,
            server_id: serverId,
            session: ownerId ?? null,
            state: "running-observed",
            remote_state: remote.state,
            recovered: true,
            note: ownerLive === undefined ? "会话不在线，未重建镜像" : "镜像不可用"
          });
        }
        summary.skipped += 1;
        continue;
      }
      const scan = await settleScan(runner, server, auth.secret, record.remote_job_id, remote)
        .catch(() => ({ alerts: [], metrics: undefined }));
      const gpuUsage = gpuRelease?.(record.job_id);
      appendJob(state, serverId, {
        job_id: record.job_id,
        remote_job_id: record.remote_job_id,
        server_id: serverId,
        session: record.session ?? null,
        label: record.label,
        command: record.command,
        state: "settled",
        result: terminalStatus(remote.state),
        remote_state: remote.state,
        rc: remote.rc ?? null,
        ...(scan.alerts.length > 0 ? { alerts: scan.alerts } : {}),
        ...(scan.metrics === undefined ? {} : { metrics: scan.metrics }),
        ...(record.gpu === undefined ? {} : { gpu: { ...record.gpu, usage: gpuUsage ?? null } }),
        notify_pending: true,
        recovered: true,
        note: "DSH 重启期间结束，已对账"
      });
      if (typeof record.session === "string") settledSessions.add(record.session);
      summary.settled += 1;
    }
  }
  // Tell a live owner, once: the job finished while DSH was down, so there is
  // no mirror left to do it. Idempotent through the ledger's `notified` marker;
  // a session that is not live yet gets its notice from `agent/created`.
  for (const sessionId of settledSessions) {
    const agent = agents?.get?.(sessionId);
    if (agent === undefined) continue;
    try {
      summary.notified += deliverPendingJobNotices({ state, sessionId, agent, log });
    } catch (error) {
      log?.warn?.(`ssh: offline notice failed for ${sessionId}: ${error?.message ?? error}`);
    }
  }
  log?.info?.(`ssh: job reconcile ${JSON.stringify(summary)}`);
  return summary;
}
