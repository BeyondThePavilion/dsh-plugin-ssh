/**
 * Offline job notices.
 *
 * A detached job that finishes while DSH is down has no live mirror, so
 * nothing can wake its session. Reconciliation finds it later; this module
 * turns that finding into one deliverable message and tracks whether it was
 * delivered, so "the job finished while you were away" is said once.
 *
 * Delivery is `agent.inject()` — the message waits in the inbox and is spliced
 * into the next admitted step. It deliberately does not call `followup()`:
 * after a restart the user has not asked for a turn, and a spontaneous one
 * would consume tokens and interrupt them. The ledger records the fact either
 * way, so `ssh_job_status` stays authoritative even if no agent is ever live.
 */

import { randomUUID } from "node:crypto";
import { appendJob, readServerJobs, serversWithJobs } from "./job-ledger.js";
import { WorkspaceRegistry } from "./workspace.js";
import { Outbox } from "./outbox.js";

const NOTICE_KIND = "ssh";
/** Same bound the harness applies to a producer `notice` summary. */
const SUMMARY_MAX = 120;

function resultText(record) {
  const result = record.result ?? "failed";
  const rc = record.rc;
  if (result === "completed") return rc === null || rc === undefined ? "completed" : `completed（退出码 ${rc}）`;
  if (result === "killed") return "已取消";
  return rc === null || rc === undefined ? "failed" : `failed（退出码 ${rc}）`;
}

function alertLine(alerts) {
  if (!Array.isArray(alerts) || alerts.length === 0) return undefined;
  return alerts
    .slice(0, 3)
    .map((alert) => {
      const kind = alert?.kind ?? "alert";
      const count = alert?.count > 1 ? ` ×${alert.count}` : "";
      const line = typeof alert?.line === "string" && alert.line.length > 0 ? ` — ${alert.line}` : "";
      return `${kind}${count}${line}`;
    })
    .join("；");
}

/** One notice text for one settled job. */
function jobBlock({ serverId, record }) {
  const label = record.label ?? record.remote_job_id ?? record.job_id;
  const lines = [`- ${label} · ${serverId} · ${resultText(record)} · 作业 ${record.job_id}`];
  const alerts = alertLine(record.alerts);
  if (alerts !== undefined) lines.push(`  告警：${alerts}`);
  return lines.join("\n");
}

/**
 * Build the inbox message(s) for settled records that still need a notice.
 *
 * One message lists every pending job: a restart that recovered several jobs
 * should not produce an inbox full of separate rows.
 */
export function offlineNoticeMessage(pending) {
  const jobs = pending.map((entry) => entry.record);
  const first = jobs[0];
  const label = first?.label ?? first?.remote_job_id ?? first?.job_id ?? "?";
  const summary = jobs.length === 1
    ? `离线期间结束的远程作业：${label} ${first?.result ?? "failed"}`
    : `离线期间结束的远程作业：${jobs.length} 个`;

  const body = [
    `[remote] 有 ${jobs.length} 个远程作业在 DSH 离线期间结束（已对账，不是仍然在跑）。`,
    "",
    ...pending.map(jobBlock),
    "",
    "查看输出：ssh_job_log（job_id 见上；批量用 member 选成员，offset 续读）；整体状态：ssh_job_status。远端日志仍在该服务器的 ~/.dsh/remote/state/jobs/<id>/log。",
  ].join("\n");

  return {
    id: randomUUID(),
    role: "user",
    content: [{ type: "text", text: body }],
    source: {
      kind: NOTICE_KIND,
      form: "notice",
      summary: summary.length <= SUMMARY_MAX ? summary : `${summary.slice(0, SUMMARY_MAX - 1)}…`,
    }
  };
}

/** Settled records owned by one session that have not been announced yet. */
export function pendingJobNotices(state, sessionId) {
  const out = [];
  for (const serverId of serversWithJobs(state)) {
    for (const record of readServerJobs(state, serverId)) {
      if (record.state !== "settled") continue;
      if (record.notify_pending !== true || record.notified === true) continue;
      if (typeof sessionId === "string" && record.session !== sessionId) continue;
      if (record.session === null || record.session === undefined) continue;
      out.push({ serverId, record });
    }
  }
  return out;
}

/** Record that these jobs were announced; later passes stay silent. */
export function markNotified(state, entries) {
  for (const { serverId, record } of entries) {
    appendJob(state, serverId, {
      job_id: record.job_id,
      server_id: serverId,
      session: record.session,
      state: "settled",
      notified: true,
      notified_at: new Date().toISOString()
    });
  }
}

/**
 * Deliver every pending notice for one live agent, exactly once.
 *
 * @returns how many jobs were announced (0 when nothing was pending).
 */
export function deliverPendingJobNotices({ state, sessionId, agent, log }) {
  if (agent === undefined || agent === null || typeof agent.inject !== "function") return 0;
  if (typeof sessionId !== "string" || sessionId.length === 0) return 0;
  const pending = pendingJobNotices(state, sessionId);
  if (pending.length === 0) return 0;
  agent.inject(offlineNoticeMessage(pending));
  markNotified(state, pending);
  log?.info?.(`ssh: announced ${pending.length} offline job result(s) in ${sessionId}`);
  return pending.length;
}

/** Drafts still waiting for this session's workspaces. */
export function pendingDrafts(state, sessionId) {
  const registry = new WorkspaceRegistry({ state });
  const outbox = new Outbox({ state });
  const rows = [];
  for (const binding of registry.list(sessionId)) {
    for (const draft of outbox.pending(binding.server, binding.workspace_id)) {
      rows.push({ binding, draft });
    }
  }
  return rows;
}

/** One inbox message naming the drafts a reconnect left behind. */
export function draftsNoticeMessage(rows) {
  const summary = rows.length === 1
    ? `1 份离线补丁草稿待应用：${(rows[0].draft.paths ?? [])[0] ?? rows[0].draft.id}`
    : `${rows.length} 份离线补丁草稿待应用`;
  const lines = rows.map(({ binding, draft }) => {
    const paths = (draft.paths ?? []).join(", ") || "?";
    return `- ${draft.id} → ${paths} · ${binding.label ?? binding.root} · ${draft.created ?? "?"}`;
  });
  const body = [
    `[remote] 有 ${rows.length} 份离线补丁草稿等着应用（只在本机，尚未写入远端）。`,
    "",
    ...lines,
    "",
    "应用：remote_patch outbox_id=<id>；先加 dry_run:true 预检，冲突会返回逐文件状态和 diff。",
  ].join("\n");
  return {
    id: randomUUID(),
    role: "user",
    content: [{ type: "text", text: body }],
    source: {
      kind: NOTICE_KIND,
      form: "notice",
      summary: summary.length <= SUMMARY_MAX ? summary : `${summary.slice(0, SUMMARY_MAX - 1)}…`,
    },
  };
}

/**
 * Remind one session that drafts from a disconnected stretch are usable now.
 *
 * `announced` keeps a process-local memory so reopening the session does not
 * repeat the same row; an applied draft disappears from the source of truth and
 * is dropped from the memory as well.
 */
export function announcePendingDrafts({ state, sessionId, agent, log, announced }) {
  if (agent === undefined || agent === null || typeof agent.inject !== "function") return 0;
  if (typeof sessionId !== "string" || sessionId.length === 0) return 0;
  const rows = pendingDrafts(state, sessionId);
  const live = new Set(rows.map(({ draft }) => draft.id));
  if (announced !== undefined) {
    for (const id of [...announced]) if (!live.has(id)) announced.delete(id);
  }
  const fresh = announced === undefined ? rows : rows.filter(({ draft }) => !announced.has(draft.id));
  if (fresh.length === 0) return 0;
  agent.inject(draftsNoticeMessage(fresh));
  if (announced !== undefined) for (const { draft } of fresh) announced.add(draft.id);
  log?.info?.(`ssh: announced ${fresh.length} pending draft(s) in ${sessionId}`);
  return fresh.length;
}

/** One inbox line when a queued GPU job finally starts. */
export function gpuStartedNotice({ label, jobId, cards }) {
  const list = (cards ?? []).map((card) => `#${card.index}`).join(", ");
  const summary = `排队的 GPU 作业已开始：${label ?? jobId}`;
  return {
    id: randomUUID(),
    role: "user",
    content: [{ type: "text", text: [
      `[remote] 排队的 GPU 作业已开始：${label ?? jobId}（job_id ${jobId}）`,
      `占用卡：${list || "?"}。进度用 ssh_job_status，输出用 ssh_job_log。`
    ].join("\n") }],
    source: {
      kind: NOTICE_KIND,
      form: "notice",
      summary: summary.length <= SUMMARY_MAX ? summary : `${summary.slice(0, SUMMARY_MAX - 1)}…`
    }
  };
}

/** One inbox line when a GPU job finishes, with the sampled memory. */
export function gpuUsageNotice({ label, status, detail, usage }) {
  if (usage === undefined || usage === null) return undefined;
  const cards = (usage.cards ?? []).map((card) => `#${card.index}`).join(", ");
  const shared = usage.shared === true ? "（共享卡，含同卡其他进程）" : "";
  const summary = usage.samples === 0
    ? `GPU 作业结束：${label ?? "?"} ${status}（未采到显存样本）`
    : `GPU 作业结束：${label ?? "?"} ${status}，峰值显存 ${usage.peak_mb} MB`;
  return {
    id: randomUUID(),
    role: "user",
    content: [{ type: "text", text: [
      `[remote] GPU 作业结束：${label ?? "?"}（${status}${detail === undefined ? "" : `，${detail}`}）`,
      usage.samples === 0
        ? `卡：${cards || "?"}${shared} · 未采到显存样本（作业短于采样间隔）`
        : `卡：${cards || "?"}${shared} · 显存峰值 ${usage.peak_mb} MB · 平均 ${usage.avg_mb} MB · 采样 ${usage.samples} 次`,
      Number.isFinite(usage.vram_mb) && usage.vram_mb > 0 ? `开工时的估计：${usage.vram_mb} MB` : ""
    ].filter((line) => line.length > 0).join("\n") }],
    source: {
      kind: NOTICE_KIND,
      form: "notice",
      summary: summary.length <= SUMMARY_MAX ? summary : `${summary.slice(0, SUMMARY_MAX - 1)}…`
    }
  };
}
