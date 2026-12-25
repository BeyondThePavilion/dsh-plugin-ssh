/**
 * Per-session concurrency slots for mirrored remote jobs.
 *
 * The slot is about LOCAL ADMISSION, not remote truth: only jobs the native
 * registry still reports as live (`running`/`stopping`) and that the user has
 * not explicitly cancelled occupy a slot. A registry entry that disappeared
 * (`get` throws or returns undefined) must not keep a slot occupied forever;
 * an explicit cancellation frees its slot as soon as the cancel is requested,
 * while the coordinator drains its verification window in the background.
 *
 * Pure functions over `rowSessions` (Map jobId -> row) and the native `jobs`
 * service handle, so the admission rule is unit-testable without a DSH host.
 */

/** Live, still-counted rows for one session (registration order). */
export function liveRemoteJobs(rowSessions, jobs, sessionId) {
  const live = [];
  for (const [jobId, row] of rowSessions.entries()) {
    if (row.sessionId !== sessionId) continue;
    if (row.slotReleased === true) continue;
    let view;
    try {
      view = jobs?.get?.(jobId, row.sessionId);
    } catch { /* foreign, unknown, or already gone */ }
    if (view?.status !== "running" && view?.status !== "stopping") continue;
    live.push({
      job_id: jobId,
      label: row.label ?? jobId,
      status: view.status,
      server_id: row.serverId,
      ...(row.taskIds?.length ? { task_id: row.taskIds[0] } : {})
    });
  }
  return live;
}

export function countLiveRemoteJobs(rowSessions, jobs, sessionId) {
  return liveRemoteJobs(rowSessions, jobs, sessionId).length;
}

/** Mark a row as no longer holding its concurrency slot (idempotent). */
export function releaseJobSlot(rowSessions, jobId) {
  const row = rowSessions.get(jobId);
  if (row !== undefined) row.slotReleased = true;
}

/**
 * Actionable `job_limit` refusal: current occupancy (used/max and which job
 * ids), and what the caller can do next (an explicit cancel frees a slot
 * immediately; otherwise wait or cancel a different job).
 */
export function jobLimitError(rowSessions, jobs, sessionId, maxJobs) {
  const live = liveRemoteJobs(rowSessions, jobs, sessionId);
  const summary = live.slice(0, 8).map((row) => `${row.job_id}(${row.status})`).join("、");
  const extra = live.length > 8 ? ` 等 ${live.length} 个` : "";
  return {
    ok: false,
    code: "job_limit",
    message:
      `本会话同时运行的远程任务已达上限 ${live.length}/${maxJobs}：${summary}${extra}。`
      + "显式取消的任务会立即释放名额，可直接重新提交；其余用 ssh_job_status 查看后再用 ssh_job_kill 取消，或等待它们结束。",
    job_limit: { used: live.length, max: maxJobs, jobs: live }
  };
}
