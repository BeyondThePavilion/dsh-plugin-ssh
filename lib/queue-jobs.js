/**
 * Show queued GPU requests in the native job panel.
 *
 * A queued request is not a running job: nothing has been launched, and it must
 * survive a DSH restart on disk. Registering it as a normal job would be a lie
 * ("running"), so this registers a placeholder whose progress line carries the
 * queue position and waiting reason, and which settles as soon as the request
 * is dispatched (the real job row appears then) or cancelled.
 *
 * Cancellation is split the same way as the mirror:
 * - an explicit reason (`ssh_job_kill`, the panel's "cancelled by the user")
 *   removes the request from the queue;
 * - a teardown reason (`owner disposed`, `jobs service disposed`, or none)
 *   only ends the placeholder — the queued request stays on disk.
 */

function explicitCancel(reason) {
  if (typeof reason !== "string" || reason.trim().length === 0) return false;
  return !/teardown|dispos|shutdown|shutting/i.test(reason);
}

export class QueuePlaceholders {
  constructor({ getJobs, onCancel, log } = {}) {
    this.getJobs = getJobs;
    this.onCancel = onCancel;
    this.log = log;
    this.rows = new Map(); // queue id -> row
    this.byJobId = new Map(); // placeholder job id -> row
  }

  /**
   * Register (or return) the placeholder for one queued request.
   *
   * `onCancel(queueId, reason)` is optional per-row: the broker-backed queue
   * needs to cancel the coordinator job that owns this task, while the legacy
   * local scheduler cancels its own queue record.
   */
  open({ sessionId, record, position, reason, onCancel }) {
    const existing = this.rows.get(record.id);
    if (existing !== undefined) return existing;
    const jobs = typeof this.getJobs === "function" ? this.getJobs() : undefined;
    if (jobs === undefined || typeof jobs.start !== "function") return undefined;

    const row = {
      queueId: record.id,
      jobId: undefined,
      settled: false,
      settle: undefined,
      onCancel: typeof onCancel === "function" ? onCancel : undefined
    };
    let resolveDone;
    const done = new Promise((resolve) => { resolveDone = resolve; });
    row.settle = (outcome) => {
      if (row.settled) return;
      row.settled = true;
      resolveDone(outcome);
    };

    try {
      row.jobId = jobs.start({
        kind: "ssh",
        label: `GPU 排队: ${record.label ?? record.id}`,
        owner: sessionId,
        run: (handle) => {
          try {
            handle.updateProgress(`排队第 ${Math.max(1, Number(position ?? 1))} 位 · ${String(reason ?? "").slice(0, 120)}`);
          } catch { /* progress is cosmetic */ }
          return {
            cancel: (cancelReason) => {
              if (!explicitCancel(cancelReason)) {
                // DSH exit or service teardown: the request stays queued on disk.
                row.settle({ status: "completed", result: "queued-persisted", detail: "DSH 退出，排队项保留" });
                return;
              }
              try {
                (row.onCancel ?? this.onCancel)?.(record.id, cancelReason);
              } catch (error) {
                this.log?.warn?.(`ssh: cancelling queued ${record.id} failed: ${error?.message ?? error}`);
              }
              // `close` settles the native row and forgets the id, so a later
              // `open()` for a fresh request never returns this settled stub.
              this.close(record.id, { status: "killed", detail: `排队项已取消（${cancelReason}）` });
            },
            done
          };
        }
      });
    } catch (error) {
      this.log?.warn?.(`ssh: registering the queue placeholder failed: ${error?.message ?? error}`);
      return undefined;
    }
    this.rows.set(record.id, row);
    if (typeof row.jobId === "string") this.byJobId.set(row.jobId, row);
    return row;
  }

  /** The request started: end the placeholder and point at the real job. */
  dispatched(queueId, jobId) {
    this.close(queueId, {
      status: "completed",
      result: jobId === undefined ? "已派发" : `已派发 → ${jobId}`,
      detail: "排队结束，作业已启动"
    });
  }

  /** The request was removed from the queue by an explicit cancel. */
  cancelled(queueId) {
    this.close(queueId, { status: "killed", detail: "排队项已取消" });
  }

  close(queueId, outcome) {
    const row = this.rows.get(queueId);
    if (row === undefined) return;
    row.settle(outcome);
    this.rows.delete(queueId);
    if (typeof row.jobId === "string") this.byJobId.delete(row.jobId);
  }

  has(queueId) {
    return this.rows.has(queueId);
  }
}
