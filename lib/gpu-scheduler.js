/**
 * GPU job scheduler: placement, a per-server FIFO queue, and usage sampling.
 *
 * The remote host stays the authority for what runs; this module only decides
 * *where* a job may start and remembers that decision until the job settles.
 * It never kills a remote process, and it never touches a card it did not
 * allocate.
 *
 * Responsibilities:
 * - ask `collectGpu` for the live card list, then apply `planPlacement`;
 * - queue a request that cannot be placed yet, in submission order, and retry
 *   on every tick (strict FIFO per server: a blocked head blocks the rest, so
 *   a small request cannot overtake the one the user submitted first);
 * - reserve the planned cards for the job's lifetime (exclusive cards are
 *   never shared, not even with our own later jobs);
 * - sample the allocated cards while the job runs, so completion can report
 *   the peak/avg memory actually in use.
 */

import { existsSync, readdirSync } from "node:fs";
import { join } from "node:path";
import { cardKey, describeCards, eligibleCards, planPlacement } from "./gpu-plan.js";

const MAX_SAMPLES = 2000;

/** Per-server queue ledger: `queued` rows survive, terminal rows retire an id. */
export function queueLedger(state, serverId) {
  return state.ledger(serverId, "gpu-queue");
}

/** Servers whose queue ledger file exists (no dialing, just disk). */
export function serversWithQueue(state) {
  let names;
  try {
    names = readdirSync(state.root, { withFileTypes: true });
  } catch {
    return [];
  }
  const rows = [];
  for (const entry of names) {
    if (!entry.isDirectory()) continue;
    if (existsSync(join(state.root, entry.name, "ledger", "gpu-queue.jsonl"))) rows.push(entry.name);
  }
  return rows;
}

/** Queue records still waiting to be dispatched, oldest first. */
export function pendingQueueRecords(state, serverId) {
  const byId = new Map();
  for (const row of queueLedger(state, serverId).readAll()) {
    if (typeof row?.id !== "string") continue;
    if (row.kind === "queued") byId.set(row.id, row);
    else byId.delete(row.id);
  }
  return [...byId.values()].sort((left, right) => String(left.created ?? "").localeCompare(String(right.created ?? "")));
}

function newId(prefix) {
  return `${prefix}-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}`;
}

export class GpuScheduler {
  constructor({ collectGpu, findServer, start, onStarted, onQueued, marginMb = 1024, pollMs = 15000, log, maxQueue = 32, state } = {}) {
    this.collectGpu = collectGpu;
    this.store = state;
    this.findServer = findServer;
    this.start = start;
    this.onStarted = onStarted;
    this.onQueued = onQueued;
    this.marginMb = marginMb;
    this.pollMs = pollMs;
    this.log = log;
    this.maxQueue = maxQueue;
    this.servers = new Map();
    this.ticking = false;
  }

  /** Append one queue lifecycle row when a state store is wired in. */
  persist(serverId, row) {
    if (this.store === undefined) return;
    try {
      queueLedger(this.store, serverId).append(row);
    } catch {
      /* the queue ledger is an audit trail; dispatch must not depend on it */
    }
  }

  state(serverId) {
    let state = this.servers.get(serverId);
    if (state === undefined) {
      state = { queue: [], running: new Map() };
      this.servers.set(serverId, state);
    }
    return state;
  }

  /** Reservations visible to the planner: only exclusive ones block shared. */
  reservations(serverId) {
    return [...this.state(serverId).running.values()].map((row) => ({
      job_id: row.job_id,
      mode: row.mode,
      cards: row.cardKeys,
      indices: (row.cards ?? []).map((card) => Number(card.index)),
      vram_mb: row.vram_mb
    }));
  }

  /** Ask the live state whether this request can start now. */
  async evaluate(serverId, record) {
    const server = this.findServer(serverId);
    if (server === undefined) return { ok: false, reason: `未知服务器：${serverId}` };
    if (typeof this.collectGpu !== "function") return { ok: false, reason: "GPU 状态不可用。" };
    const gpu = await this.collectGpu(server, { fresh: true });
    if (gpu?.connected !== true) {
      return { ok: false, reason: `连不上服务器：${gpu?.error?.message ?? gpu?.error?.code ?? "未知原因"}` };
    }
    // A card the user asked for but the policy removed can never be granted;
    // queueing it forever would look like a hang.
    if (Array.isArray(record.gpu?.cards) && record.gpu.cards.length > 0) {
      const allowed = new Set(eligibleCards(gpu.gpus ?? [], server).map((card) => Number(card.index)));
      const impossible = record.gpu.cards.filter((index) => !allowed.has(Number(index)));
      if (impossible.length > 0) {
        return { ok: false, fatal: true, reason: `指定的卡 ${impossible.join(", ")} 被 excludedGpus 排除，永远不可用。` };
      }
    }
    return planPlacement({
      request: record.gpu,
      cards: gpu.gpus ?? [],
      reservations: this.reservations(serverId),
      marginMb: this.marginMb,
      policy: server
    });
  }

  /**
   * Try to place one request now; queue it otherwise.
   *
   * @returns placed/queued result with the cards or the queue position.
   */
  async submit(serverId, record) {
    const state = this.state(serverId);
    if (state.queue.length >= this.maxQueue) {
      return { placed: false, queued: false, reason: `该服务器的 GPU 队列已满（${this.maxQueue} 个）。` };
    }
    const plan = await this.evaluate(serverId, record);
    if (plan.ok === true) return { placed: true, cards: plan.cards };
    if (plan.fatal === true) return { placed: false, queued: false, reason: plan.reason };
    // Keep the reason on the record: the panel and ssh_job_status show why a
    // request is still waiting, and it survives a restart with the queue row.
    record.reason = plan.reason;
    state.queue.push(record);
    this.persist(serverId, { kind: "queued", ...record, created: record.created ?? new Date().toISOString() });
    this.log?.info?.(`ssh: gpu job ${record.id} queued on ${serverId}: ${plan.reason}`);
    try {
      this.onQueued?.(serverId, record, { position: state.queue.length, reason: plan.reason });
    } catch { /* a notice must not break queueing */ }
    return { placed: false, queued: true, reason: plan.reason, position: state.queue.length };
  }

  /** Track a job that was placed immediately by the tool. */
  attach(jobId, serverId, { mode, cards, vram_mb = 0, label, sessionId }) {
    this.state(serverId).running.set(jobId, {
      job_id: jobId,
      server_id: serverId,
      mode,
      cards: describeCards(cards),
      cardKeys: (cards ?? []).map(cardKey),
      vram_mb,
      label,
      session_id: sessionId,
      samples: [],
      started_at: Date.now()
    });
  }

  /** Release a job's reservation and return its sampled usage. */
  noteSettled(jobId) {
    for (const [serverId, state] of this.servers) {
      const row = state.running.get(jobId);
      if (row === undefined) continue;
      state.running.delete(jobId);
      const samples = row.samples;
      const used = samples.map((sample) => sample.used_mb).filter((value) => Number.isFinite(value));
      const usage = used.length === 0 ? undefined : {
        peak_mb: Math.max(...used),
        avg_mb: Math.round(used.reduce((sum, value) => sum + value, 0) / used.length),
        min_mb: Math.min(...used),
        samples: used.length,
        cards: row.cards,
        shared: row.mode === "shared"
      };
      return { serverId, usage, mode: row.mode, vram_mb: row.vram_mb };
    }
    return undefined;
  }

  /** Current usage for one job (used by status/notice while running). */
  usageSoFar(jobId) {
    for (const state of this.servers.values()) {
      const row = state.running.get(jobId);
      if (row === undefined) continue;
      const used = row.samples.map((sample) => sample.used_mb).filter((value) => Number.isFinite(value));
      if (used.length === 0) return { samples: 0, cards: row.cards, shared: row.mode === "shared" };
      return {
        peak_mb: Math.max(...used),
        avg_mb: Math.round(used.reduce((sum, value) => sum + value, 0) / used.length),
        samples: used.length,
        cards: row.cards,
        shared: row.mode === "shared"
      };
    }
    return undefined;
  }

  /** Fetch once and sample immediately (called right after a job starts). */
  async sampleNow(serverId) {
    const server = this.findServer(serverId);
    if (server === undefined) return;
    const gpu = await this.collectGpu?.(server, { fresh: true });
    if (gpu?.connected !== true) return;
    await this.sample(serverId, gpu);
  }

  /** Record one sample per running job on this server. */
  async sample(serverId, gpu) {
    const state = this.state(serverId);
    if (state.running.size === 0 || gpu?.connected !== true) return;
    const byIndex = new Map((gpu.gpus ?? []).map((card) => [Number(card.index), card]));
    for (const row of state.running.values()) {
      let used = 0;
      let known = false;
      for (const card of row.cards) {
        const live = byIndex.get(Number(card.index));
        if (live === undefined) continue;
        used += Number(live.memory_used_mb ?? 0);
        known = true;
      }
      if (!known) continue;
      row.samples.push({ at: Date.now(), used_mb: used });
      if (row.samples.length > MAX_SAMPLES) row.samples.shift();
    }
  }

  /**
   * One scheduler pass: sample, then start queued work in FIFO order.
   *
   * @returns summary counts for the host log.
   */
  async tick() {
    if (this.ticking) return { skipped: true };
    this.ticking = true;
    const summary = { servers: 0, started: 0, sampled: 0 };
    try {
      for (const [serverId, state] of this.servers) {
        if (state.queue.length === 0 && state.running.size === 0) continue;
        const server = this.findServer(serverId);
        if (server === undefined) continue;
        summary.servers += 1;
        const gpu = await this.collectGpu?.(server, { fresh: true });
        if (gpu?.connected !== true) continue;
        await this.sample(serverId, gpu);
        summary.sampled += state.running.size;
        while (state.queue.length > 0) {
          const record = state.queue[0];
          const plan = planPlacement({
            request: record.gpu,
            cards: gpu.gpus ?? [],
            reservations: this.reservations(serverId),
            marginMb: this.marginMb,
            policy: server
          });
          if (plan.ok !== true) break;
          state.queue.shift();
          let started;
          try {
            started = await this.start(record, plan.cards);
          } catch (error) {
            state.queue.unshift(record);
            this.log?.warn?.(`ssh: gpu dispatch of ${record.id} failed: ${error?.message ?? error}`);
            break;
          }
          if (started?.ok !== true) {
            state.queue.unshift(record);
            this.log?.warn?.(`ssh: gpu dispatch of ${record.id} failed: ${started?.message ?? "unknown"}`);
            break;
          }
          summary.started += 1;
          this.persist(serverId, { kind: "dispatched", id: record.id, job_id: started.job_id, ts: new Date().toISOString() });
          this.attach(started.job_id, serverId, {
            mode: record.gpu.mode,
            cards: plan.cards,
            vram_mb: record.gpu.vram_mb ?? 0,
            label: record.label,
            sessionId: record.sessionId
          });
          // Baseline sample for a dispatched job too, so a short one still has
          // an observation even though the poll interval has not elapsed.
          await this.sample(serverId, gpu);
          // The host owns agent delivery: it may inject "your queued job
          // started" into the owner session.
          try {
            this.onStarted?.(started.job_id, record, started);
          } catch { /* a notice must not break dispatch */ }
        }
      }
    } finally {
      this.ticking = false;
    }
    return summary;
  }

  /** Remove one queued request; returns its record, or undefined. */
  cancel(serverId, id) {
    const state = this.state(serverId);
    const index = state.queue.findIndex((record) => record.id === id);
    if (index < 0) return undefined;
    const [record] = state.queue.splice(index, 1);
    this.persist(serverId, { kind: "cancelled", id, ts: new Date().toISOString() });
    return record;
  }

  /** Cancel a queued request without knowing its server. */
  cancelById(id) {
    for (const [serverId, state] of this.servers) {
      if (state.queue.some((record) => record.id === id)) return { serverId, record: this.cancel(serverId, id) };
    }
    return undefined;
  }

  /**
   * Rebuild reservations for jobs that were running when DSH stopped.
   *
   * Without this, a restart would forget which cards my jobs still hold and a
   * queued request could be placed onto an occupied card (or over the budget).
   */
  restoreRunning(serverId, rows) {
    const state = this.state(serverId);
    let restored = 0;
    for (const record of rows ?? []) {
      if (typeof record?.job_id !== "string") continue;
      const gpu = record.gpu;
      if (gpu === undefined || gpu === null) continue;
      const cards = Array.isArray(gpu.cards) ? gpu.cards : [];
      if (cards.length === 0) continue;
      if (state.running.has(record.job_id)) continue;
      state.running.set(record.job_id, {
        job_id: record.job_id,
        server_id: serverId,
        mode: gpu.mode ?? "shared",
        cards,
        cardKeys: cards.map((card) => String(card.uuid ?? `#${card.index}`)),
        vram_mb: Number(gpu.vram_mb ?? 0),
        label: record.label ?? record.job_id,
        session_id: record.session ?? null,
        samples: [],
        started_at: Date.parse(record.created ?? "") || Date.now()
      });
      restored += 1;
    }
    if (restored > 0) this.log?.info?.(`ssh: restored ${restored} running gpu job(s) on ${serverId}`);
    return restored;
  }

  /** Re-enqueue persisted requests (called once at startup). */
  restore(serverId, records) {
    const state = this.state(serverId);
    const known = new Set(state.queue.map((record) => record.id));
    let restored = 0;
    for (const row of records) {
      if (typeof row?.id !== "string" || known.has(row.id)) continue;
      const { kind, ...record } = row;
      void kind;
      if (record.gpu === undefined) continue;
      state.queue.push(record);
      known.add(row.id);
      restored += 1;
    }
    if (restored > 0) this.log?.info?.(`ssh: restored ${restored} queued gpu job(s) on ${serverId}`);
    return restored;
  }

  /** Restore every server's persisted queue into memory. */
  restoreAll() {
    if (this.store === undefined) return 0;
    let total = 0;
    for (const serverId of serversWithQueue(this.store)) {
      total += this.restore(serverId, pendingQueueRecords(this.store, serverId));
    }
    return total;
  }

  hasWork() {
    for (const state of this.servers.values()) {
      if (state.queue.length > 0 || state.running.size > 0) return true;
    }
    return false;
  }

  /** Read-only projection for `ssh_job_status` / the panel. */
  snapshot(serverId) {
    const rows = [];
    for (const [id, state] of this.servers) {
      if (serverId !== undefined && id !== serverId) continue;
      state.queue.forEach((record, index) => {
        rows.push({
          kind: "queued",
          id: record.id,
          server_id: id,
          label: record.label,
          mode: record.gpu?.mode,
          vram_mb: record.gpu?.vram_mb ?? null,
          count: record.gpu?.count ?? 1,
          session: record.sessionId ?? null,
          position: index + 1,
          reason: record.reason ?? null,
          created: record.created
        });
      });
      for (const row of state.running.values()) {
        rows.push({
          kind: "running",
          job_id: row.job_id,
          server_id: id,
          label: row.label,
          mode: row.mode,
          vram_mb: row.vram_mb || null,
          cards: row.cards,
          usage: this.usageSoFar(row.job_id)
        });
      }
    }
    return rows;
  }
}

export { newId };
