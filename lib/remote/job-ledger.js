/**
 * Durable job records.
 *
 * The remote host owns job truth (`pid`/`rc`/`log`); this ledger is what lets a
 * fresh DSH process find those jobs again after a restart. One record per
 * transition, merged by `job_id` on read.
 */

import { existsSync, readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";

export function jobLedgerFile(state, serverId) {
  const safe = String(serverId ?? "").replace(/[^A-Za-z0-9._-]+/g, "_").replace(/^[._]+/, "") || "server";
  return join(state.root, safe, "ledger", "jobs.jsonl");
}

export function appendJob(state, serverId, record) {
  try {
    state.ledger(serverId, "jobs").append({ ...record, ts: new Date().toISOString() });
    return true;
  } catch {
    return false;
  }
}

/** Servers whose ledger file exists (never dials a server just to ask). */
export function serversWithJobs(state) {
  let names;
  try {
    names = readdirSync(state.root, { withFileTypes: true });
  } catch {
    return [];
  }
  const rows = [];
  for (const entry of names) {
    if (!entry.isDirectory()) continue;
    if (existsSync(join(state.root, entry.name, "ledger", "jobs.jsonl"))) rows.push(entry.name);
  }
  return rows;
}

/** Merge one server's job records by job_id; later lines win. */
export function readServerJobs(state, serverId) {
  const file = jobLedgerFile(state, serverId);
  let text;
  try {
    text = readFileSync(file, "utf8");
  } catch {
    return [];
  }
  const byId = new Map();
  for (const line of text.split("\n")) {
    const trimmed = line.trim();
    if (trimmed.length === 0) continue;
    let row;
    try {
      row = JSON.parse(trimmed);
    } catch {
      continue;
    }
    if (row === null || typeof row !== "object" || typeof row.job_id !== "string") continue;
    byId.set(row.job_id, { ...(byId.get(row.job_id) ?? {}), ...row });
  }
  return [...byId.values()];
}

export function findJobRecord(state, jobId) {
  for (const serverId of serversWithJobs(state)) {
    const found = readServerJobs(state, serverId).find((row) => row.job_id === jobId);
    if (found !== undefined) return { ...found, server_id: found.server_id ?? serverId };
  }
  return undefined;
}
