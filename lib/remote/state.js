/**
 * Local, human-readable state for the remote workspace: bindings and ledgers.
 *
 * P0 deliberately uses append-only JSONL under `$DSH_HOME/remote-workspace`
 * instead of `ctx.storageDomain`: it survives a DSH restart without a schema
 * migration, it can be inspected with `cat`, and a corrupt line is skipped
 * rather than taking the whole store down (the design's §六.3 contract).
 */

import { appendFileSync, chmodSync, existsSync, mkdirSync, readFileSync, readdirSync, renameSync, writeFileSync } from "node:fs";
import { homedir } from "node:os";
import { dirname, join } from "node:path";

export function dshHome() {
  const fromEnv = process.env.DSH_HOME;
  return typeof fromEnv === "string" && fromEnv.length > 0 ? fromEnv : join(homedir(), ".dsh");
}

export function stateRoot() {
  return join(dshHome(), "remote-workspace");
}

/** Filesystem-safe directory name for a server id. */
export function safeServerDir(serverId) {
  const cleaned = String(serverId ?? "").replace(/[^A-Za-z0-9._-]+/g, "_").replace(/^[._]+/, "");
  return cleaned.length > 0 ? cleaned.slice(0, 80) : "server";
}

function ensureDir(path) {
  mkdirSync(path, { recursive: true, mode: 0o700 });
  try {
    chmodSync(path, 0o700);
  } catch { /* best effort on platforms without chmod */ }
}

/** Append-only JSONL file with a tolerant reader. */
export class JsonlStore {
  constructor(file) {
    this.file = file;
    ensureDir(dirname(file));
  }

  append(row) {
    appendFileSync(this.file, `${JSON.stringify(row)}\n`, { mode: 0o600 });
    return row;
  }

  /** Atomically replace the whole file (purge compacts the bind ledger). */
  rewrite(rows) {
    const tmp = `${this.file}.tmp-${process.pid}`;
    const body = rows.map((row) => JSON.stringify(row)).join("\n");
    writeFileSync(tmp, body.length > 0 ? `${body}\n` : "", { mode: 0o600 });
    renameSync(tmp, this.file);
    return rows.length;
  }

  readAll({ onCorrupt } = {}) {
    let text;
    try {
      text = readFileSync(this.file, "utf8");
    } catch {
      return [];
    }
    const rows = [];
    let lineNumber = 0;
    for (const line of text.split("\n")) {
      lineNumber += 1;
      const trimmed = line.trim();
      if (trimmed.length === 0) continue;
      try {
        const parsed = JSON.parse(trimmed);
        if (parsed !== null && typeof parsed === "object") rows.push(parsed);
      } catch {
        onCorrupt?.(lineNumber);
      }
    }
    return rows;
  }
}

export class LocalState {
  constructor(root = stateRoot()) {
    this.root = root;
    ensureDir(root);
    this.bindings = new JsonlStore(join(root, "bindings.jsonl"));
    this.corruptBindings = 0;
  }

  /**
   * Sessions the host has archived. DSH keeps them in the durable workspace
   * registry (`workspace.json` under `$DSH_HOME/storages`); reading it here
   * keeps the panel from listing the dead bindings of archived sessions as if
   * they were live work. Missing or malformed registry => unknown (empty set).
   * A missing DSH_HOME is honoured as "no registry" so tests never read the
   * operator's real profile: only the explicit env value or ~/.dsh is used.
   */
  archivedSessionIds() {
    const file = join(dshHome(), "storages", "workspace.json");
    try {
      const parsed = JSON.parse(readFileSync(file, "utf8"));
      const ids = parsed?.global?.archivedSessionIds;
      return new Set(Array.isArray(ids) ? ids.filter((id) => typeof id === "string") : []);
    } catch {
      return new Set();
    }
  }

  /**
   * Remove stale workspace bindings: every binding whose session has been
   * archived, plus optional explicit workspace ids and/or whole unassigned
   * (`session: null`) rows. Returns the removed bindings so a caller can show
   * exactly what disappeared. Nothing is deleted when nothing matches.
   */
  purgeBindings({ archivedSessions = this.archivedSessionIds(), workspaceIds = [], dropUnassigned = false } = {}) {
    const wanted = new Set(Array.isArray(workspaceIds) ? workspaceIds.filter((id) => typeof id === "string" && id.length > 0) : []);
    if (wanted.size === 0 && dropUnassigned !== true && archivedSessions.size === 0) return [];
    const live = this.replayBindings();
    const removed = [];
    const kept = [];
    for (const binding of live) {
      const session = binding.session ?? null;
      const bySession = session !== null && archivedSessions.has(session);
      const byId = wanted.has(binding.workspace_id);
      const byUnassigned = dropUnassigned === true && session === null;
      if (bySession || byId || byUnassigned) removed.push(binding);
      else kept.push(binding);
    }
    if (removed.length > 0) {
      // Keep an audit trail of what housekeeping removed in a separate
      // append-only file, then compact the live ledger atomically to just the
      // surviving bind rows (the live file is the durable registry).
      const audit = new JsonlStore(join(this.root, "bindings-purged.jsonl"));
      for (const binding of removed) {
        audit.append({
          kind: "purged",
          session: binding.session ?? null,
          workspace_id: binding.workspace_id,
          server: binding.server,
          root: binding.root,
          created: new Date().toISOString(),
          reason: binding.session !== null && archivedSessions.has(binding.session) ? "archived-session" : "purge"
        });
      }
      this.bindings.rewrite(kept);
    }
    return removed;
  }

  /** One ledger per server; ops and jobs share the append-only discipline. */
  ledger(serverId, name = "ops") {
    return new JsonlStore(join(this.root, safeServerDir(serverId), "ledger", `${name}.jsonl`));
  }

  recordOp(serverId, record) {
    try {
      this.ledger(serverId, "ops").append(record);
    } catch {
      // Losing a ledger line must not fail the operation the user asked for;
      // the remote journal is the authority for reconciliation.
    }
  }

  /**
   * Newest operation rows across every server, for the panel's activity list.
   *
   * The per-server ledgers are the audit trail; this is a read-only projection
   * that never dials a server, so it still answers while offline.
   */
  recentOps(limit = 12) {
    let names;
    try {
      names = readdirSync(this.root, { withFileTypes: true });
    } catch {
      return [];
    }
    const rows = [];
    for (const entry of names) {
      if (!entry.isDirectory()) continue;
      const store = this.ledger(entry.name, "ops");
      if (!existsSync(store.file)) continue;
      for (const row of store.readAll()) {
        if (typeof row?.ts !== "string") continue;
        rows.push({ ...row, server_id: row.server_id ?? entry.name });
      }
    }
    rows.sort((left, right) => String(right.ts).localeCompare(String(left.ts)));
    return rows.slice(0, limit);
  }

  /**
   * Replay bindings per (session, workspace): two sessions may bind the same
   * workspace, and the older one must not be hidden by the newer one.
   */
  replayBindings() {
    const entries = new Map();
    const rows = this.bindings.readAll({ onCorrupt: () => { this.corruptBindings += 1; } });
    const keyOf = (row) => `${row.session ?? ""}\u0000${row.workspace_id}`;
    for (const row of rows) {
      if (typeof row.workspace_id !== "string") continue;
      if (row.kind === "unbind") {
        entries.delete(keyOf(row));
        continue;
      }
      if (row.kind === "bind" && typeof row.server === "string" && typeof row.root === "string") {
        entries.set(keyOf(row), row);
      }
    }
    return [...entries.values()];
  }
}

/** Atomic small-file write used by the cache index. */
export function writeJsonAtomic(path, value) {
  ensureDir(dirname(path));
  const tmp = `${path}.tmp-${process.pid}`;
  writeFileSync(tmp, `${JSON.stringify(value)}\n`, { mode: 0o600 });
  renameSync(tmp, path);
}
