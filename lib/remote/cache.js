/**
 * Content-addressed cache for remote reads.
 *
 * Purpose is narrow and honest: an offline `remote_read` may answer from here
 * with `stale: true`, and an online read that already holds the same version
 * can skip the body transfer. It is never used to make a mutation look applied.
 */

import { createHash } from "node:crypto";
import { chmodSync, mkdirSync, readFileSync, renameSync, statSync, unlinkSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { JsonlStore, stateRoot } from "./state.js";

const DEFAULT_MAX_BYTES = 512 * 1024 * 1024;
const KEEP_DAYS = 7 * 24 * 3600 * 1000;

export class ContentCache {
  constructor({ root = join(stateRoot(), "cache"), maxBytes = DEFAULT_MAX_BYTES } = {}) {
    this.root = root;
    this.blobDir = join(root, "blobs");
    this.indexFile = join(root, "index.jsonl");
    this.index = new JsonlStore(this.indexFile);
    this.maxBytes = Math.max(0, Number(maxBytes) || DEFAULT_MAX_BYTES);
    this.entries = new Map();
    this.totalBytes = 0;
    this.loaded = false;
  }

  ensure() {
    mkdirSync(this.blobDir, { recursive: true, mode: 0o700 });
    try {
      chmodSync(this.blobDir, 0o700);
    } catch { /* best effort */ }
  }

  key(serverId, path) {
    return `${serverId}\u0000${path}`;
  }

  load() {
    if (this.loaded) return;
    this.loaded = true;
    this.ensure();
    for (const row of this.index.readAll()) {
      if (typeof row.server !== "string" || typeof row.path !== "string" || typeof row.sha256 !== "string") continue;
      const size = Number(row.size) || 0;
      if (Date.now() - (Number(row.fetched_at) || 0) > KEEP_DAYS) continue;
      this.entries.set(this.key(row.server, row.path), row);
      this.totalBytes += size;
    }
  }

  blobPath(sha) {
    return join(this.blobDir, sha);
  }

  /** Return `{text, entry}` only when the requested version matches. */
  get(serverId, path, version) {
    this.load();
    const entry = this.entries.get(this.key(serverId, path));
    if (entry === undefined) return undefined;
    if (version !== undefined && entry.version !== version) return undefined;
    try {
      const info = statSync(this.blobPath(entry.sha256));
      if (!info.isFile() || info.size !== entry.size) return undefined;
      const text = readFileSync(this.blobPath(entry.sha256), "utf8");
      return { text, entry };
    } catch {
      return undefined;
    }
  }

  put(serverId, path, version, text, absPath) {
    this.load();
    if (typeof version !== "string" || version.length === 0) return;
    const data = Buffer.from(text, "utf8");
    const sha = createHash("sha256").update(data).digest("hex");
    try {
      this.ensure();
      const blob = this.blobPath(sha);
      try {
        statSync(blob);
      } catch {
        writeFileSync(blob, data, { mode: 0o600 });
      }
      const previous = this.entries.get(this.key(serverId, path));
      if (previous !== undefined) this.totalBytes -= Number(previous.size) || 0;
      const entry = {
        server: serverId,
        path,
        abs_path: absPath,
        version,
        sha256: sha,
        size: data.byteLength,
        fetched_at: Date.now()
      };
      this.entries.set(this.key(serverId, path), entry);
      this.totalBytes += data.byteLength;
      this.index.append(entry);
      this.prune();
    } catch {
      // A cache write must never fail the read it decorates.
    }
  }

  /** Drop oldest entries until the capacity target is met. */
  prune() {
    if (this.totalBytes <= this.maxBytes) return;
    const ordered = [...this.entries.entries()].sort((left, right) => (left[1].fetched_at ?? 0) - (right[1].fetched_at ?? 0));
    for (const [key, entry] of ordered) {
      if (this.totalBytes <= this.maxBytes) break;
      this.entries.delete(key);
      this.totalBytes -= Number(entry.size) || 0;
      try {
        unlinkSync(this.blobPath(entry.sha256));
      } catch { /* another entry may still share the blob */ }
    }
    const tmp = `${this.indexFile}.tmp-${process.pid}`;
    writeFileSync(tmp, [...this.entries.values()].map((entry) => JSON.stringify(entry)).join("\n") + "\n", { mode: 0o600 });
    renameSync(tmp, this.indexFile);
  }

  /** Cached entries for one server under a workspace root (abs paths). */
  list(serverId, root) {
    this.load();
    const prefix = String(root ?? "").replace(/\/+$/, "");
    const rows = [];
    for (const entry of this.entries.values()) {
      if (entry.server !== serverId) continue;
      const abs = entry.abs_path ?? entry.path;
      if (abs === prefix || abs.startsWith(`${prefix}/`)) rows.push({ ...entry, abs_path: abs });
    }
    return rows;
  }

  stats() {
    this.load();
    return { entries: this.entries.size, bytes: this.totalBytes, max_bytes: this.maxBytes, root: this.root };
  }
}

/** Resolve the absolute remote path a cache key uses (posix, no traversal). */
export function remoteAbsPath(root, path) {
  const cleanRoot = String(root ?? "").replace(/\/+$/, "");
  if (String(path ?? "").startsWith("/")) return String(path);
  const parts = [];
  for (const part of `${cleanRoot}/${String(path ?? "")}`.split("/")) {
    if (part === "" || part === ".") continue;
    if (part === "..") {
      parts.pop();
      continue;
    }
    parts.push(part);
  }
  return `/${parts.join("/")}`;
}
