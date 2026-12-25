/**
 * Draft patches that could not be applied yet.
 *
 * A draft is host-side only: the patch text plus the base versions seen when it
 * was captured (null when the server was unreachable). Applying it later is an
 * explicit `remote_patch outbox_id=...`, and a version/hunk conflict leaves the
 * draft in place instead of forcing it.
 */

export class Outbox {
  constructor({ state }) {
    this.state = state;
  }

  store(serverId) {
    return this.state.ledger(serverId, "outbox");
  }

  /** Pending drafts for one workspace, newest last. */
  pending(serverId, workspaceId) {
    const rows = this.store(serverId).readAll();
    const byId = new Map();
    for (const row of rows) {
      if (typeof row.id !== "string") continue;
      if (row.kind === "draft" && row.workspace === workspaceId) byId.set(row.id, row);
      else if (row.kind === "applied" || row.kind === "discarded") byId.delete(row.id);
    }
    return [...byId.values()];
  }

  add(serverId, draft) {
    this.store(serverId).append({ kind: "draft", ...draft });
    return draft;
  }

  close(serverId, id, kind, extra = {}) {
    this.store(serverId).append({ kind, id, ...extra, ts: new Date().toISOString() });
  }
}

/** Target paths from a unified diff (`+++ b/...`), deduplicated, in order. */
export function patchPaths(patch) {
  const paths = [];
  const seen = new Set();
  for (const line of String(patch ?? "").split("\n")) {
    const match = /^\+\+\+ (?:b\/)?(.+?)(?:\t.*)?$/.exec(line);
    if (match === null) continue;
    const candidate = match[1].trim();
    if (candidate.length === 0 || candidate === "/dev/null") continue;
    if (seen.has(candidate)) continue;
    seen.add(candidate);
    paths.push(candidate);
  }
  return paths;
}
