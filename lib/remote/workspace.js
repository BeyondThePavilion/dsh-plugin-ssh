/**
 * Session-scoped workspace bindings.
 *
 * A binding is the only thing that gives a `remote_*` tool a root to enforce:
 * `{server, root}` plus the writable subset. It is persisted as one JSONL line
 * per bind/unbind so a DSH restart does not lose which server a session was
 * working on.
 */

import { createHash } from "node:crypto";
import { remoteError } from "./protocol.js";

export function workspaceId(serverId, root) {
  const digest = createHash("sha256").update(`${serverId}\n${root}`).digest("hex").slice(0, 10);
  return `ws-${digest}`;
}

export class WorkspaceRegistry {
  constructor({ state }) {
    this.state = state;
  }

  all() {
    return this.state.replayBindings()
      .slice()
      .sort((left, right) => String(left.created ?? "").localeCompare(String(right.created ?? "")));
  }

  list(sessionId) {
    const rows = this.all();
    if (sessionId === undefined) return rows;
    return rows.filter((row) => row.session === sessionId || row.session === null || row.session === undefined);
  }

  /** Resolve by id/label, else the newest binding for the session. */
  find({ workspace, sessionId } = {}) {
    const rows = this.list(sessionId);
    if (typeof workspace === "string" && workspace.trim().length > 0) {
      const key = workspace.trim();
      const byId = rows.find((row) => row.workspace_id === key);
      if (byId !== undefined) return { ok: true, binding: byId };
      const byLabel = rows.filter((row) => row.label === key).pop();
      if (byLabel !== undefined) return { ok: true, binding: byLabel };
      return {
        ok: false,
        ...remoteError("REMOTE_NO_WORKSPACE", `没有这个工作区：${key}。用 remote_workspace op=list 查看。`)
      };
    }
    const forSession = rows.filter((row) => row.session === sessionId);
    const chosen = (forSession.length > 0 ? forSession : rows).pop();
    if (chosen === undefined) {
      return {
        ok: false,
        ...remoteError("REMOTE_NO_WORKSPACE", "本会话还没有绑定远程工作区。先 remote_workspace op=bind server=<id> root=<绝对路径>。")
      };
    }
    return { ok: true, binding: chosen };
  }

  bind({ sessionId, serverId, serverName, root, label, capabilities }) {
    const now = new Date().toISOString();
    const workspace = workspaceId(serverId, root);
    const wantedLabel = typeof label === "string" && label.trim().length > 0 ? label.trim() : `${serverName || serverId}:${root}`;
    // One live binding per (session, workspace): the same server+root bound
    // again is the same workspace, so a different display label must rewrite
    // it, not shadow it with a second row (that duplication is how the ledger
    // grew one entry per re-bind).
    const existing = this.all().find((row) => row.session === (sessionId ?? null)
      && row.workspace_id === workspace);
    if (existing !== undefined) {
      if (existing.label === wantedLabel && existing.root === root) return existing;
      const record = { ...existing, root, roots: [root], writable_roots: [root], label: wantedLabel,
        server_name: serverName, capabilities: capabilities ?? existing.capabilities, created: now };
      this.state.bindings.append(record);
      return record;
    }
    const record = {
      kind: "bind",
      session: sessionId ?? null,
      workspace_id: workspace,
      server: serverId,
      server_name: serverName,
      root,
      roots: [root],
      writable_roots: [root],
      label: wantedLabel,
      capabilities: capabilities ?? undefined,
      created: now
    };
    this.state.bindings.append(record);
    return record;
  }

  /**
   * Bindings whose owning session has been archived. Archived sessions are
   * dead work: their bindings are what the panel kept listing forever.
   */
  archived(sessionIds = this.state.archivedSessionIds()) {
    if (!(sessionIds instanceof Set) || sessionIds.size === 0) return [];
    return this.all().filter((row) => typeof row.session === "string" && sessionIds.has(row.session));
  }

  /** Drop archived-session bindings (and optional explicit workspace ids). */
  purge({ workspaceIds, dropUnassigned = false } = {}) {
    const removed = this.state.purgeBindings({ workspaceIds, dropUnassigned, archivedSessions: this.state.archivedSessionIds() });
    return removed;
  }

  /**
   * Exact removal for the panel: the caller names the binding's own session
   * (it may be an archived session or another live session), so no search
   * falls back to "newest binding for me". Never touches remote files.
   */
  unbindExact({ workspaceId, session }) {
    if (typeof workspaceId !== "string" || workspaceId.length === 0) return { ok: false, code: "REMOTE_INVALID_ARGUMENT", message: "workspace 不能为空。" };
    const binding = this.all().find((row) => row.workspace_id === workspaceId
      && (session === undefined || (row.session ?? null) === (session ?? null)));
    if (binding === undefined) {
      return { ok: false, ...remoteError("REMOTE_NO_WORKSPACE", `没有这个工作区：${workspaceId}。`) };
    }
    this.state.bindings.append({
      kind: "unbind",
      session: binding.session ?? null,
      workspace_id: binding.workspace_id,
      server: binding.server,
      root: binding.root,
      created: new Date().toISOString(),
      reason: "panel-unbind"
    });
    return { ok: true, binding };
  }

  unbind({ sessionId, workspace }) {
    const found = this.find({ workspace, sessionId });
    if (found.ok !== true) return found;
    const binding = found.binding;
    this.state.bindings.append({
      kind: "unbind",
      session: sessionId ?? null,
      workspace_id: binding.workspace_id,
      server: binding.server,
      root: binding.root,
      created: new Date().toISOString()
    });
    return { ok: true, binding };
  }
}

/** Presentation row shared by `bind` / `list` / `status`. */
export function describeBinding(binding, status) {
  return {
    workspace_id: binding.workspace_id,
    server: binding.server,
    server_name: binding.server_name,
    root: binding.root,
    label: binding.label,
    session: binding.session ?? null,
    created: binding.created,
    ...(status === undefined ? {} : { status })
  };
}
