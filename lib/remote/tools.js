/**
 * The `remote_*` tool surface (P0).
 *
 * Every tool is host-plane only: no preset change, no `ctx.fs`/`ctx.shell`
 * provider, no native-tool replacement. What makes the tools trustworthy is
 * underneath them: the runner owns path scope, versions, locks and atomic
 * publication; this layer owns DSH-visible behaviour (schema, rendering, cache,
 * ledger, offline honesty).
 *
 * Result contract: `{ok: true, ...}` or `{ok: false, code: "REMOTE_*", message,
 * hint?}`. See lib/remote/protocol.js for error hints.
 */

import { createHash } from "node:crypto";
import { closeSync, createReadStream, existsSync, openSync, readSync, renameSync, statSync, unlinkSync, writeSync } from "node:fs";
import { defineTool } from "@deepseek-ai/dsh-tools";
import { ContentCache, remoteAbsPath } from "./cache.js";
import {
  BATCH_READ_MAX,
  DEFAULT_READ_BYTES,
  MAX_WRITE_BYTES,
  READ_LIMIT,
  isMutation,
  newOpId,
  remoteError,
  withHint
} from "./protocol.js";
import { RunnerClient } from "./runner-client.js";
import { Outbox, patchPaths } from "./outbox.js";
import { LocalState } from "./state.js";
import { WorkspaceRegistry, describeBinding } from "./workspace.js";

const RESULT_SCHEMA = {
  type: "object",
  additionalProperties: true,
  properties: {
    ok: { type: "boolean" },
    code: { type: "string" },
    message: { type: "string" }
  }
};

const renderValue = (_args, value) => [{ type: "text", text: JSON.stringify(value) }];
const presentCall = (title, kind, rawInput) => ({
  card: "generic",
  title,
  kind,
  ...(rawInput === undefined ? {} : { rawInput })
});

const DENY_ROOTS = new Set(["/", "/etc", "/proc", "/sys", "/dev", "/boot", "/usr", "/bin", "/sbin", "/lib", "/lib64", "/var"]);

function posixDirname(path) {
  const trimmed = String(path).replace(/\/+$/, "");
  const index = trimmed.lastIndexOf("/");
  if (index <= 0) return "/";
  return trimmed.slice(0, index);
}

function normalizeRoot(raw) {
  const root = String(raw ?? "").trim();
  if (root.length === 0) return { error: remoteError("REMOTE_ROOT_INVALID", "root 不能为空。") };
  if (!root.startsWith("/")) return { error: remoteError("REMOTE_ROOT_INVALID", "root 必须是远端绝对路径。") };
  if (/\x00/.test(root)) return { error: remoteError("REMOTE_ROOT_INVALID", "root 含 NUL 字节。") };
  const normalized = root.length > 1 ? root.replace(/\/+$/, "") : root;
  if (DENY_ROOTS.has(normalized)) {
    return { error: remoteError("REMOTE_ROOT_INVALID", `不允许把 ${normalized} 绑定为工作区根；请选一个项目目录。`) };
  }
  return { root: normalized, parent: posixDirname(normalized) };
}

/** Page one already-fetched text, using the same numbering as a live read. */
function pageText(text, offset, limit, maxBytes) {
  const lines = text.split("\n");
  if (lines.length > 0 && lines[lines.length - 1] === "") lines.pop();
  const page = lines.slice(offset - 1, offset - 1 + limit);
  let content = page.join("\n") + (page.length > 0 ? "\n" : "");
  let truncated = offset - 1 + page.length < lines.length;
  let nextOffset = truncated ? offset + page.length : undefined;
  if (Buffer.byteLength(content) > maxBytes) {
    content = content.slice(0, maxBytes);
    const cut = content.lastIndexOf("\n");
    if (cut >= 0) content = content.slice(0, cut + 1);
    nextOffset = offset + Math.max(1, content.split("\n").length - 1);
    truncated = true;
  }
  return { content, total_lines: lines.length, truncated, next_offset: nextOffset };
}

function numberLines(content, offset) {
  if (content === "") return "";
  const lines = content.replace(/\n$/, "").split("\n");
  return lines.map((line, index) => `${offset + index}: ${line}`).join("\n") + (content.endsWith("\n") ? "\n" : "");
}

function jsonSafe(value) {
  return JSON.parse(JSON.stringify(value));
}

/**
 * Per-file facts a conflict report needs: the first hunk's header and its
 * removed lines. The runner stays the authority on whether a hunk applies —
 * this only explains *why* it stopped applying.
 */
function draftHunks(patch) {
  const files = new Map();
  let current;
  let inFirstHunk = false;
  for (const line of String(patch ?? "").split("\n")) {
    const header = /^\+\+\+ (?:b\/)?(\S+)/.exec(line);
    if (header !== null) {
      current = header[1] === "/dev/null" ? undefined : { path: header[1], header: undefined, oldStart: undefined, removed: [] };
      inFirstHunk = false;
      if (current !== undefined) files.set(current.path, current);
      continue;
    }
    if (current === undefined) continue;
    const hunk = /^@@ -(\d+)(?:,\d+)? \+\d+(?:,\d+)? @@/.exec(line);
    if (hunk !== null) {
      if (current.header === undefined) {
        current.header = line;
        current.oldStart = Number(hunk[1]);
        inFirstHunk = true;
      } else {
        inFirstHunk = false;
      }
      continue;
    }
    if (inFirstHunk && current.removed.length < 12 && line.startsWith("-") && !line.startsWith("---")) {
      current.removed.push(line.slice(1));
    }
  }
  return files;
}

/**
 * Compare a draft's recorded base versions with what the server has now.
 *
 * @returns per-path rows, or undefined when the versions could not be read
 * (then the runner's own rejection is the only authority left).
 */
async function draftPreflight(target, draft, callOp) {
  const paths = Array.isArray(draft.paths) && draft.paths.length > 0 ? draft.paths : patchPaths(draft.patch);
  if (paths.length === 0) return [];
  const base = draft.base_versions !== null && typeof draft.base_versions === "object" ? draft.base_versions : null;
  const hashes = await callOp(target, "fs.hash", { paths }, { timeoutMs: 30000 }).catch(() => undefined);
  if (hashes === undefined || hashes.ok !== true) return undefined;
  const byPath = new Map((hashes.result?.entries ?? []).map((entry) => [entry.path, entry]));
  return paths.map((path) => {
    const entry = byPath.get(path);
    const exists = entry?.exists === true;
    const current = typeof entry?.version === "string" ? entry.version : undefined;
    const expected = base === null ? undefined : base[path];
    let status;
    if (base === null) status = exists ? "unverified" : "missing";
    else if (!exists) status = "deleted";
    else if (expected === undefined) status = "new-file";
    else if (current === expected) status = "clean";
    else status = "stale";
    return {
      path,
      status,
      ...(expected === undefined ? {} : { expected }),
      ...(current === undefined ? {} : { current })
    };
  });
}

/** Draft hunk + current region for the files that block the apply. */
async function draftConflicts(target, draft, files, callOp) {
  const hunks = draftHunks(draft.patch);
  const conflicts = [];
  for (const file of files) {
    if (conflicts.length >= 3) break;
    const hunk = hunks.get(file.path);
    const detail = { path: file.path, status: file.status };
    if (file.expected !== undefined) detail.expected = file.expected;
    if (file.current !== undefined) detail.current = file.current;
    if (hunk !== undefined) {
      if (hunk.header !== undefined) detail.draft_hunk = hunk.header;
      if (hunk.removed.length > 0) detail.draft_removed = hunk.removed;
      // Where the draft expected its first hunk, the file now says something
      // else: show that region instead of asking the model to re-read blind.
      if (file.status === "stale" && typeof hunk.oldStart === "number") {
        const offset = Math.max(1, hunk.oldStart - 2);
        const read = await callOp(target, "fs.read", { path: file.path, offset, limit: 10, max_bytes: 8192 }, { timeoutMs: 20000 })
          .catch(() => undefined);
        if (read?.ok === true) {
          detail.current_region = { offset, text: String(read.result?.content ?? "").slice(0, 2000) };
        }
      }
    }
    conflicts.push(detail);
  }
  return conflicts;
}


/** Minimal glob matcher for the cache-scope fallbacks (`*`, `**`, `?`). */
function globToRegExp(glob) {
  let out = "^";
  const source = String(glob ?? "");
  for (let index = 0; index < source.length; index += 1) {
    const ch = source[index];
    if (ch === "*") {
      if (source[index + 1] === "*") {
        out += ".*";
        index += 1;
      } else {
        out += "[^/]*";
      }
    } else if (ch === "?") {
      out += "[^/]";
    } else if ("\\^$.*+?()[]{}|".includes(ch)) {
      out += `\\${ch}`;
    } else {
      out += ch;
    }
  }
  return new RegExp(`${out}$`);
}

function matchesAnyGlob(value, patterns) {
  return patterns.some((pattern) => globToRegExp(pattern).test(value));
}

const CACHE_SCAN_LIMIT = 500;

function cacheFiles(target, cache) {
  const root = String(target.binding.root).replace(/\/+$/, "");
  const files = [];
  for (const entry of cache.list(target.server.id, root)) {
    const abs = entry.abs_path ?? entry.path;
    if (abs === root) continue;
    files.push({ ...entry, abs_path: abs, rel: abs.slice(root.length + 1) });
  }
  return files.slice(0, CACHE_SCAN_LIMIT);
}

function baseName(rel) {
  const index = rel.lastIndexOf("/");
  return index < 0 ? rel : rel.slice(index + 1);
}

function cachedGrep(target, args, offset, maxResults, cache) {
  let regex;
  try {
    regex = new RegExp(String(args.pattern ?? ""), args.case_sensitive === true ? "" : "i");
  } catch {
    return remoteError("REMOTE_INVALID_PATTERN", "正则无效。");
  }
  const include = Array.isArray(args.include) ? args.include : [];
  const exclude = Array.isArray(args.exclude) ? args.exclude : [];
  const context = Math.min(10, Math.max(0, Number(args.context ?? 0) || 0));
  const matches = [];
  let total = 0;
  for (const file of cacheFiles(target, cache)) {
    const name = baseName(file.rel);
    if (include.length > 0 && !matchesAnyGlob(file.rel, include) && !matchesAnyGlob(name, include)) continue;
    if (exclude.length > 0 && (matchesAnyGlob(file.rel, exclude) || matchesAnyGlob(name, exclude))) continue;
    const hit = cache.get(target.server.id, file.abs_path, file.version);
    if (hit === undefined) continue;
    const lines = hit.text.split("\n");
    for (let index = 0; index < lines.length; index += 1) {
      const found = regex.exec(lines[index]);
      if (found === null) continue;
      total += 1;
      if (total <= offset || matches.length >= maxResults) continue;
      const entry = { path: file.rel, line: index + 1, col: found.index + 1, text: lines[index].slice(0, 2000) };
      if (context > 0) {
        entry.before = lines.slice(Math.max(0, index - context), index).map((line) => line.slice(0, 2000));
        entry.after = lines.slice(index + 1, index + 1 + context).map((line) => line.slice(0, 2000));
      }
      matches.push(entry);
    }
  }
  return {
    ok: true,
    workspace: target.binding.workspace_id,
    server: target.server.id,
    matches,
    total,
    truncated: total > offset + matches.length,
    scope: "cache",
    stale: true,
    backend: "cache",
    note: "离线：只搜索本地缓存过的文件；结果可能过期。"
  };
}

function cachedGlob(target, args, maxResults, cache) {
  const pattern = String(args.pattern ?? "");
  const byBasename = !pattern.includes("/");
  const prefix = typeof args.path === "string" && args.path !== "." ? String(args.path).replace(/\/+$/, "") : "";
  const rows = [];
  for (const file of cacheFiles(target, cache)) {
    if (prefix.length > 0 && file.rel !== prefix && !file.rel.startsWith(`${prefix}/`)) continue;
    const subject = byBasename ? baseName(file.rel) : file.rel;
    if (!globToRegExp(pattern).test(subject)) continue;
    rows.push({ path: file.rel, size: file.size, mtime: new Date(file.fetched_at).toISOString(), fetched_at: file.fetched_at });
  }
  rows.sort((left, right) => right.fetched_at - left.fetched_at);
  return {
    ok: true,
    workspace: target.binding.workspace_id,
    server: target.server.id,
    paths: rows.slice(0, maxResults).map((row) => row.path),
    entries: rows.slice(0, maxResults),
    total: rows.length,
    truncated: rows.length > maxResults,
    scope: "cache",
    stale: true,
    backend: "cache",
    note: "离线：只列出本地缓存过的文件；结果可能过期。"
  };
}

function cachedList(target, args, cache) {
  const depth = Math.min(8, Math.max(1, Number(args.depth ?? 1) || 1));
  const limit = Math.min(1000, Math.max(1, Number(args.limit ?? 200) || 200));
  const dirsOnly = args.dirs_only === true;
  const includeHidden = args.include_hidden !== false;
  const rawPath = typeof args.path === "string" ? args.path : ".";
  const relRoot = rawPath === "." ? "" : rawPath.replace(/^\.\//, "").replace(/\/+$/, "");
  const prefix = relRoot.length > 0 ? `${relRoot}/` : "";
  const byPath = new Map();
  for (const file of cacheFiles(target, cache)) {
    if (prefix.length > 0 && !file.rel.startsWith(prefix)) continue;
    const remainder = prefix.length > 0 ? file.rel.slice(prefix.length) : file.rel;
    if (remainder.length === 0) continue;
    const parts = remainder.split("/");
    let current = "";
    for (let index = 0; index < parts.length && index < depth; index += 1) {
      const part = parts[index];
      if (!includeHidden && part.startsWith(".")) break;
      current = current.length === 0 ? part : `${current}/${part}`;
      const path = relRoot.length > 0 ? `${relRoot}/${current}` : current;
      const isFile = index === parts.length - 1;
      if (!byPath.has(path)) {
        byPath.set(path, {
          path,
          name: part,
          type: isFile ? "file" : "dir",
          size: isFile ? file.size : 0,
          mtime: new Date(file.fetched_at).toISOString(),
          mode: null
        });
      }
    }
  }
  let entries = [...byPath.values()].sort((left, right) => left.path.localeCompare(right.path));
  if (dirsOnly) entries = entries.filter((entry) => entry.type === "dir");
  return {
    ok: true,
    workspace: target.binding.workspace_id,
    server: target.server.id,
    entries: entries.slice(0, limit),
    truncated: entries.length > limit,
    depth,
    scope: "cache",
    stale: true,
    backend: "cache",
    note: "离线：只列出本地缓存过的条目；结果可能过期。"
  };
}

export function registerRemoteTools({ ctx, config, findServer, resolveSecret, serversNow, log, runnerClient }) {
  const state = new LocalState();
  const cache = new ContentCache({ maxBytes: Math.max(0, Number(config?.remoteCacheMaxMb ?? 512)) * 1024 * 1024 });
  const registry = new WorkspaceRegistry({ state });
  const outbox = new Outbox({ state });
  const runner = runnerClient ?? new RunnerClient({ ctx, config, log });
  const logger = log ?? ctx.logger;

  const sessionOf = (exec_) => exec_?.agent?.session?.id;

  async function resolveTarget(args, exec_, { explicitServer } = {}) {
    const sessionId = sessionOf(exec_);
    let binding;
    if (typeof explicitServer === "string" && explicitServer.trim().length > 0) {
      const server = findServer(explicitServer);
      if (server === undefined) {
        return { error: withHint(remoteError("REMOTE_UNKNOWN_SERVER", `没有匹配的服务器 ${JSON.stringify(explicitServer)}。用 ssh_hosts 查看。`)) };
      }
      const auth = await resolveSecret(server);
      if (auth.error !== undefined) {
        return { error: remoteError("REMOTE_CREDENTIAL", auth.error.message) };
      }
      return { server, secret: auth.secret, binding: undefined, sessionId };
    }
    const resolved = registry.find({ workspace: args.workspace, sessionId });
    if (resolved.ok !== true) return { error: withHint(resolved) };
    binding = resolved.binding;
    const server = findServer(binding.server);
    if (server === undefined) {
      return { error: withHint(remoteError("REMOTE_UNKNOWN_SERVER", `绑定的服务器 ${binding.server} 已不在配置里。用 ssh_hosts 查看，或重新 bind。`)) };
    }
    const auth = await resolveSecret(server);
    if (auth.error !== undefined) {
      return { error: remoteError("REMOTE_CREDENTIAL", auth.error.message) };
    }
    return { binding, server, secret: auth.secret, sessionId };
  }

  async function ensureRunner(target, { fresh = false } = {}) {
    const ensured = await runner.ensure(target.server, { secret: target.secret, fresh });
    if (ensured.ok !== true) return { error: withHint(ensured) };
    return { hello: ensured.hello };
  }

  function buildRequest(target, op, params) {
    const request = { op };
    if (target.binding !== undefined) {
      request.workspace = target.binding.workspace_id;
      request.roots = target.binding.roots;
      request.writable_roots = target.binding.writable_roots;
    }
    for (const [key, value] of Object.entries(params)) {
      if (value !== undefined) request[key] = value;
    }
    return request;
  }

  async function callOp(target, op, params, { mutation = false, timeoutMs } = {}) {
    const request = buildRequest(target, op, params);
    return await runner.callRaw(target.server, request, {
      secret: target.secret,
      mutation,
      timeoutMs: timeoutMs ?? (mutation ? 60000 : 40000)
    });
  }

  function ledger(target, op, params, response, startedAt) {
    if (target.binding === undefined) return;
    try {
      state.recordOp(target.binding.server, {
        op_id: params.op_id ?? null,
        kind: op,
        workspace: target.binding.workspace_id,
        path: params.path ?? params.dest ?? null,
        expected: params.expected ?? null,
        state: response.ok === true ? "applied" : (response.code === "REMOTE_UNCERTAIN" ? "uncertain" : "failed"),
        code: response.ok === true ? null : response.code,
        session: target.sessionId ?? null,
        ts: new Date().toISOString(),
        duration_ms: Date.now() - startedAt
      });
    } catch {
      /* the ledger is an audit trail, never a failure mode */
    }
  }

  /* ------------------------------------------------------------------ */
  /* remote_workspace                                                    */
  /* ------------------------------------------------------------------ */

  ctx.tools.register(defineTool({
    name: "remote_workspace",
    description: "绑定/查看远程工作区（远程文件、搜索、Git、传输都以它为根）。op=bind 会自动部署远端 runner 并返回能力矩阵；绑定按会话保存，之后的 remote_* 默认用它。",
    parameters: {
      op: { type: "string", required: true, description: "bind / list / status / unbind / prune。" },
      server: { type: "string", description: "bind 必填：ssh_hosts 里的服务器 id 或名称。" },
      root: { type: "string", description: "bind 必填：远端绝对路径，须已存在且为目录。" },
      label: { type: "string", description: "可选显示名，如「det 项目」。同一会话对同一 server+root 再次 bind 只更新这条绑定，不新增重复工作区。" },
      workspace: { type: "string", description: "status/unbind 的目标工作区 id；缺省用本会话最近绑定。" },
      drop_unassigned: { type: "boolean", description: "prune 可选：同时移除无会话归属的旧绑定。" }
    },
    output: { schema: RESULT_SCHEMA, render: renderValue },
    async execute(args, exec_) {
      const op = String(args.op ?? "").trim().toLowerCase();
      const sessionId = sessionOf(exec_);
      if (op === "bind") {
        const normalized = normalizeRoot(args.root);
        if (normalized.error !== undefined) return normalized.error;
        const server = findServer(args.server);
        if (server === undefined) {
          return withHint(remoteError("REMOTE_UNKNOWN_SERVER", `没有匹配的服务器 ${JSON.stringify(args.server)}。用 ssh_hosts 查看。`));
        }
        const auth = await resolveSecret(server);
        if (auth.error !== undefined) return remoteError("REMOTE_CREDENTIAL", auth.error.message);
        // The runner is deployed/verified before the root is probed: the probe
        // itself needs the runner, and a bind is the natural install point.
        const ensured = await runner.ensure(server, { secret: auth.secret, fresh: true });
        if (ensured.ok !== true) return withHint(ensured);
        // The root itself is validated through its parent: a root is never
        // inside itself, and this works before any binding exists.
        const bootstrap = { server, secret: auth.secret, binding: undefined, sessionId };
        const stat = await callOp(bootstrap, "fs.stat", { path: normalized.root, roots: [normalized.parent] }, { timeoutMs: 30000 });
        if (stat.ok !== true) {
          const code = stat.code === "REMOTE_NOT_FOUND" || stat.code === "REMOTE_SCOPE_DENIED" ? "REMOTE_ROOT_INVALID" : stat.code;
          return withHint(remoteError(code, stat.message ?? "无法校验工作区根。", stat.detail));
        }
        const entry = stat.result?.entries?.[0];
        if (entry === undefined || entry.exists === false) {
          return withHint(remoteError("REMOTE_ROOT_INVALID", `工作区根不存在：${normalized.root}`));
        }
        if (entry.type !== "dir") {
          return withHint(remoteError("REMOTE_ROOT_INVALID", `工作区根不是目录：${normalized.root}（类型 ${entry.type}）`));
        }
        const binding = registry.bind({
          sessionId,
          serverId: server.id,
          serverName: server.name,
          root: normalized.root,
          label: args.label,
          capabilities: ensured.hello?.features
        });
        return {
          ok: true,
          workspace_id: binding.workspace_id,
          workspace: describeBinding(binding, "online"),
          server: server.id,
          root: binding.root,
          roots: binding.roots,
          writable_roots: binding.writable_roots,
          runner: {
            version: ensured.hello?.runner,
            protocol: ensured.hello?.protocol,
            python: ensured.hello?.python,
            sha256: ensured.hello?.runner_sha256,
            deployed: ensured.deployed === true
          },
          capabilities: ensured.hello?.features,
          limits: ensured.hello?.limits,
          note: "之后可直接 remote_read / remote_write / remote_grep 等；覆盖已存在文件前先 remote_read 取 version。"
        };
      }
      if (op === "list") {
        const rows = registry.list(sessionId).map((binding) => describeBinding(binding));
        return { ok: true, count: rows.length, workspaces: rows };
      }
      if (op === "status") {
        const resolved = registry.find({ workspace: args.workspace, sessionId });
        if (resolved.ok !== true) {
          if (args.workspace === undefined) {
            return {
              ok: true,
              bound: false,
              workspaces: registry.list(sessionId).map((binding) => describeBinding(binding)),
              hint: "还没有绑定工作区。用 remote_workspace op=bind server=<id> root=<绝对路径>。"
            };
          }
          return withHint(resolved);
        }
        const binding = resolved.binding;
        const server = findServer(binding.server);
        if (server === undefined) return withHint(remoteError("REMOTE_UNKNOWN_SERVER", `绑定的服务器 ${binding.server} 不在配置里。`));
        const auth = await resolveSecret(server);
        if (auth.error !== undefined) return remoteError("REMOTE_CREDENTIAL", auth.error.message);
        const target = { server, secret: auth.secret, binding, sessionId };
        const ensured = await runner.ensure(server, { secret: auth.secret });
        const status = ensured.ok === true ? "online" : (ensured.code === "REMOTE_OFFLINE" ? "offline" : "degraded");
        return {
          ok: true,
          bound: true,
          workspace: describeBinding(binding, status),
          server: server.id,
          connection: status,
          ...(ensured.ok === true
            ? {
              runner: { version: ensured.hello?.runner, python: ensured.hello?.python },
              capabilities: ensured.hello?.features,
              limits: ensured.hello?.limits
            }
            : { error: { code: ensured.code, message: ensured.message, hint: ensured.hint } }),
          cache: cache.stats(),
          drafts: outbox.pending(server.id, binding.workspace_id).length,
          note: status === "online" ? "连接正常。" : "连接不可用：读会走缓存并标 stale，写会被拒绝。"
        };
      }
      if (op === "unbind") {
        const removed = registry.unbind({ sessionId, workspace: args.workspace });
        if (removed.ok !== true) return withHint(removed);
        return { ok: true, removed: describeBinding(removed.binding), note: "绑定已移除；已缓存内容仍可读（标 stale），但不能再操作该根。" };
      }
      if (op === "prune") {
        // Housekeeping: archived sessions cannot come back to use their old
        // bindings, so replaying them only bloats the panel and the ledger.
        const removed = registry.purge({
          workspaceIds: typeof args.workspace === "string" && args.workspace.trim().length > 0 ? [args.workspace.trim()] : [],
          dropUnassigned: args.drop_unassigned === true
        });
        return {
          ok: true,
          removed: removed.map((binding) => describeBinding(binding)),
          count: removed.length,
          note: removed.length === 0
            ? "没有可清理的归档会话绑定。"
            : "已移除归档会话的旧工作区绑定；本会话自己的绑定不受影响，可用 op=list 查看。"
        };
      }
      return remoteError("REMOTE_INVALID_ARGUMENT", `未知 op：${op}。可用 bind / list / status / unbind / prune。`);
    },
    presentCall: (args) => presentCall("远程工作区", "read", args.op ?? args.server)
  }));

  /* ------------------------------------------------------------------ */
  /* remote_read                                                         */
  /* ------------------------------------------------------------------ */

  function formatReadFile(result, offset, cached, stale) {
    return jsonSafe({
      ok: true,
      path: result.path,
      version: result.version,
      size: result.size,
      mtime: result.mtime,
      weak: result.weak === true,
      content: numberLines(result.content, offset),
      total_lines: result.total_lines,
      next_offset: result.next_offset ?? undefined,
      truncated: result.truncated === true,
      ...(result.long_line_truncated === true ? { long_line_truncated: true } : {}),
      ...(result.non_utf8 === true ? { non_utf8: true } : {}),
      cached,
      stale,
      backend: "runner"
    });
  }

  async function readOne(target, relativePath, { offset, limit, maxBytes, skipKnown = false }) {
    const absolute = remoteAbsPath(target.binding.root, relativePath);
    const cachedEntry = skipKnown === true ? undefined : cache.get(target.server.id, absolute);
    const params = {
      path: relativePath,
      offset,
      limit,
      max_bytes: maxBytes,
      ...(cachedEntry === undefined ? {} : { known_version: cachedEntry.entry.version })
    };
    const response = await callOp(target, "fs.read", params);
    if (response.ok === true) {
      const result = response.result;
      if (result?.unchanged === true && cachedEntry !== undefined) {
        const page = pageText(cachedEntry.text, offset, limit, maxBytes);
        return formatReadFile({
          path: absolute,
          version: result.version,
          size: result.size,
          mtime: new Date(cachedEntry.entry.fetched_at).toISOString(),
          weak: result.weak,
          content: page.content,
          total_lines: page.total_lines,
          next_offset: page.next_offset,
          truncated: page.truncated
        }, offset, true, false);
      }
      if (result?.unchanged === true) {
        // Cache entry disappeared between the lookup and the answer: re-read.
        return await readOne(target, relativePath, { offset, limit, maxBytes, skipKnown: true });
      }
      if (
        offset === 1
        && result.truncated !== true
        && result.non_utf8 !== true
        && typeof result.version === "string"
        && typeof result.content === "string"
      ) {
        cache.put(target.server.id, absolute, result.version, result.content, absolute);
      }
      return formatReadFile({ ...result, path: result.path ?? absolute }, offset, false, false);
    }
    if (response.code === "REMOTE_OFFLINE" || response.code === "REMOTE_TRANSPORT") {
      const entry = cache.get(target.server.id, absolute);
      if (entry !== undefined) {
        const page = pageText(entry.text, offset, limit, maxBytes);
        return {
          ...formatReadFile({
            path: absolute,
            version: entry.entry.version,
            size: entry.entry.size,
            mtime: new Date(entry.entry.fetched_at).toISOString(),
            weak: false,
            content: page.content,
            total_lines: page.total_lines,
            next_offset: page.next_offset,
            truncated: page.truncated
          }, offset, true, true),
          offline: true,
          notice: `离线缓存：版本 ${entry.entry.version}，抓取于 ${new Date(entry.entry.fetched_at).toISOString()}；内容可能已过期。`
        };
      }
    }
    return { ok: false, ...response };
  }

  ctx.tools.register(defineTool({
    name: "remote_read",
    description: "读取远程工作区里的文本文件：返回内容、sha256 版本（覆盖写/编辑要回传它）、总行数；大文件按 offset/limit 分页且不静默截断。离线时返回缓存并标 stale。",
    parameters: {
      path: { type: "string", description: "工作区相对路径或远端绝对路径（须在绑定根内）。" },
      paths: { type: "array", items: { type: "string" }, description: `批量读取（≤${BATCH_READ_MAX} 个），与 path 二选一。` },
      offset: { type: "number", description: "起始行号（从 1 开始），默认 1。" },
      limit: { type: "number", description: `最多行数，默认 ${READ_LIMIT}、上限 ${READ_LIMIT}。` },
      max_bytes: { type: "number", description: `单文件字节上限，默认 ${DEFAULT_READ_BYTES}。` },
      workspace: { type: "string", description: "可选：指定工作区 id；缺省用本会话最近绑定。" }
    },
    output: { schema: RESULT_SCHEMA, render: renderValue },
    async execute(args, exec_) {
      const offset = Math.max(1, Math.floor(Number(args.offset ?? 1)) || 1);
      const limit = Math.min(READ_LIMIT, Math.max(1, Math.floor(Number(args.limit ?? READ_LIMIT)) || READ_LIMIT));
      const maxBytes = Math.min(4 * 1024 * 1024, Math.max(1024, Math.floor(Number(args.max_bytes ?? DEFAULT_READ_BYTES)) || DEFAULT_READ_BYTES));
      const target = await resolveTarget(args, exec_);
      if (target.error !== undefined) return target.error;
      const ensured = await ensureRunner(target);
      if (ensured.error !== undefined) {
        // A runner problem still allows a cached answer.
        const paths = Array.isArray(args.paths) ? args.paths : (typeof args.path === "string" ? [args.path] : []);
        const fallback = [];
        for (const item of paths) {
          const absolute = remoteAbsPath(target.binding.root, item);
          const entry = cache.get(target.server.id, absolute);
          if (entry !== undefined) {
            const page = pageText(entry.text, offset, limit, maxBytes);
            fallback.push({
              ok: true,
              path: absolute,
              version: entry.entry.version,
              content: numberLines(page.content, offset),
              total_lines: page.total_lines,
              next_offset: page.next_offset,
              truncated: page.truncated,
              cached: true,
              stale: true,
              offline: true,
              backend: "cache",
              notice: `离线缓存：版本 ${entry.entry.version}；内容可能已过期。`
            });
          } else {
            fallback.push({ ok: false, path: item, code: ensured.error.code, message: ensured.error.message });
          }
        }
        if (fallback.length === 1 && fallback[0].ok === true) return fallback[0];
        return { ok: true, files: fallback, offline: true, note: "连接不可用，批量结果来自缓存或不可用。" };
      }
      if (Array.isArray(args.paths) && args.paths.length > 0) {
        const paths = args.paths.slice(0, BATCH_READ_MAX);
        const files = [];
        for (const item of paths) {
          const read = await readOne(target, item, { offset, limit, maxBytes });
          files.push(read.ok === true ? read : { path: item, ok: false, code: read.code, message: read.message });
        }
        return {
          ok: true,
          workspace: target.binding.workspace_id,
          server: target.server.id,
          files,
          ...(args.paths.length > BATCH_READ_MAX ? { note: `一次最多 ${BATCH_READ_MAX} 个，其余请再调用。` } : {})
        };
      }
      if (typeof args.path !== "string" || args.path.trim().length === 0) {
        return remoteError("REMOTE_INVALID_ARGUMENT", "需要 path 或 paths。");
      }
      const read = await readOne(target, args.path.trim(), { offset, limit, maxBytes });
      if (read.ok !== true) return withHint(read);
      return {
        ok: true,
        workspace: target.binding.workspace_id,
        server: target.server.id,
        ...read
      };
    },
    presentCall: (args) => presentCall("读取远程文件", "read", args.path ?? `${args.paths?.length ?? 0} 个文件`)
  }));

  /* ------------------------------------------------------------------ */
  /* remote_write / remote_edit / remote_patch                           */
  /* ------------------------------------------------------------------ */

  ctx.tools.register(defineTool({
    name: "remote_write",
    description: "写远程文件：新建直接写；覆盖已存在文件必须带 expected_version（先 remote_read 取得）。原子提交（同目录临时文件+fsync+rename），不会留下半个文件。",
    parameters: {
      path: { type: "string", required: true, description: "工作区相对路径或根内绝对路径。" },
      content: { type: "string", required: true, description: `完整新内容（不加行号），≤${MAX_WRITE_BYTES} 字节。` },
      expected_version: { type: "string", description: "覆盖已存在文件时必填：remote_read 返回的 version。" },
      create_only: { type: "boolean", description: "true＝只在不存在时创建，存在则 REMOTE_EXISTS。" },
      workspace: { type: "string", description: "可选工作区 id。" }
    },
    output: { schema: RESULT_SCHEMA, render: renderValue },
    async execute(args, exec_) {
      const content = String(args.content ?? "");
      const bytes = Buffer.byteLength(content, "utf8");
      if (bytes > MAX_WRITE_BYTES) {
        return withHint(remoteError("REMOTE_TOO_LARGE", `内容 ${bytes} 字节，超过上限 ${MAX_WRITE_BYTES}。`));
      }
      const target = await resolveTarget(args, exec_);
      if (target.error !== undefined) return target.error;
      const ensured = await ensureRunner(target);
      if (ensured.error !== undefined) return ensured.error;
      const opId = newOpId("w");
      const started = Date.now();
      const response = await callOp(target, "fs.write", {
        op_id: opId,
        path: String(args.path ?? ""),
        text: content,
        expected: args.expected_version,
        create_only: args.create_only === true
      }, { mutation: true });
      ledger(target, "fs.write", { op_id: opId, path: args.path, expected: args.expected_version }, response, started);
      if (response.ok !== true) {
        return withHint({ ...response, workspace: target.binding.workspace_id, server: target.server.id, op_id: opId });
      }
      const result = response.result;
      const absolute = remoteAbsPath(target.binding.root, args.path);
      if (typeof result?.version === "string") cache.put(target.server.id, absolute, result.version, content, absolute);
      return {
        ok: true,
        workspace: target.binding.workspace_id,
        server: target.server.id,
        path: args.path,
        version: result?.version,
        bytes: result?.bytes ?? bytes,
        created: result?.created === true,
        replaced: result?.replaced === true,
        ...(result?.replayed === true ? { replayed: true } : {}),
        op_id: opId,
        backend: "runner"
      };
    },
    presentCall: (args) => presentCall("写入远程文件", "other", args.path)
  }));

  ctx.tools.register(defineTool({
    name: "remote_edit",
    description: "远程文件精确替换：每段 old 必须唯一匹配（replace_all 除外），全部成功才原子发布；版本不符拒绝。",
    parameters: {
      path: { type: "string", required: true, description: "目标文件。" },
      expected_version: { type: "string", required: true, description: "remote_read 返回的 version，防止覆盖他人的修改。" },
      edits: {
        type: "array",
        required: true,
        description: "按顺序应用：{old, new, replace_all?}。old 不能为空。",
        items: {
          type: "object",
          additionalProperties: false,
          properties: {
            old: { type: "string" },
            new: { type: "string" },
            replace_all: { type: "boolean" }
          }
        }
      },
      workspace: { type: "string", description: "可选工作区 id。" }
    },
    output: { schema: RESULT_SCHEMA, render: renderValue },
    async execute(args, exec_) {
      const edits = Array.isArray(args.edits) ? args.edits : [];
      if (edits.length === 0) return remoteError("REMOTE_INVALID_ARGUMENT", "edits 不能为空。");
      const target = await resolveTarget(args, exec_);
      if (target.error !== undefined) return target.error;
      const ensured = await ensureRunner(target);
      if (ensured.error !== undefined) return ensured.error;
      const opId = newOpId("e");
      const started = Date.now();
      const response = await callOp(target, "fs.edit", {
        op_id: opId,
        path: String(args.path ?? ""),
        expected: args.expected_version,
        edits
      }, { mutation: true });
      ledger(target, "fs.edit", { op_id: opId, path: args.path, expected: args.expected_version }, response, started);
      if (response.ok !== true) {
        return withHint({ ...response, workspace: target.binding.workspace_id, server: target.server.id, op_id: opId });
      }
      return {
        ok: true,
        workspace: target.binding.workspace_id,
        server: target.server.id,
        path: args.path,
        version: response.result?.version,
        applied: response.result?.applied,
        mode: response.result?.mode ?? "atomic",
        ...(response.result?.replayed === true ? { replayed: true } : {}),
        op_id: opId,
        backend: "runner"
      };
    },
    presentCall: (args) => presentCall("编辑远程文件", "other", args.path)
  }));

  ctx.tools.register(defineTool({
    name: "remote_patch",
    description: "对远程文件应用 Unified Diff（可多文件）。先逐文件预检（存在、版本、hunk），任一失败零改动；dry_run 只预检。恢复离线草稿时先按记录的基线版本逐文件校验：冲突给 diff（草稿 hunk + 当前区域）并存回草稿，不带 outbox_id 时行为不变。",
    parameters: {
      patch: { type: "string", description: "Unified Diff 文本，≤1 MiB（应用草稿时可省略）。" },
      dry_run: { type: "boolean", description: "true＝只预检，不落盘。" },
      offline_draft: { type: "boolean", description: "true＝只写本地草稿（不连服务器），恢复后用 outbox_id 应用。" },
      outbox_id: { type: "string", description: "应用之前的草稿 id。" },
      expected_versions: {
        type: "object",
        additionalProperties: true,
        description: "可选：{路径: remote_read 返回的 version}，用于版本冲突保护。"
      },
      workspace: { type: "string", description: "可选工作区 id。" }
    },
    output: { schema: RESULT_SCHEMA, render: renderValue },
    async execute(args, exec_) {
      const target = await resolveTarget(args, exec_);
      if (target.error !== undefined) return target.error;

      /* offline draft -------------------------------------------------- */
      if (args.offline_draft === true) {
        const patch = String(args.patch ?? "");
        const paths = patchPaths(patch);
        if (patch.trim().length === 0 || paths.length === 0) {
          return remoteError("REMOTE_INVALID_ARGUMENT", "草稿需要 patch，且至少包含一个 +++ 目标。");
        }
        let baseVersions = null;
        let offline = true;
        const ensured = await ensureRunner(target);
        if (ensured.error === undefined) {
          const hashes = await callOp(target, "fs.hash", { paths }, { timeoutMs: 30000 });
          if (hashes.ok === true) {
            offline = false;
            baseVersions = {};
            for (const entry of hashes.result?.entries ?? []) {
              if (entry?.exists === true && typeof entry.version === "string") baseVersions[entry.path] = entry.version;
            }
          }
        }
        const draft = outbox.add(target.server.id, {
          id: newOpId("ob"),
          workspace: target.binding.workspace_id,
          root: target.binding.root,
          patch,
          paths,
          base_versions: baseVersions,
          session: target.sessionId ?? null,
          created: new Date().toISOString()
        });
        return {
          ok: true,
          workspace: target.binding.workspace_id,
          server: target.server.id,
          draft_id: draft.id,
          paths,
          base_versions: baseVersions !== null,
          offline,
          note: offline
            ? "草稿已存在本地（离线，无基线版本）；恢复后 remote_patch outbox_id=<id> 应用，冲突会拒绝而不是覆盖。"
            : "草稿已存本地并记录基线版本；恢复后 remote_patch outbox_id=<id> 应用。"
        };
      }

      /* apply a draft -------------------------------------------------- */
      if (typeof args.outbox_id === "string" && args.outbox_id.trim().length > 0) {
        const ensured = await ensureRunner(target);
        if (ensured.error !== undefined) return ensured.error;
        const draft = outbox.pending(target.server.id, target.binding.workspace_id)
          .find((entry) => entry.id === args.outbox_id.trim());
        if (draft === undefined) {
          return remoteError("REMOTE_NOT_FOUND", `没有这个待应用草稿：${args.outbox_id}。`);
        }
        // Per-file preflight: a draft captured before going offline may now be
        // aimed at files that changed, appeared or disappeared. Report exactly
        // which ones instead of letting one file fail the whole patch blind.
        const preflight = await draftPreflight(target, draft, callOp);
        const blocked = preflight === undefined
          ? []
          : preflight.filter((file) => file.status !== "clean" && file.status !== "unverified");
        if (preflight !== undefined && args.dry_run === true) {
          const conflicts = blocked.length === 0 ? [] : await draftConflicts(target, draft, blocked, callOp);
          return {
            ok: true,
            dry_run: true,
            draft_id: draft.id,
            workspace: target.binding.workspace_id,
            server: target.server.id,
            files: preflight,
            ...(conflicts.length === 0 ? {} : { conflicts }),
            note: blocked.length === 0
              ? "预检通过：用同一 outbox_id 应用。"
              : "预检发现冲突，应用会被拒绝；先按 conflicts 修正草稿或重做补丁。"
          };
        }
        if (blocked.length > 0) {
          const conflicts = await draftConflicts(target, draft, blocked, callOp);
          return withHint({
            ok: false,
            code: "REMOTE_DRAFT_CONFLICT",
            message: `草稿与远端不一致：${blocked.map((file) => `${file.path}（${file.status}）`).join("、")}`,
            details: { draft_id: draft.id, files: preflight, conflicts },
            workspace: target.binding.workspace_id,
            server: target.server.id,
            note: "草稿未被修改、也没有任何写入。修正后可用同一 outbox_id 重试。"
          });
        }
        const opId = newOpId("p");
        const started = Date.now();
        const response = await callOp(target, "fs.patch", {
          op_id: opId,
          patch: draft.patch,
          ...(draft.base_versions === null || draft.base_versions === undefined ? {} : { expected_versions: draft.base_versions })
        }, { mutation: true });
        ledger(target, "fs.patch", { op_id: opId, path: draft.paths?.[0] }, response, started);
        if (response.ok !== true) {
          return withHint({
            ...response,
            workspace: target.binding.workspace_id,
            server: target.server.id,
            draft_id: draft.id,
            op_id: opId,
            ...(preflight === undefined ? {} : { preflight }),
            note: "草稿保留在本地；按返回的冲突信息修正后可用同一 outbox_id 重试。"
          });
        }
        outbox.close(target.server.id, draft.id, "applied", { op_id: opId });
        return {
          ok: true,
          workspace: target.binding.workspace_id,
          server: target.server.id,
          draft_id: draft.id,
          op_id: opId,
          backend: "runner",
          ...jsonSafe(response.result ?? {})
        };
      }

      const ensured = await ensureRunner(target);
      if (ensured.error !== undefined) return ensured.error;
      if (String(args.patch ?? "").trim().length === 0) {
        return remoteError("REMOTE_INVALID_ARGUMENT", "需要 patch，或 outbox_id 应用已有草稿。");
      }
      const dryRun = args.dry_run === true;
      const opId = newOpId("p");
      const started = Date.now();
      const response = await callOp(target, "fs.patch", {
        ...(dryRun ? {} : { op_id: opId }),
        patch: String(args.patch ?? ""),
        dry_run: dryRun,
        expected_versions: args.expected_versions
      }, { mutation: !dryRun });
      if (!dryRun) ledger(target, "fs.patch", { op_id: opId }, response, started);
      if (response.ok !== true) {
        return withHint({
          ...response,
          workspace: target.binding.workspace_id,
          server: target.server.id,
          ...(dryRun ? {} : { op_id: opId })
        });
      }
      return {
        ok: true,
        workspace: target.binding.workspace_id,
        server: target.server.id,
        ...(dryRun ? {} : { op_id: opId }),
        backend: "runner",
        ...jsonSafe(response.result ?? {})
      };
    },
    presentCall: (args) => presentCall("应用远程补丁", "other", args.dry_run === true ? "预检" : "应用")
  }));

  /* ------------------------------------------------------------------ */
  /* remote_grep / remote_glob / remote_list                             */
  /* ------------------------------------------------------------------ */

  ctx.tools.register(defineTool({
    name: "remote_grep",
    description: "在远程工作区按正则搜内容：返回 路径/行/列/文本 与可选上下文；默认忽略 .git、虚拟环境、数据集与权重目录。分页用 offset。",
    parameters: {
      pattern: { type: "string", required: true, description: "正则表达式。" },
      path: { type: "string", description: "搜索起点，默认工作区根。" },
      include: { type: "array", items: { type: "string" }, description: "只匹配这些 glob，如 [\"*.py\"]。" },
      exclude: { type: "array", items: { type: "string" }, description: "排除这些 glob。" },
      context: { type: "number", description: "上下文行数 0–10，默认 0。" },
      max_results: { type: "number", description: "默认 100、上限 500。" },
      case_sensitive: { type: "boolean", description: "默认 false。" },
      offset: { type: "number", description: "跳过前 N 条（分页）。" },
      workspace: { type: "string", description: "可选工作区 id。" }
    },
    output: { schema: RESULT_SCHEMA, render: renderValue },
    async execute(args, exec_) {
      const target = await resolveTarget(args, exec_);
      if (target.error !== undefined) return target.error;
      const offset = Math.max(0, Math.floor(Number(args.offset ?? 0)) || 0);
      const maxResults = Math.min(500, Math.max(1, Math.floor(Number(args.max_results ?? 100)) || 100));
      const ensured = await ensureRunner(target);
      let offline = ensured.error;
      let response;
      if (offline === undefined) {
        response = await callOp(target, "search.grep", {
          pattern: String(args.pattern ?? ""),
          path: args.path,
          include: Array.isArray(args.include) ? args.include : undefined,
          exclude: Array.isArray(args.exclude) ? args.exclude : undefined,
          context: args.context,
          max_results: args.max_results,
          case_sensitive: args.case_sensitive,
          offset: args.offset
        }, { timeoutMs: 60000 });
        if (response.ok !== true) {
          if (response.code === "REMOTE_OFFLINE" || response.code === "REMOTE_TRANSPORT") offline = response;
          else return withHint({ ...response, workspace: target.binding.workspace_id, server: target.server.id });
        }
      }
      if (offline !== undefined) return cachedGrep(target, args, offset, maxResults, cache);
      const result = response.result ?? {};
      return {
        ok: true,
        workspace: target.binding.workspace_id,
        server: target.server.id,
        matches: result.matches ?? [],
        total: result.total ?? 0,
        truncated: result.truncated === true,
        ...(result.truncated === true ? { next_offset: offset + (result.matches?.length ?? 0) } : {}),
        timed_out: result.timed_out === true,
        scanned_files: result.scanned_files,
        skipped: result.skipped,
        backend: result.backend ?? "python"
      };
    },
    presentCall: (args) => presentCall("搜索远程代码", "read", args.pattern)
  }));

  ctx.tools.register(defineTool({
    name: "remote_glob",
    description: "按文件名查找远程工作区里的文件（pattern 不含 / 时匹配任意深度的 basename），按修改时间倒序返回工作区相对路径。",
    parameters: {
      pattern: { type: "string", required: true, description: "glob，如 *.py 或 src/**/*.ts。" },
      path: { type: "string", description: "起点，默认工作区根。" },
      max_results: { type: "number", description: "默认 200、上限 1000。" },
      workspace: { type: "string", description: "可选工作区 id。" }
    },
    output: { schema: RESULT_SCHEMA, render: renderValue },
    async execute(args, exec_) {
      const target = await resolveTarget(args, exec_);
      if (target.error !== undefined) return target.error;
      const maxResults = Math.min(1000, Math.max(1, Math.floor(Number(args.max_results ?? 200)) || 200));
      const ensured = await ensureRunner(target);
      let offline = ensured.error;
      let response;
      if (offline === undefined) {
        response = await callOp(target, "search.glob", {
          pattern: String(args.pattern ?? ""),
          path: args.path,
          max_results: args.max_results
        }, { timeoutMs: 60000 });
        if (response.ok !== true) {
          if (response.code === "REMOTE_OFFLINE" || response.code === "REMOTE_TRANSPORT") offline = response;
          else return withHint({ ...response, workspace: target.binding.workspace_id, server: target.server.id });
        }
      }
      if (offline !== undefined) return cachedGlob(target, args, maxResults, cache);
      const result = response.result ?? {};
      return {
        ok: true,
        workspace: target.binding.workspace_id,
        server: target.server.id,
        paths: result.paths ?? [],
        entries: result.entries ?? [],
        total: result.total ?? 0,
        truncated: result.truncated === true,
        backend: "python"
      };
    },
    presentCall: (args) => presentCall("查找远程文件", "read", args.pattern)
  }));

  ctx.tools.register(defineTool({
    name: "remote_list",
    description: "列远程目录（BFS、限深）：路径/类型/大小/mtime/mode，软链不跟随（返回 target）。",
    parameters: {
      path: { type: "string", description: "目录，默认工作区根。" },
      depth: { type: "number", description: "1–8，默认 1。" },
      limit: { type: "number", description: "默认 200、上限 1000。" },
      dirs_only: { type: "boolean", description: "只看目录。" },
      include_hidden: { type: "boolean", description: "默认 true。" },
      workspace: { type: "string", description: "可选工作区 id。" }
    },
    output: { schema: RESULT_SCHEMA, render: renderValue },
    async execute(args, exec_) {
      const target = await resolveTarget(args, exec_);
      if (target.error !== undefined) return target.error;
      const ensured = await ensureRunner(target);
      let offline = ensured.error;
      let response;
      if (offline === undefined) {
        response = await callOp(target, "fs.list", {
          path: args.path,
          depth: args.depth,
          limit: args.limit,
          dirs_only: args.dirs_only,
          include_hidden: args.include_hidden
        });
        if (response.ok !== true) {
          if (response.code === "REMOTE_OFFLINE" || response.code === "REMOTE_TRANSPORT") offline = response;
          else return withHint({ ...response, workspace: target.binding.workspace_id, server: target.server.id });
        }
      }
      if (offline !== undefined) return cachedList(target, args, cache);
      return {
        ok: true,
        workspace: target.binding.workspace_id,
        server: target.server.id,
        ...jsonSafe(response.result ?? {})
      };
    },
    presentCall: (args) => presentCall("列远程目录", "read", args.path ?? "根目录")
  }));

  /* ------------------------------------------------------------------ */
  /* remote_fs                                                           */
  /* ------------------------------------------------------------------ */

  ctx.tools.register(defineTool({
    name: "remote_fs",
    description: "远程文件系统：stat/hash/mkdir/copy/move/delete/restore。删文件要 expected_version；删目录要 recursive:true；restore 用账本快照。",
    parameters: {
      op: { type: "string", required: true, description: "stat/hash/mkdir/copy/move/delete/restore。" },
      path: { type: "string", description: "源路径。" },
      paths: { type: "array", items: { type: "string" }, description: "stat/hash 批量（≤50）。" },
      dest: { type: "string", description: "copy/move 目标。" },
      recursive: { type: "boolean", description: "目录操作需 true。" },
      overwrite: { type: "boolean", description: "覆盖已存在目标。" },
      expected_version: { type: "string", description: "删除/移动文件必填。" },
      snapshot_id: { type: "string", description: "restore 的 op_id。" },
      workspace: { type: "string", description: "可选工作区 id。" }
    },
    output: { schema: RESULT_SCHEMA, render: renderValue },
    async execute(args, exec_) {
      const op = String(args.op ?? "").trim().toLowerCase();
      const target = await resolveTarget(args, exec_);
      if (target.error !== undefined) return target.error;
      const ensured = await ensureRunner(target);
      if (ensured.error !== undefined) return ensured.error;
      const base = { workspace: target.binding.workspace_id, server: target.server.id, op };
      const opId = newOpId("fs");
      const started = Date.now();
      let response;
      if (op === "stat") {
        response = await callOp(target, "fs.stat", { path: args.path, paths: args.paths });
      } else if (op === "hash") {
        response = await callOp(target, "fs.hash", { path: args.path, paths: args.paths });
      } else if (op === "mkdir") {
        response = await callOp(target, "fs.mkdir", { op_id: opId, path: args.path, parents: true }, { mutation: true });
      } else if (op === "copy") {
        response = await callOp(target, "fs.copy", {
          op_id: opId, path: args.path, dest: args.dest,
          recursive: args.recursive === true, overwrite: args.overwrite === true
        }, { mutation: true });
      } else if (op === "move") {
        response = await callOp(target, "fs.move", {
          op_id: opId, path: args.path, dest: args.dest,
          overwrite: args.overwrite === true, expected: args.expected_version
        }, { mutation: true });
      } else if (op === "delete") {
        response = await callOp(target, "fs.delete", {
          op_id: opId, path: args.path,
          recursive: args.recursive === true, expected: args.expected_version
        }, { mutation: true });
      } else if (op === "restore") {
        response = await callOp(target, "fs.restore", { op_id: opId, snapshot_id: args.snapshot_id }, { mutation: true });
      } else {
        return remoteError("REMOTE_INVALID_ARGUMENT", `未知 op：${op}。可用 stat/hash/mkdir/copy/move/delete/restore。`);
      }
      if (isMutation(`fs.${op}`) || op === "delete") {
        ledger(target, `fs.${op}`, { op_id: opId, path: args.path, dest: args.dest, expected: args.expected_version }, response, started);
      }
      if (response.ok !== true) {
        return withHint({ ...response, ...base, ...(isMutation(`fs.${op}`) ? { op_id: opId } : {}) });
      }
      return {
        ok: true,
        ...base,
        ...(isMutation(`fs.${op}`) ? { op_id: opId } : {}),
        backend: "runner",
        ...jsonSafe(response.result ?? {})
      };
    },
    presentCall: (args) => presentCall("远程文件操作", "other", `${args.op ?? ""} ${args.path ?? ""}`.trim())
  }));


const TRANSFER_CHUNK = 1024 * 1024;
const MAX_TRANSFER_BYTES = 512 * 1024 * 1024;

/** Whole-file sha256, or the runner's head/tail weak hash above 64 MiB. */
async function hashFile(path, { full = false } = {}) {
  const info = statSync(path);
  if (!full && info.size > 64 * 1024 * 1024) {
    return { sha256: weakFileHash(path, info.size), weak: true, size: info.size };
  }
  const digest = createHash("sha256");
  await new Promise((resolvePromise, reject) => {
    const stream = createReadStream(path);
    stream.on("data", (chunk) => digest.update(chunk));
    stream.on("end", resolvePromise);
    stream.on("error", reject);
  });
  return { sha256: digest.digest("hex"), weak: false, size: info.size };
}

/** Mirrors runner.file_version's weak scheme exactly. */
function weakFileHash(path, size) {
  const digest = createHash("sha256");
  digest.update(String(size));
  const fd = openSync(path, "r");
  try {
    const head = Buffer.alloc(64 * 1024);
    readSync(fd, head, 0, head.length, 0);
    digest.update(head);
    if (size > 128 * 1024) {
      const tail = Buffer.alloc(64 * 1024);
      readSync(fd, tail, 0, tail.length, size - 64 * 1024);
      digest.update(tail);
    } else if (size > 64 * 1024) {
      const middle = Buffer.alloc(size - 64 * 1024);
      readSync(fd, middle, 0, middle.length, 64 * 1024);
      digest.update(middle);
    }
  } finally {
    closeSync(fd);
  }
  return digest.digest("hex");
}

function transferHint(result, transferId, offset, extra) {
  return {
    ...withHint(result),
    ...(transferId === undefined ? {} : { transfer_id: transferId }),
    ...(offset === undefined ? {} : { next_offset: offset }),
    ...(extra ?? {})
  };
}

  /* ------------------------------------------------------------------ */
  /* remote_git                                                          */
  /* ------------------------------------------------------------------ */

  const GIT_OPS = new Set(["status", "diff", "log", "show", "blame", "branch", "worktree", "worktree_add", "worktree_remove", "checkpoints", "checkpoint", "restore", "commit", "push"]);

  ctx.tools.register(defineTool({
    name: "remote_git",
    description: "远程 Git：只读 status/diff/log/show/blame/branch/worktree/checkpoints；写 checkpoint（stash create + refs/dsh/ckpt）/restore/commit；worktree_add 为实验建独立工作树（默认在仓库旁的 .dsh-worktrees/<name>，新分支 dsh/wt-<name>），worktree_remove 删除。push 未开放；禁止 reset --hard/clean。",
    parameters: {
      op: { type: "string", required: true, description: "status / diff / log / show / blame / branch / worktree / worktree_add / worktree_remove / checkpoints / checkpoint / restore / commit / push。" },
      path: { type: "string", description: "仓库内路径；默认工作区根。" },
      ref: { type: "string", description: "show/restore 的 ref（HEAD、HEAD~1、refs/dsh/ckpt/<name>）。" },
      message: { type: "string", description: "commit 信息（单行 ≤500 字）。" },
      paths: { type: "array", items: { type: "string" }, description: "diff/commit/restore 的路径（restore 必填）。" },
      name: { type: "string", description: "checkpoint 名（[A-Za-z0-9._-]）。" },
      file: { type: "string", description: "blame 的文件。" },
      line_start: { type: "number", description: "blame 起始行，默认 1。" },
      line_end: { type: "number", description: "blame 结束行，默认 start+199。" },
      staged: { type: "boolean", description: "只 diff 暂存区。" },
      limit: { type: "number", description: "log 条数，默认 20/上限 200。" },
      dest: { type: "string", description: "worktree_add/remove 的目标路径（缺省 <仓库父目录>/.dsh-worktrees/<name>）。" },
      branch: { type: "string", description: "worktree_add 的新分支名；缺省 dsh/wt-<name>。" },
      detach: { type: "boolean", description: "worktree_add 只检出提交、不建分支（detached HEAD）。" },
      force: { type: "boolean", description: "worktree_remove 强制删除（工作树有未提交改动时必需）。" },
      workspace: { type: "string", description: "可选工作区 id。" }
    },
    output: { schema: RESULT_SCHEMA, render: renderValue },
    async execute(args, exec_) {
      const op = String(args.op ?? "").trim().toLowerCase();
      if (!GIT_OPS.has(op)) return remoteError("REMOTE_INVALID_ARGUMENT", `未知 git op：${op}。`);
      const mutation = op === "checkpoint" || op === "restore" || op === "commit"
        || op === "worktree_add" || op === "worktree_remove";
      const target = await resolveTarget(args, exec_);
      if (target.error !== undefined) return target.error;
      const ensured = await ensureRunner(target);
      if (ensured.error !== undefined) return ensured.error;
      const opId = mutation ? newOpId("git") : undefined;
      const started = Date.now();
      const response = await callOp(target, "git", {
        sub: op === "worktree" ? "worktree_list" : op,
        ...(opId === undefined ? {} : { op_id: opId }),
        path: args.path,
        ref: args.ref,
        message: args.message,
        paths: Array.isArray(args.paths) ? args.paths : undefined,
        name: args.name,
        file: args.file,
        line_start: args.line_start,
        line_end: args.line_end,
        staged: args.staged === true,
        limit: args.limit,
        dest: args.dest,
        branch: args.branch,
        detach: args.detach === true,
        force: args.force === true
      }, { mutation, timeoutMs: 120000 });
      if (mutation) ledger(target, `git.${op}`, { op_id: opId, path: args.path, expected: args.ref }, response, started);
      if (response.ok !== true) {
        return withHint({ ...response, workspace: target.binding.workspace_id, server: target.server.id, op, ...(opId === undefined ? {} : { op_id: opId }) });
      }
      return {
        ok: true,
        workspace: target.binding.workspace_id,
        server: target.server.id,
        op,
        ...(opId === undefined ? {} : { op_id: opId }),
        backend: "git",
        ...jsonSafe(response.result ?? {})
      };
    },
    presentCall: (args) => presentCall("远程 Git", "read", args.op ?? "")
  }));

  /* ------------------------------------------------------------------ */
  /* remote_lsp                                                          */
  /* ------------------------------------------------------------------ */

  const LSP_OPS = new Set(["hover", "definition", "references", "capabilities"]);

  ctx.tools.register(defineTool({
    name: "remote_lsp",
    description: "远程语言服务器查询：hover（悬停类型/文档）、definition（定义）、references（引用）、capabilities（探测远端装了哪些 server）。每次调用在远端启动一个短生命周期 LSP 进程：initialize → 同步本文件 → 一次请求 → shutdown/exit，不常驻、不注册 watcher。语义质量取决于远端有没有对应 server（如 pyright / clangd / gopls）；没有时返回 REMOTE_UNSUPPORTED 并给安装命令。",
    parameters: {
      op: { type: "string", required: true, description: "hover / definition / references / capabilities。" },
      path: { type: "string", description: "工作区内的文件（capabilities 可省略）。" },
      line: { type: "number", description: "1 起的行号，默认 1。" },
      character: { type: "number", description: "1 起的列号，默认 1。" },
      limit: { type: "number", description: "definition/references 最多返回条数，默认 50。" },
      server: { type: "string", description: "可选：自定义 server 命令（如 pylsp，或 python3 /path/server.py），缺省按扩展名选。" },
      timeout_ms: { type: "number", description: "本次 LSP 请求超时（毫秒），默认 25000。" },
      workspace: { type: "string", description: "可选工作区 id。" }
    },
    output: { schema: RESULT_SCHEMA, render: renderValue },
    async execute(args, exec_) {
      const op = String(args.op ?? "").trim().toLowerCase();
      if (!LSP_OPS.has(op)) return remoteError("REMOTE_INVALID_ARGUMENT", `未知 lsp op：${op}。`);
      const target = await resolveTarget(args, exec_);
      if (target.error !== undefined) return target.error;
      if (op !== "capabilities" && (typeof args.path !== "string" || args.path.trim().length === 0)) {
        return remoteError("REMOTE_INVALID_ARGUMENT", "hover/definition/references 需要 path。");
      }
      const ensured = await ensureRunner(target);
      if (ensured.error !== undefined) return ensured.error;
      const response = await callOp(target, "lsp", {
        action: op,
        path: args.path,
        line: args.line,
        character: args.character,
        limit: args.limit,
        server: args.server,
        timeout_ms: args.timeout_ms
      }, { timeoutMs: Math.max(30000, Number(args.timeout_ms ?? 25000) + 10000) });
      if (response.ok !== true) {
        return withHint({ ...response, workspace: target.binding.workspace_id, server: target.server.id, op });
      }
      return {
        ok: true,
        workspace: target.binding.workspace_id,
        server: target.server.id,
        op,
        backend: "lsp",
        ...jsonSafe(response.result ?? {})
      };
    },
    presentCall: (args) => presentCall("远程语言服务器", "read", args.op ?? "")
  }));

  /* ------------------------------------------------------------------ */
  /* remote_transfer                                                     */
  /* ------------------------------------------------------------------ */

  const TRANSFER_OPS = new Set(["upload", "download", "status", "cancel"]);

  ctx.tools.register(defineTool({
    name: "remote_transfer",
    description: "在本地与远程工作区之间传输文件：分块、可续传、sha256 校验。upload 覆盖已存在远端文件需 expected_version 或 overwrite:true；download 写本地 .part 后原子改名。",
    parameters: {
      op: { type: "string", required: true, description: "upload / download / status / cancel。" },
      local_path: { type: "string", description: "本机路径（upload 源 / download 目标）。" },
      remote_path: { type: "string", description: "工作区相对或根内绝对路径。" },
      transfer_id: { type: "string", description: "可选：续传/查询同一个 transfer（缺省新建）。" },
      expected_version: { type: "string", description: "upload 覆盖远端已存在文件时必填（或 overwrite:true）。" },
      overwrite: { type: "boolean", description: "允许覆盖已存在目标（远端上传 / 本地下载）。" },
      verify: { type: "boolean", description: "默认 true：完成后校验 sha256。" },
      resume: { type: "boolean", description: "默认 true：沿用已存在的分块进度。" },
      workspace: { type: "string", description: "可选工作区 id。" }
    },
    output: { schema: RESULT_SCHEMA, render: renderValue },
    async execute(args, exec_) {
      const op = String(args.op ?? "").trim().toLowerCase();
      if (!TRANSFER_OPS.has(op)) return remoteError("REMOTE_INVALID_ARGUMENT", `未知 transfer op：${op}。`);
      const target = await resolveTarget(args, exec_);
      if (target.error !== undefined) return target.error;
      const ensured = await ensureRunner(target);
      if (ensured.error !== undefined) return ensured.error;
      const started = Date.now();
      const base = { workspace: target.binding.workspace_id, server: target.server.id, op };

      if (op === "status") {
        const transferId = String(args.transfer_id ?? "");
        if (transferId.length === 0) return remoteError("REMOTE_INVALID_ARGUMENT", "status 需要 transfer_id。");
        const response = await callOp(target, "transfer", { sub: "status", id: transferId }, { timeoutMs: 30000 });
        if (response.ok !== true) return withHint({ ...response, ...base, transfer_id: transferId });
        return { ok: true, ...base, transfer_id: transferId, ...jsonSafe(response.result ?? {}) };
      }

      if (op === "cancel") {
        const transferId = String(args.transfer_id ?? "");
        if (transferId.length === 0) return remoteError("REMOTE_INVALID_ARGUMENT", "cancel 需要 transfer_id。");
        const response = await callOp(target, "transfer", { sub: "cancel", id: transferId }, { mutation: true, timeoutMs: 30000 });
        if (response.ok !== true) return withHint({ ...response, ...base, transfer_id: transferId });
        if (typeof args.local_path === "string" && args.local_path.length > 0) {
          try {
            unlinkSync(`${args.local_path}.dsh-part`);
          } catch { /* no local part */ }
        }
        ledger(target, "transfer.cancel", { op_id: transferId }, response, started);
        return { ok: true, ...base, transfer_id: transferId, ...jsonSafe(response.result ?? {}) };
      }

      /* upload --------------------------------------------------------- */
      if (op === "upload") {
        const localPath = String(args.local_path ?? "");
        const remotePath = String(args.remote_path ?? "");
        if (localPath.length === 0 || remotePath.length === 0) return remoteError("REMOTE_INVALID_ARGUMENT", "upload 需要 local_path 与 remote_path。");
        let info;
        try {
          info = statSync(localPath);
        } catch {
          return remoteError("REMOTE_INVALID_ARGUMENT", `本机文件不存在：${localPath}`);
        }
        if (!info.isFile()) return remoteError("REMOTE_INVALID_ARGUMENT", "local_path 必须是文件。");
        if (info.size > MAX_TRANSFER_BYTES) return remoteError("REMOTE_TOO_LARGE", `文件 ${info.size} 字节，超过传输上限 ${MAX_TRANSFER_BYTES}。`);
        // Uploads must match the runner's full sha256, so never use the weak
        // head/tail hash here even above the 64 MiB threshold.
        const hash = await hashFile(localPath, { full: true });
        const transferId = args.transfer_id === undefined ? newOpId("tx") : String(args.transfer_id);
        const begin = await callOp(target, "transfer", {
          sub: "begin", id: transferId, direction: "upload", path: remotePath,
          size: info.size, sha256: hash.sha256, weak: hash.weak,
          expected: args.expected_version, overwrite: args.overwrite === true
        }, { mutation: true, timeoutMs: 60000 });
        if (begin.ok !== true) return transferHint(begin, transferId, 0, base);
        let offset = Number(begin.result?.offset ?? 0);
        const resumedFrom = offset;
        const fd = openSync(localPath, "r");
        try {
          while (offset < info.size) {
            const length = Math.min(TRANSFER_CHUNK, info.size - offset);
            const buffer = Buffer.alloc(length);
            readSync(fd, buffer, 0, length, offset);
            const chunk = await callOp(target, "transfer", {
              sub: "write", id: transferId, offset, data: buffer.toString("base64")
            }, { mutation: true, timeoutMs: 180000 });
            if (chunk.ok !== true) {
              ledger(target, "transfer.upload", { op_id: transferId, path: remotePath }, chunk, started);
              return transferHint(chunk, transferId, offset, { ...base, note: "分块已保存在远端；用同一 transfer_id 重试即可续传。" });
            }
            offset = Number(chunk.result?.offset ?? offset + length);
          }
        } finally {
          closeSync(fd);
        }
        const finish = await callOp(target, "transfer", {
          sub: "finish", id: transferId, sha256: hash.sha256, expected: args.expected_version
        }, { mutation: true, timeoutMs: 180000 });
        ledger(target, "transfer.upload", { op_id: transferId, path: remotePath }, finish, started);
        if (finish.ok !== true) return transferHint(finish, transferId, offset, { ...base, note: "所有分块已上传；修复后可用同一 transfer_id 重新 finish。" });
        return {
          ok: true, ...base, transfer_id: transferId, direction: "upload",
          local_path: localPath, remote_path: remotePath,
          bytes: finish.result?.bytes ?? info.size, sha256: hash.sha256, weak: hash.weak,
          version: finish.result?.version, replaced: finish.result?.replaced === true,
          resumed_from: resumedFrom, verified: true
        };
      }

      /* download ------------------------------------------------------- */
      const remotePath = String(args.remote_path ?? "");
      const localPath = String(args.local_path ?? "");
      if (remotePath.length === 0 || localPath.length === 0) return remoteError("REMOTE_INVALID_ARGUMENT", "download 需要 remote_path 与 local_path。");
      if (existsSync(localPath) && args.overwrite !== true) {
        return remoteError("REMOTE_EXISTS", `本地目标已存在：${localPath}。传 overwrite:true 覆盖。`);
      }
      const transferId = args.transfer_id === undefined ? newOpId("tx") : String(args.transfer_id);
      const begin = await callOp(target, "transfer", {
        sub: "begin", id: transferId, direction: "download", path: remotePath
      }, { mutation: true, timeoutMs: 60000 });
      if (begin.ok !== true) return transferHint(begin, transferId, 0, base);
      const size = Number(begin.result?.size ?? 0);
      const expectedSha = String(begin.result?.sha256 ?? "");
      const weak = begin.result?.weak === true;
      const partPath = `${localPath}.dsh-part`;
      let offset = 0;
      if (args.resume !== false && existsSync(partPath)) {
        const partSize = statSync(partPath).size;
        if (partSize <= size) offset = partSize;
      }
      const resumedFrom = offset;
      const fd = openSync(partPath, existsSync(partPath) ? "r+" : "w+");
      try {
        while (offset < size) {
          const chunk = await callOp(target, "transfer", {
            sub: "read", id: transferId, offset, max_bytes: TRANSFER_CHUNK
          }, { timeoutMs: 180000 });
          if (chunk.ok !== true) {
            closeSync(fd);
            return transferHint(chunk, transferId, offset, { ...base, partial_local_path: partPath, note: "已下载部分保留在 .dsh-part，重试可续传。" });
          }
          const buffer = Buffer.from(String(chunk.result?.data ?? ""), "base64");
          writeSync(fd, buffer, 0, buffer.length, offset);
          offset = Number(chunk.result?.next_offset ?? offset + buffer.length);
          if (chunk.result?.eof === true) break;
        }
      } finally {
        closeSync(fd);
      }
      if (args.verify !== false && expectedSha.length > 0) {
        const localHash = await hashFile(partPath);
        const actual = weak ? weakFileHash(partPath, statSync(partPath).size) : localHash.sha256;
        if (actual !== expectedSha) {
          return transferHint(remoteError("REMOTE_CHECKSUM_MISMATCH", "下载后校验失败；保留 .part 供排查。", {
            expected: expectedSha, actual
          }), transferId, offset, { ...base, partial_local_path: partPath });
        }
      }
      renameSync(partPath, localPath);
      // The download record has no further use now that the host has the bytes.
      try {
        await callOp(target, "transfer", { sub: "close", id: transferId }, { mutation: true, timeoutMs: 30000 });
      } catch { /* best effort: the next prune removes it */ }
      ledger(target, "transfer.download", { op_id: transferId, path: remotePath }, { ok: true }, started);
      return {
        ok: true, ...base, transfer_id: transferId, direction: "download",
        local_path: localPath, remote_path: remotePath,
        bytes: size, sha256: expectedSha, weak, resumed_from: resumedFrom, verified: args.verify !== false
      };
    },
    presentCall: (args) => presentCall("远程文件传输", "other", `${args.op ?? ""} ${args.remote_path ?? args.local_path ?? ""}`.trim())
  }));

  /* ------------------------------------------------------------------ */
  /* remote_resource                                                     */
  /* ------------------------------------------------------------------ */

  ctx.tools.register(defineTool({
    name: "remote_resource",
    description: "一屏看服务器资源：负载、内存、CPU 核数、home 磁盘、GPU 卡摘要。GPU 逐卡细节仍用 ssh_gpu。",
    parameters: {
      server: { type: "string", description: "服务器 id；缺省用当前绑定的服务器。" },
      include: { type: "string", description: "cpu / mem / disk / gpu / all，默认 all。" }
    },
    output: { schema: RESULT_SCHEMA, render: renderValue },
    async execute(args, exec_) {
      let target = await resolveTarget(args, exec_, { explicitServer: args.server });
      if (target.error !== undefined && args.server === undefined) {
        // No binding and no explicit server: fall back to the first configured
        // server only when there is exactly one; otherwise ask.
        const all = serversNow();
        if (all.length === 1) target = await resolveTarget({ ...args, server: all[0].id }, exec_, { explicitServer: all[0].id });
      }
      if (target.error !== undefined) return target.error;
      const ensured = await ensureRunner(target);
      if (ensured.error !== undefined) return ensured.error;
      const response = await callOp(target, "resource", {}, { timeoutMs: 30000 });
      if (response.ok !== true) {
        return withHint({ ...response, workspace: target.binding?.workspace_id, server: target.server.id });
      }
      const facts = jsonSafe(response.result ?? {});
      const include = String(args.include ?? "all").toLowerCase();
      if (include !== "all") {
        const wanted = new Set(include.split(",").map((item) => item.trim()).filter(Boolean));
        for (const key of ["loadavg", "memory", "disk", "cpu_count", "gpu", "hostname", "ts"]) {
          const family = key === "loadavg" || key === "cpu_count" ? "cpu" : key;
          if (!wanted.has(family) && key !== "ts") delete facts[key];
        }
      }
      return {
        ok: true,
        workspace: target.binding?.workspace_id,
        server: target.server.id,
        ...facts
      };
    },
    presentCall: (args) => presentCall("查看服务器资源", "read", args.server)
  }));

  /* ------------------------------------------------------------------ */
  /* model guidance                                                      */
  /* ------------------------------------------------------------------ */

  const systemPrompt = typeof ctx.get === "function" ? ctx.get("systemPrompt") : undefined;
  if (systemPrompt !== undefined && typeof systemPrompt.section === "function") {
    try {
      systemPrompt.section({
        name: "remote-workspace:guidance",
        order: 500,
        text: [
          "Remote servers are configured in this session. For any file, search, Git or command that targets a remote server, use the `remote_*` tools (`remote_workspace` to bind a root first) or `ssh_run`/`ssh_exec_bg`.",
          "Local `read`, `write`, `edit`, `grep`, `glob` and `bash` operate only on this machine.",
          "Before overwriting a remote file, call `remote_read` and pass its `version` as `expected_version`."
        ].join(" ")
      });
    } catch (error) {
      logger?.warn?.(`ssh: remote workspace prompt section failed: ${error?.message ?? error}`);
    }
  }

  return { runner, cache, registry, state };
}
