/**
 * Contract tests for the `remote_*` tool layer, with a fake runner.
 *
 * These cover the behaviour that belongs to the host: workspace binding,
 * version-required/stale propagation, cache reuse and honest offline reads,
 * batch errors, ledger rows, and op-id plumbing. The runner's own semantics are
 * covered by test/runner.test.mjs; the combination is covered live.
 */

import { existsSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { registerRemoteTools } from "../lib/remote/tools.js";
import { announcePendingDrafts } from "../lib/remote/notice.js";
import { createToolkit } from "./support/toolkit.mjs";

let passed = 0;
let failed = 0;
const failures = [];

function check(name, condition, detail) {
  if (condition) {
    passed += 1;
    return;
  }
  failed += 1;
  failures.push(`${name}${detail === undefined ? "" : ` :: ${JSON.stringify(detail).slice(0, 700)}`}`);
  console.error(`✗ ${name}`, detail === undefined ? "" : detail);
}

class FakeRunner {
  constructor() {
    this.requests = [];
    this.handlers = new Map();
    this.files = new Map();
  }

  on(op, handler) {
    this.handlers.set(op, handler);
    return this;
  }

  async ensure() {
    return {
      ok: true,
      hello: {
        runner: "1.0.0",
        protocol: 1,
        python: "3.10.12",
        runner_sha256: "deadbeef",
        features: { flock: true, hardlink: true, rg: null, fd: null, git: "git version 2.34.1", rsync: "rsync 3.2.7" },
        limits: { max_write_bytes: 8388608 }
      }
    };
  }

  capabilities() {
    return undefined;
  }

  async callRaw(_server, request) {
    this.requests.push(request);
    if (this.offline === true) return { ok: false, code: "REMOTE_OFFLINE", message: "offline" };
    const handler = this.handlers.get(request.op);
    if (handler === undefined) {
      return { ok: false, code: "REMOTE_UNSUPPORTED", message: `no fake handler for ${request.op}` };
    }
    return await handler(request);
  }
}

function ok(result) {
  return { ok: true, result };
}

function fail(code, message = code) {
  return { ok: false, code, message };
}

async function main() {
  const home = mkdtempSync(join(tmpdir(), "dsh-remote-tools-"));
  const previousHome = process.env.DSH_HOME;
  process.env.DSH_HOME = home;
  const runner = new FakeRunner();
  const server = {
    id: "s1",
    name: "S1",
    host: "example.test",
    user: "u",
    port: 22,
    auth: "agent",
    credentialRef: "",
    route: "direct",
    timeoutMs: 30000,
    maxOutputBytes: 262144
  };
  const server2 = { ...server, id: "s2", name: "S2", host: "example2.test" };
  const config = { servers: [server, server2], useControlMaster: false, commandTimeoutMs: 30000, remoteCacheMaxMb: 8 };
  const { ctx, callTool } = createToolkit({});
  const remoteApi = registerRemoteTools({
    ctx,
    config,
    findServer: (key) => [server, server2].find((entry) => String(key).toLowerCase() === entry.id),
    resolveSecret: async () => ({ secret: undefined }),
    serversNow: () => [server, server2],
    log: ctx.logger,
    runnerClient: runner
  });

  const keyOf = (path, request) => (String(path).startsWith("/")
    ? String(path)
    : `${request?.roots?.[0] ?? "/ws"}/${path}`);

  try {
    runner.on("fs.stat", (request) => {
      if (request.path === "/ws" || request.path === "/ws2") {
        return ok({ entries: [{ path: request.path, exists: true, type: "dir" }] });
      }
      const entry = runner.files.get(keyOf(request.path, request));
      if (entry === undefined) return ok({ entries: [{ path: request.path, exists: false }] });
      return ok({ entries: [{ path: request.path, exists: true, type: "file", version: entry.version, size: entry.content.length }] });
    });
    const readHandler = (request) => {
      const entry = runner.files.get(keyOf(request.path, request));
      if (entry === undefined) return fail("REMOTE_NOT_FOUND", "missing");
      if (request.known_version !== undefined && request.known_version === entry.version) {
        return ok({ unchanged: true, version: entry.version, weak: false, size: entry.content.length, path: request.path });
      }
      const lines = entry.content.split("\n");
      if (lines[lines.length - 1] === "") lines.pop();
      const page = lines.slice((request.offset ?? 1) - 1, (request.offset ?? 1) - 1 + (request.limit ?? 2000));
      return ok({
        path: request.path,
        version: entry.version,
        weak: false,
        size: entry.content.length,
        mtime: "2026-12-12T00:00:00Z",
        content: page.join("\n") + "\n",
        total_lines: lines.length,
        next_offset: null,
        truncated: false
      });
    };
    runner.on("fs.read", readHandler);

    /* bind ------------------------------------------------------------- */
    const bound = await callTool("remote_workspace", { op: "bind", server: "s1", root: "/ws" });
    check("bind ok", bound.ok === true, bound);
    check("bind id", typeof bound.workspace_id === "string" && bound.workspace_id.startsWith("ws-"), bound.workspace_id);
    check("bind capabilities", bound.capabilities?.flock === true, bound.capabilities);
    check("bind reports runner", bound.runner?.protocol === 1, bound.runner);
    const workspaceId = bound.workspace_id;

    const boundAgain = await callTool("remote_workspace", { op: "bind", server: "s1", root: "/ws" });
    check("repeat bind is idempotent", boundAgain.ok === true && boundAgain.workspace_id === workspaceId, boundAgain);

    /* list / status ----------------------------------------------------- */
    const listed = await callTool("remote_workspace", { op: "list" });
    check("list", listed.ok === true && listed.count === 1 && listed.workspaces[0].workspace_id === workspaceId, listed);
    const status = await callTool("remote_workspace", { op: "status" });
    check("status online", status.ok === true && status.connection === "online" && status.cache !== undefined, status);

    /* read + cache ------------------------------------------------------ */
    runner.files.set("/ws/a.txt", { version: "sha256:v1", content: "alpha\nbeta\n" });
    const first = await callTool("remote_read", { path: "a.txt" });
    check("read ok", first.ok === true && first.version === "sha256:v1", first);
    check("read numbered", first.content === "1: alpha\n2: beta\n", first.content);
    check("read not cached", first.cached === false && first.stale === false, first);
    check("read reports server/workspace", first.server === "s1" && first.workspace === workspaceId, first);

    const second = await callTool("remote_read", { path: "a.txt" });
    check("read cache hit via known_version", second.ok === true && second.cached === true && second.stale === false, second);
    check("read cache content", second.content === "1: alpha\n2: beta\n", second.content);

    runner.on("fs.read", () => fail("REMOTE_OFFLINE", "offline"));
    const offline = await callTool("remote_read", { path: "a.txt" });
    check("offline read from cache", offline.ok === true && offline.stale === true && offline.offline === true, offline);
    check("offline read notice", typeof offline.notice === "string" && offline.notice.includes("离线缓存"), offline.notice);
    const offlineMiss = await callTool("remote_read", { path: "missing.txt" });
    check("offline miss is typed", offlineMiss.ok === false && offlineMiss.code === "REMOTE_OFFLINE", offlineMiss);

    /* write ------------------------------------------------------------- */
    runner.on("fs.write", (request) => {
      const path = keyOf(request.path, request);
      const existing = runner.files.get(path);
      if (existing !== undefined && request.expected === undefined) {
        return fail("REMOTE_VERSION_REQUIRED", "需要 expected_version");
      }
      if (existing !== undefined && request.expected !== existing.version) {
        return fail("REMOTE_STALE_VERSION", "版本冲突");
      }
      runner.files.set(path, { version: "sha256:v2", content: request.text });
      return ok({ path, version: "sha256:v2", bytes: Buffer.byteLength(request.text), created: existing === undefined, replaced: existing !== undefined });
    });
    const write = await callTool("remote_write", { path: "new.txt", content: "hello\n" });
    check("write create", write.ok === true && write.created === true && write.version === "sha256:v2", write);
    check("write has op id", /^w-/.test(write.op_id ?? ""), write.op_id);
    const ledgerFile = join(home, "remote-workspace", "s1", "ledger", "ops.jsonl");
    check("ledger written", existsSync(ledgerFile) && readFileSync(ledgerFile, "utf8").includes("\"applied\""), ledgerFile);
    // The panel's activity list is a projection over these ledgers: newest
    // first, server-labelled, capped — and it must never dial a server.
    const recent = remoteApi.state.recentOps(5);
    check("recent ops projects the ledger", recent.length >= 1 && recent[0].kind === "fs.write", recent);
    check("recent ops carries the server", recent.every((row) => typeof row.server_id === "string"), recent);
    check("recent ops is newest first", recent.every((row, index) => index === 0 || String(recent[index - 1].ts) >= String(row.ts)), recent);
    check("recent ops honours the limit", remoteApi.state.recentOps(1).length === 1, remoteApi.state.recentOps(1));

    runner.files.set("/ws/existing.txt", { version: "sha256:v9", content: "old\n" });
    const required = await callTool("remote_write", { path: "existing.txt", content: "new\n" });
    check("write without version refused", required.ok === false && required.code === "REMOTE_VERSION_REQUIRED", required);
    check("write refusal carries hint", typeof required.hint === "string", required.hint);
    const stale = await callTool("remote_write", { path: "existing.txt", content: "new\n", expected_version: "sha256:old" });
    check("write stale refused", stale.ok === false && stale.code === "REMOTE_STALE_VERSION", stale);

    runner.on("fs.read", readHandler);

    /* batch read -------------------------------------------------------- */
    const batch = await callTool("remote_read", { paths: ["a.txt", "nope.txt"], limit: 1 });
    check("batch ok", batch.ok === true && batch.files?.length === 2, batch);
    check("batch per-file", batch.files[0].ok === true && batch.files[1].ok === false && batch.files[1].code === "REMOTE_NOT_FOUND", batch.files);

    /* edit + patch ------------------------------------------------------ */
    runner.on("fs.edit", (request) => ok({ path: request.path, version: "sha256:v3", applied: request.edits.length, mode: "atomic" }));
    const edit = await callTool("remote_edit", { path: "a.txt", expected_version: "sha256:v1", edits: [{ old: "beta", new: "BETA" }] });
    check("edit ok", edit.ok === true && edit.applied === 1 && edit.mode === "atomic", edit);

    const patchHandler = (request) => (request.dry_run === true
      ? ok({ dry_run: true, would_apply: [{ path: "a.txt", new_version: "sha256:v4" }] })
      : ok({ applied: ["a.txt"], files: [{ path: "a.txt", status: "applied", new_version: "sha256:v4" }] }));
    runner.on("fs.patch", patchHandler);
    const patch = await callTool("remote_patch", { patch: "--- a/a.txt\n+++ b/a.txt\n@@ -1 +1 @@\n-a\n+b\n", dry_run: true });
    check("patch dry run", patch.ok === true && patch.would_apply?.length === 1, patch);

    /* search/list ------------------------------------------------------- */
    runner.on("search.grep", () => ok({ matches: [{ path: "a.txt", line: 1, col: 1, text: "alpha" }], total: 1, truncated: false, backend: "python" }));
    const grep = await callTool("remote_grep", { pattern: "alpha" });
    check("grep ok", grep.ok === true && grep.matches?.length === 1 && grep.backend === "python", grep);

    runner.on("search.glob", () => ok({ paths: ["a.txt"], entries: [], total: 1, truncated: false }));
    const glob = await callTool("remote_glob", { pattern: "*.txt" });
    check("glob ok", glob.ok === true && glob.paths?.[0] === "a.txt", glob);

    runner.on("fs.list", () => ok({ entries: [{ path: ".", name: ".", type: "dir" }], truncated: false }));
    const list = await callTool("remote_list", {});
    check("list ok", list.ok === true && list.entries?.length === 1, list);

    /* fs delete: version required --------------------------------------- */
    runner.on("fs.delete", (request) => {
      if (request.expected === undefined) return fail("REMOTE_VERSION_REQUIRED", "需要 expected_version");
      return ok({ path: request.path, deleted: 1, bytes: 0 });
    });
    const removed = await callTool("remote_fs", { op: "delete", path: "new.txt" });
    check("delete requires version", removed.ok === false && removed.code === "REMOTE_VERSION_REQUIRED", removed);
    check("delete has op id", /^fs-/.test(removed.op_id ?? ""), removed.op_id);

    /* git --------------------------------------------------------------- */
    runner.on("git", (request) => {
      if (request.sub === "push") return fail("REMOTE_UNSUPPORTED", "push 未开放");
      if (request.sub === "checkpoint") {
        return ok({ repo: "/ws/repo", sub: "checkpoint", name: request.name, ref: `refs/dsh/ckpt/${request.name}`, commit: "a".repeat(40), clean: false });
      }
      if (request.sub === "commit") {
        return ok({ repo: "/ws/repo", sub: "commit", committed: true, commit: "b".repeat(40), exit_code: 0, stdout: "", stderr: "" });
      }
      return ok({ repo: "/ws/repo", sub: request.sub, exit_code: 0, stdout: " M a.txt\n", stderr: "", truncated: false });
    });
    const gitStatus = await callTool("remote_git", { op: "status", path: "repo" });
    check("git status ok", gitStatus.ok === true && gitStatus.backend === "git" && String(gitStatus.stdout).includes("a.txt"), gitStatus);
    const checkpoint = await callTool("remote_git", { op: "checkpoint", path: "repo", name: "exp1" });
    check("git checkpoint mutation", checkpoint.ok === true && /^git-/.test(checkpoint.op_id ?? "") && checkpoint.clean === false, checkpoint);
    const gitCommit = await callTool("remote_git", { op: "commit", path: "repo", message: "m" });
    check("git commit", gitCommit.ok === true && gitCommit.committed === true && gitCommit.op_id !== undefined, gitCommit);
    runner.on("git", () => fail("REMOTE_UNSUPPORTED", "push 未开放"));
    const gitPush = await callTool("remote_git", { op: "push", path: "repo" });
    check("git push refused", gitPush.ok === false && gitPush.code === "REMOTE_UNSUPPORTED", gitPush);

    /* experiment worktrees through the tool ----------------------------- */
    runner.on("git", (request) => {
      if (request.sub === "worktree_add") {
        return ok({
          repo: "/ws/repo", sub: "worktree_add", created: true, exit_code: 0, stdout: "", stderr: "",
          worktree: { path: `.dsh-worktrees/${request.name}`, abs_path: `/ws/.dsh-worktrees/${request.name}`, branch: request.branch ?? `dsh/wt-${request.name}`, commit: "c".repeat(40) }
        });
      }
      if (request.sub === "worktree_remove") {
        return ok({ repo: "/ws/repo", sub: "worktree_remove", removed: true, exit_code: 0, stdout: "", stderr: "" });
      }
      if (request.sub === "worktree_list") {
        return ok({ repo: "/ws/repo", sub: "worktree_list", exit_code: 0, stdout: "worktree /ws/repo\n", stderr: "", truncated: false });
      }
      return ok({ repo: "/ws/repo", sub: request.sub, exit_code: 0, stdout: "", stderr: "" });
    });
    const wtAdd = await callTool("remote_git", { op: "worktree_add", path: "repo", name: "e1", detach: false });
    const wtRequest = [...runner.requests].reverse().find((request) => request.op === "git" && request.sub === "worktree_add");
    check("worktree_add maps to its own sub-command", wtAdd.ok === true && wtAdd.created === true, wtAdd);
    check("worktree_add is a mutation with an op id", wtAdd.op_id !== undefined && /^git-/.test(wtAdd.op_id ?? ""), wtAdd.op_id);
    check("worktree_add passes name and detach through",
      wtRequest?.name === "e1" && wtRequest?.detach === false, wtRequest);
    const wtList = await callTool("remote_git", { op: "worktree", path: "repo" });
    const wtListRequest = [...runner.requests].reverse().find((request) => request.op === "git" && request.sub === "worktree_list");
    check("worktree keeps listing without an op id", wtList.ok === true && wtList.op_id === undefined && wtListRequest !== undefined, wtList);
    const wtRemove = await callTool("remote_git", { op: "worktree_remove", path: "repo", dest: ".dsh-worktrees/e1", force: true });
    const wtRemoveRequest = [...runner.requests].reverse().find((request) => request.op === "git" && request.sub === "worktree_remove");
    check("worktree_remove passes dest and force",
      wtRemove.ok === true && wtRemove.removed === true && wtRemoveRequest?.dest === ".dsh-worktrees/e1" && wtRemoveRequest?.force === true, wtRemove);

    /* language server bridge -------------------------------------------- */
    runner.on("lsp", (request) => {
      if (request.action === "capabilities") {
        return ok({ action: "capabilities", python: "3.10.12", servers: [{ server: "pyright-langserver", installed: false, extensions: [".py"], install: "uv pip install pyright" }] });
      }
      return ok({
        action: request.action,
        path: request.path,
        language: "python",
        line: request.line,
        server: ["python3", "/tmp/fake.py"],
        hover: "def add(a, b) -> int",
        locations: [{ path: "/ws/mod.py", line: 1, character: 5, preview: "def add(a, b):" }],
        count: 1
      });
    });
    const lspHover = await callTool("remote_lsp", { op: "hover", path: "mod.py", line: 3, character: 7 });
    const lspRequest = [...runner.requests].reverse().find((request) => request.op === "lsp");
    check("lsp hover maps op to action", lspHover.ok === true && lspHover.backend === "lsp" && lspRequest?.action === "hover", lspHover);
    check("lsp passes line/character through", lspRequest?.line === 3 && lspRequest?.character === 7, lspRequest);
    check("lsp hover text is returned", String(lspHover.hover ?? "").includes("def add"), lspHover);
    const lspCaps = await callTool("remote_lsp", { op: "capabilities" });
    check("lsp capabilities needs no path", lspCaps.ok === true && Array.isArray(lspCaps.servers), lspCaps);
    const lspBad = await callTool("remote_lsp", { op: "rename", path: "mod.py" });
    check("lsp rejects an unknown op", lspBad.ok === false && lspBad.code === "REMOTE_INVALID_ARGUMENT", lspBad);
    const lspNoPath = await callTool("remote_lsp", { op: "definition" });
    check("lsp requires a path for semantic ops", lspNoPath.ok === false && lspNoPath.code === "REMOTE_INVALID_ARGUMENT", lspNoPath);

    /* offline patch drafts --------------------------------------------- */
    runner.on("fs.hash", (request) => ok({
      entries: (request.paths ?? []).map((path) => ({ path, exists: true, version: "sha256:base", size: 1 }))
    }));
    const draftPatch = "--- a/a.txt\n+++ b/a.txt\n@@ -1 +1 @@\n-a\n+b\n";
    const draft = await callTool("remote_patch", { patch: draftPatch, offline_draft: true });
    check("draft stored", draft.ok === true && /^ob-/.test(draft.draft_id ?? "") && draft.base_versions === true, draft);
    const statusWithDraft = await callTool("remote_workspace", { op: "status" });
    check("status counts draft", statusWithDraft.drafts === 1, statusWithDraft.drafts);
    const appliedDraft = await callTool("remote_patch", { outbox_id: draft.draft_id });
    check("draft applied", appliedDraft.ok === true && appliedDraft.draft_id === draft.draft_id, appliedDraft);
    const statusAfterApply = await callTool("remote_workspace", { op: "status" });
    check("draft cleared", statusAfterApply.drafts === 0, statusAfterApply.drafts);

    const draft2 = await callTool("remote_patch", { patch: draftPatch, offline_draft: true });
    runner.on("fs.patch", () => fail("REMOTE_STALE_VERSION", "conflict"));
    const conflicted = await callTool("remote_patch", { outbox_id: draft2.draft_id });
    check("conflict keeps draft", conflicted.ok === false && conflicted.code === "REMOTE_STALE_VERSION", conflicted);
    const statusConflict = await callTool("remote_workspace", { op: "status" });
    check("conflicted draft retained", statusConflict.drafts === 1, statusConflict.drafts);
    runner.on("fs.patch", patchHandler);

    /* draft preflight: per-file report and conflict diff (#17) ---------- */
    const baseHash = (request) => ok({
      entries: (request.paths ?? []).map((path) => ({ path, exists: true, version: "sha256:base", size: 1 }))
    });
    const draft3 = await callTool("remote_patch", { patch: draftPatch, offline_draft: true });
    const patchCalls = runner.requests.filter((request) => request.op === "fs.patch").length;
    const preflightDry = await callTool("remote_patch", { outbox_id: draft3.draft_id, dry_run: true });
    check("draft dry-run reports every file", preflightDry.ok === true && preflightDry.dry_run === true
      && preflightDry.files?.[0]?.status === "clean" && preflightDry.files?.[0]?.path === "a.txt", preflightDry);
    check("draft dry-run writes nothing",
      runner.requests.filter((request) => request.op === "fs.patch").length === patchCalls,
      runner.requests.filter((request) => request.op === "fs.patch").length);

    runner.on("fs.hash", (request) => ok({
      entries: (request.paths ?? []).map((path) => ({ path, exists: true, version: "sha256:moved", size: 1 }))
    }));
    runner.on("fs.read", () => ok({ path: "a.txt", version: "sha256:moved", offset: 1, content: "changed\n", eof: true, total_lines: 1 }));
    const drifted = await callTool("remote_patch", { outbox_id: draft3.draft_id });
    check("a drifted draft is refused before any write", drifted.ok === false
      && drifted.code === "REMOTE_DRAFT_CONFLICT"
      && runner.requests.filter((request) => request.op === "fs.patch").length === patchCalls, drifted);
    const conflict = drifted.details?.conflicts?.[0];
    check("the conflict names the file and both versions", conflict?.path === "a.txt"
      && conflict?.expected === "sha256:base" && conflict?.current === "sha256:moved", conflict);
    check("the conflict carries the draft hunk and the current region",
      String(conflict?.draft_hunk ?? "").includes("@@ -1 +1 @@")
      && conflict?.current_region?.text?.includes("changed"), conflict);
    const keptStatus = await callTool("remote_workspace", { op: "status" });
    check("the refused draft is kept for retry", keptStatus.drafts >= 1 && keptStatus.drafts === 2, keptStatus);

    runner.on("fs.hash", baseHash);
    runner.on("fs.read", readHandler);
    const recovered = await callTool("remote_patch", { outbox_id: draft3.draft_id });
    check("the kept draft applies once the file matches again", recovered.ok === true
      && recovered.draft_id === draft3.draft_id, recovered);

    /* draft reminder on reconnect --------------------------------------- */
    const draft4 = await callTool("remote_patch", { patch: draftPatch, offline_draft: true });
    const draftInbox = [];
    const draftAgent = { id: "test-session", inject: (message) => draftInbox.push(message) };
    const announced = new Set();
    const reminded = announcePendingDrafts({ state: remoteApi.state, sessionId: "test-session", agent: draftAgent, announced });
    check("reconnecting reminds the session about its drafts", reminded >= 1 && draftInbox.length === 1, { reminded, inbox: draftInbox.length });
    const reminderText = String(draftInbox[0]?.content?.[0]?.text ?? "");
    check("the reminder names the draft and how to apply it",
      reminderText.includes(draft4.draft_id) && reminderText.includes("remote_patch outbox_id="), reminderText);
    check("the reminder is a producer notice", draftInbox[0]?.source?.kind === "ssh" && draftInbox[0]?.source?.form === "notice", draftInbox[0]?.source);
    check("reopening the same session stays silent",
      announcePendingDrafts({ state: remoteApi.state, sessionId: "test-session", agent: draftAgent, announced }) === 0
      && draftInbox.length === 1, draftInbox.length);

    /* offline cache-scope search --------------------------------------- */
    runner.offline = true;
    const cachedGrepResult = await callTool("remote_grep", { pattern: "alpha" });
    check("cached grep", cachedGrepResult.ok === true && cachedGrepResult.scope === "cache"
      && cachedGrepResult.matches?.some((match) => match.path === "a.txt"), cachedGrepResult);
    const cachedGlobResult = await callTool("remote_glob", { pattern: "*.txt" });
    check("cached glob", cachedGlobResult.ok === true && cachedGlobResult.scope === "cache"
      && cachedGlobResult.paths?.includes("a.txt"), cachedGlobResult);
    const cachedListResult = await callTool("remote_list", {});
    check("cached list", cachedListResult.ok === true && cachedListResult.scope === "cache"
      && cachedListResult.entries?.some((entry) => entry.path === "a.txt"), cachedListResult);
    runner.offline = false;

    /* multi-server workspaces ------------------------------------------ */
    runner.files.set("/ws2/b.txt", { version: "sha256:w2", content: "two\n" });
    const bind2 = await callTool("remote_workspace", { op: "bind", server: "s2", root: "/ws2" });
    check("second bind", bind2.ok === true && bind2.workspace_id !== workspaceId, bind2);
    const readWs2 = await callTool("remote_read", { path: "b.txt", workspace: bind2.workspace_id });
    check("read routed to s2", readWs2.ok === true && readWs2.server === "s2" && readWs2.content === "1: two\n", readWs2);
    const lastRead = [...runner.requests].reverse().find((request) => request.op === "fs.read");
    check("request roots follow workspace", lastRead?.roots?.[0] === "/ws2", lastRead?.roots);
    const listedBoth = await callTool("remote_workspace", { op: "list" });
    check("two workspaces listed", listedBoth.ok === true && listedBoth.count === 2, listedBoth);
    const otherSession = await callTool("remote_workspace", { op: "list" }, { agent: { session: { id: "other-session" } } });
    check("other session sees none", otherSession.ok === true && otherSession.count === 0, otherSession);

    /* unbind ------------------------------------------------------------ */
    const unbound = await callTool("remote_workspace", { op: "unbind", workspace: workspaceId });
    check("unbind ok", unbound.ok === true && unbound.removed?.workspace_id === workspaceId, unbound);
    const unbound2 = await callTool("remote_workspace", { op: "unbind", workspace: bind2.workspace_id });
    check("second unbind", unbound2.ok === true && unbound2.removed?.workspace_id === bind2.workspace_id, unbound2);
    const empty = await callTool("remote_workspace", { op: "list" });
    check("all unbound", empty.ok === true && empty.count === 0, empty);

    /* re-bind with a different label stays one workspace ------------------ */
    const relabel = await callTool("remote_workspace", { op: "bind", server: "s1", root: "/ws", label: "renamed label" });
    check("relabel keeps the same workspace id", relabel.ok === true && relabel.workspace_id === workspaceId && relabel.workspace?.label === "renamed label", relabel);
    const one = await callTool("remote_workspace", { op: "list" });
    check("relabel does not create a second binding row", one.ok === true && one.count === 1 && one.workspaces?.[0]?.label === "renamed label", one);

    /* prune: archived sessions' bindings are dropped, live ones kept ------ */
    const { mkdirSync, writeFileSync } = await import("node:fs");
    mkdirSync(join(home, "storages"), { recursive: true });
    writeFileSync(join(home, "storages", "workspace.json"), JSON.stringify({ global: { archivedSessionIds: ["session-archived", "session-other"] } }));
    const archBind = await callTool("remote_workspace", { op: "bind", server: "s1", root: "/ws" }, { agent: { session: { id: "session-archived" } } });
    const liveBind = await callTool("remote_workspace", { op: "bind", server: "s2", root: "/ws2" }, { agent: { session: { id: "session-live" } } });
    check("setup: archived and live bindings exist", archBind.ok === true && liveBind.ok === true && archBind.workspace_id !== liveBind.workspace_id, { archBind, liveBind });
    const pruned = await callTool("remote_workspace", { op: "prune" }, { agent: { session: { id: "session-live" } } });
    check("prune removes only the archived session's binding", pruned.ok === true && pruned.count === 1 && pruned.removed?.[0]?.workspace_id === archBind.workspace_id, pruned);
    const afterPrune = await callTool("remote_workspace", { op: "list" }, { agent: { session: { id: "session-live" } } });
    const afterPruneDefault = await callTool("remote_workspace", { op: "list" });
    check("prune keeps live and current-session bindings", afterPrune.ok === true && afterPrune.count === 1 && afterPrune.workspaces?.[0]?.workspace_id === liveBind.workspace_id && afterPruneDefault.ok === true && afterPruneDefault.count === 1 && afterPruneDefault.workspaces?.[0]?.label === "renamed label", { afterPrune, afterPruneDefault });
    const prunedAgain = await callTool("remote_workspace", { op: "prune" }, { agent: { session: { id: "session-live" } } });
    check("prune is idempotent", prunedAgain.ok === true && prunedAgain.count === 0, prunedAgain);
    const ledger = readFileSync(join(home, "remote-workspace", "bindings.jsonl"), "utf8");
    const ledgerRows = ledger.split("\n").filter((line) => line.trim().length > 0).map((line) => JSON.parse(line));
    const purgedRows = readFileSync(join(home, "remote-workspace", "bindings-purged.jsonl"), "utf8")
      .split("\n").filter((line) => line.trim().length > 0).map((line) => JSON.parse(line));
    const liveBinds = ledgerRows.filter((row) => row.kind === "bind");
    // Test-session bindings are written with session "test-session"; that id is not in
    // the fake archive list, so only the genuine archived-session row is removed.
    check("prune removes only rows owned by archived sessions and records the removal in the audit file",
      purgedRows.length === 1 && purgedRows[0].workspace_id === archBind.workspace_id && purgedRows[0].reason === "archived-session"
      && liveBinds.every((row) => row.session !== "session-archived")
      && liveBinds.length === 2, { ledgerRows, purgedRows });
    const exact = await callTool("remote_workspace", { op: "unbind", workspace: liveBind.workspace_id }, { agent: { session: { id: "session-live" } } });
    check("live session can still unbind its own workspace", exact.ok === true && exact.removed?.workspace_id === liveBind.workspace_id, exact);
    const gone = await callTool("remote_workspace", { op: "list" }, { agent: { session: { id: "session-live" } } });
    check("unbinding the last live row leaves none", gone.ok === true && gone.count === 0, gone);
  } finally {
    if (previousHome === undefined) delete process.env.DSH_HOME;
    else process.env.DSH_HOME = previousHome;
    rmSync(home, { recursive: true, force: true });
  }

  console.log(`\nremote tools: ${passed} passed, ${failed} failed`);
  if (failed > 0) {
    console.error(failures.join("\n"));
    process.exitCode = 1;
  }
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
