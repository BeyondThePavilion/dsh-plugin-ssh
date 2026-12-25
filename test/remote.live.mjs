/**
 * Live G1/G2 smoke for the remote workspace: deploy the runner on real servers,
 * then exercise bind / read / write / edit / grep / delete / restore through the
 * actual `remote_*` tools over the system ssh client.
 *
 *   DSH_SSH_LIVE=1 \
 *   DSH_SSH_LIVE_SERVERS='[{"id":"gpu","host":"gpu.example.org","user":"demo"}]' \
 *   node test/remote.live.mjs
 *
 * Off by default: it needs network access and writes only inside
 * `$HOME/dsh-remote-smoke`.
 */

import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { registerRemoteTools } from "../lib/remote/tools.js";
import { announcePendingDrafts } from "../lib/remote/notice.js";
import { LocalState } from "../lib/remote/state.js";
import { runRemote } from "../lib/ssh.js";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createLocalSubprocess, createToolkit } from "./support/toolkit.mjs";

const runnerPath = fileURLToPath(new URL("../runner/runner.py", import.meta.url));
const localSha = createHash("sha256").update(readFileSync(runnerPath)).digest("hex");

import { servers } from "./support/live-servers.mjs";

// Keep live tests from writing bindings/cache into the real profile state.
const liveHome = mkdtempSync(join(tmpdir(), "dsh-live-"));
process.env.DSH_HOME = liveHome;
const subprocess = createLocalSubprocess();
const { ctx, callTool } = createToolkit({ subprocess });
const findServer = (key) => servers.find((server) => server.id === key || server.name === key || server.host === key);
registerRemoteTools({
  ctx,
  config: { servers, useControlMaster: false, commandTimeoutMs: 60000, remoteCacheMaxMb: 64 },
  findServer,
  resolveSecret: async (server) => (server.auth === "password"
    ? { error: { ok: false, code: "credential_missing", message: "live test only supports auth=agent" } }
    : { secret: undefined }),
  serversNow: () => servers,
  log: ctx.logger
});

const exec_ = { agent: { session: { id: "live" } } };
let passed = 0;
let failed = 0;
const report = [];

function check(name, condition, detail) {
  if (condition) {
    passed += 1;
    console.log(`  ✓ ${name}`);
    return true;
  }
  failed += 1;
  console.error(`  ✗ ${name}`, detail === undefined ? "" : JSON.stringify(detail).slice(0, 800));
  return false;
}

for (const server of servers) {
  console.log(`\n=== ${server.id} (${server.user}@${server.host}) ===`);
  const started = Date.now();
  const probe = await runRemote(ctx, server, 'printf "HOME=%s\\n" "$HOME"\nmkdir -p "$HOME/dsh-remote-smoke" && echo READY\n', {
    timeoutMs: 30000,
    master: false
  });
  if (probe.ok !== true) {
    check("ssh reachable", false, probe);
    report.push({ server: server.id, ok: false, stage: "ssh", error: probe });
    continue;
  }
  check("ssh reachable", probe.stdout.includes("READY"), probe);
  const home = /HOME=(.+)/.exec(probe.stdout)?.[1]?.trim();
  const root = `${home}/dsh-remote-smoke`;

  const bound = await callTool("remote_workspace", { op: "bind", server: server.id, root, label: `live ${server.id}` }, exec_);
  check("bind", bound.ok === true, bound);
  if (bound.ok !== true) {
    report.push({ server: server.id, ok: false, stage: "bind", error: bound });
    continue;
  }
  check("runner sha matches", bound.runner?.sha256 === localSha, { remote: bound.runner?.sha256, local: localSha });
  check("capabilities", bound.capabilities?.flock === true && bound.capabilities?.hardlink === true, bound.capabilities);
  check("python3 present", /^3\./.test(bound.runner?.python ?? ""), bound.runner);

  const workspaceId = bound.workspace_id;
  const path = `smoke-${Date.now()}.txt`;
  const content = "hello from dsh\nline2\nline3\n";
  const write = await callTool("remote_write", { path, content }, exec_);
  check("write create", write.ok === true && write.created === true, write);
  const version1 = write.version;

  const read1 = await callTool("remote_read", { path }, exec_);
  check("read version", read1.ok === true && read1.version === version1, read1);
  check("read content numbered", read1.content === "1: hello from dsh\n2: line2\n3: line3\n", read1.content);

  const edit = await callTool("remote_edit", {
    path,
    expected_version: version1,
    edits: [{ old: "line2", new: "LINE2" }]
  }, exec_);
  check("edit", edit.ok === true && edit.applied === 1, edit);
  const version2 = edit.version;

  const read2 = await callTool("remote_read", { path }, exec_);
  check("edit visible", read2.ok === true && read2.content?.includes("2: LINE2"), read2);

  const staleWrite = await callTool("remote_write", { path, content: "nope\n", expected_version: version1 }, exec_);
  check("stale write refused", staleWrite.ok === false && staleWrite.code === "REMOTE_STALE_VERSION", staleWrite);

  const grep = await callTool("remote_grep", { pattern: "LINE2", include: ["*.txt"], path: "." }, exec_);
  check("grep", grep.ok === true && grep.matches?.some((match) => match.path.endsWith(path)), grep);

  const glob = await callTool("remote_glob", { pattern: "*.txt", max_results: 50 }, exec_);
  check("glob", glob.ok === true && glob.paths?.includes(path), glob);

  const listed = await callTool("remote_list", { path: ".", depth: 1, limit: 100 }, exec_);
  check("list", listed.ok === true && listed.entries?.some((entry) => entry.name === path), listed);

  const stat = await callTool("remote_fs", { op: "stat", path }, exec_);
  check("stat version", stat.ok === true && stat.entries?.[0]?.version === version2, stat);

  const removed = await callTool("remote_fs", { op: "delete", path, expected_version: version2 }, exec_);
  check("delete", removed.ok === true && removed.deleted === 1, removed);

  const restored = await callTool("remote_fs", { op: "restore", snapshot_id: removed.op_id }, exec_);
  check("restore", restored.ok === true, restored);
  const read3 = await callTool("remote_read", { path }, exec_);
  check("restore content", read3.ok === true && read3.content === "1: hello from dsh\n2: LINE2\n3: line3\n", read3.content);

  /* offline draft preflight on a real server (#17) ------------------- */
  const draftName = `draft-${Date.now()}.txt`;
  const draftWrite = await callTool("remote_write", { path: draftName, content: "one\ntwo\n" }, exec_);
  check("draft file written", draftWrite.ok === true, draftWrite);
  const draftPatch = `--- a/${draftName}\n+++ b/${draftName}\n@@ -1,2 +1,2 @@\n one\n-two\n+TWO\n`;
  const madeDraft = await callTool("remote_patch", { patch: draftPatch, offline_draft: true }, exec_);
  check("draft captured with a base version", madeDraft.ok === true && /^ob-/.test(madeDraft.draft_id ?? "") && madeDraft.base_versions === true, madeDraft);
  const draftDry = await callTool("remote_patch", { outbox_id: madeDraft.draft_id, dry_run: true }, exec_);
  check("draft dry-run is clean before the file moves",
    draftDry.ok === true && draftDry.files?.[0]?.status === "clean", draftDry);
  const movedWrite = await callTool("remote_write", { path: draftName, content: "one\nchanged\n", expected_version: draftWrite.version }, exec_);
  check("file moved while the draft waited", movedWrite.ok === true, movedWrite);
  const refused = await callTool("remote_patch", { outbox_id: madeDraft.draft_id }, exec_);
  check("drifted draft is refused with a conflict report",
    refused.ok === false && refused.code === "REMOTE_DRAFT_CONFLICT"
      && refused.details?.conflicts?.[0]?.path === draftName, refused);
  const draftConflict = refused.details?.conflicts?.[0];
  check("conflict reports both versions", draftConflict?.current === movedWrite.version
    && draftConflict?.expected === draftWrite.version, draftConflict);
  check("conflict shows the draft hunk and the live region",
    String(draftConflict?.draft_hunk ?? "").includes("@@ -1,2 +1,2 @@")
      && (draftConflict?.draft_removed ?? []).includes("two")
      && String(draftConflict?.current_region?.text ?? "").includes("changed"), draftConflict);
  const stillMoved = await callTool("remote_read", { path: draftName }, exec_);
  check("the refused draft wrote nothing", stillMoved.ok === true && stillMoved.version === movedWrite.version
    && String(stillMoved.content).includes("changed"), stillMoved);
  const reminderInbox = [];
  const reminded = announcePendingDrafts({
    state: new LocalState(),
    sessionId: "live",
    agent: { id: "live", inject: (message) => reminderInbox.push(message) },
    announced: new Set()
  });
  check("a session is reminded of the pending draft", reminded >= 1
    && String(reminderInbox[0]?.content?.[0]?.text ?? "").includes(madeDraft.draft_id), reminded);
  const draftCleanup = await callTool("remote_fs", { op: "delete", path: draftName, expected_version: stillMoved.version }, exec_);
  check("draft fixture cleaned up", draftCleanup.ok === true, draftCleanup);

  const offline = await callTool("remote_read", { path: "definitely-missing.txt" }, exec_);
  check("missing file", offline.ok === false && offline.code === "REMOTE_NOT_FOUND", offline);

  const deniedAbsolute = await callTool("remote_read", { path: "/etc/passwd" }, exec_);
  check("scope denies absolute outside", deniedAbsolute.ok === false && deniedAbsolute.code === "REMOTE_SCOPE_DENIED", deniedAbsolute);
  const deniedTraversal = await callTool("remote_read", { path: "../../etc/passwd" }, exec_);
  check("scope denies traversal", deniedTraversal.ok === false && deniedTraversal.code === "REMOTE_SCOPE_DENIED", deniedTraversal);

  const link = `escape-${Date.now()}`;
  await runRemote(ctx, server, `ln -sf /etc/passwd ${root}/${link}\necho LINKED\n`, { timeoutMs: 20000, master: false });
  const deniedLink = await callTool("remote_read", { path: link }, exec_);
  check("scope denies symlink escape", deniedLink.ok === false && deniedLink.code === "REMOTE_SCOPE_DENIED", deniedLink);
  await runRemote(ctx, server, `rm -f ${root}/${link}\necho OK\n`, { timeoutMs: 20000, master: false });

  const noVersion = await callTool("remote_fs", { op: "delete", path }, exec_);
  check("delete without version refused", noVersion.ok === false && noVersion.code === "REMOTE_VERSION_REQUIRED", noVersion);

  // Simulated network loss: point the route at a ProxyCommand that always
  // fails. The transport is genuinely down, so this exercises the real
  // offline branch (cache read with stale, mutation refused).
  const originalRoute = server.route;
  server.route = "command";
  server.proxyCommand = "false";
  const staleRead = await callTool("remote_read", { path }, exec_);
  check("offline read serves stale cache", staleRead.ok === true && staleRead.stale === true && staleRead.offline === true, staleRead);
  check("offline read uses the last cached version", staleRead.version === read3.version, { offline: staleRead.version, live: read3.version });
  check("offline read says why", typeof staleRead.notice === "string" && staleRead.notice.includes("离线缓存"), staleRead.notice);
  const offlineWrite = await callTool("remote_write", { path, content: "offline\n", expected_version: read3.version }, exec_);
  check("offline write refused", offlineWrite.ok === false && offlineWrite.code === "REMOTE_OFFLINE", offlineWrite);
  server.route = originalRoute;
  delete server.proxyCommand;

  const cleanup = await callTool("remote_fs", { op: "delete", path, expected_version: read3.version }, exec_);
  check("cleanup", cleanup.ok === true, cleanup);

  const elapsed = Date.now() - started;
  report.push({
    server: server.id,
    ok: true,
    root,
    workspace: workspaceId,
    runner: bound.runner,
    capabilities: bound.capabilities,
    elapsed_ms: elapsed
  });
  console.log(`  runner=${bound.runner?.sha256?.slice(0, 12)} python=${bound.runner?.python} rg=${bound.capabilities?.rg ?? "absent"} fd=${bound.capabilities?.fd ?? "absent"}`);
}

console.log(`\nlive: ${passed} passed, ${failed} failed`);
console.log(JSON.stringify({ report, local_runner_sha256: localSha }, null, 2));
process.exitCode = failed > 0 ? 1 : 0;
rmSync(liveHome, { recursive: true, force: true });
