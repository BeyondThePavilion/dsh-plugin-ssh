/**
 * Live git smoke against a real server: the full `remote_git` tool through the
 * runner, on a throwaway repo under `$HOME/dsh-remote-smoke`.
 *
 *   DSH_SSH_LIVE=1 DSH_SSH_LIVE_SERVERS='[...]' node test/git.live.mjs
 */

import { registerRemoteTools } from "../lib/remote/tools.js";
import { runRemote } from "../lib/ssh.js";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createLocalSubprocess, createToolkit } from "./support/toolkit.mjs";

import { servers } from "./support/live-servers.mjs";

// Keep live tests from writing bindings/cache into the real profile state.
const liveHome = mkdtempSync(join(tmpdir(), "dsh-live-"));
process.env.DSH_HOME = liveHome;
const subprocess = createLocalSubprocess();
const { ctx, callTool } = createToolkit({ subprocess });
registerRemoteTools({
  ctx,
  config: { servers, useControlMaster: false, commandTimeoutMs: 60000 },
  findServer: (key) => servers.find((server) => server.id === key || server.name === key),
  resolveSecret: async () => ({ secret: undefined }),
  serversNow: () => servers,
  log: ctx.logger
});
const exec_ = { agent: { session: { id: "live-git" } } };
let passed = 0;
let failed = 0;

function check(name, condition, detail) {
  if (condition) {
    passed += 1;
    console.log(`  ✓ ${name}`);
    return;
  }
  failed += 1;
  console.error(`  ✗ ${name}`, detail === undefined ? "" : JSON.stringify(detail).slice(0, 900));
}

const sh = (server, program) => runRemote(ctx, server, `${program}\n`, { timeoutMs: 60000, master: false });

for (const server of servers) {
  console.log(`\n=== ${server.id} ===`);
  const probe = await sh(server, 'printf "HOME=%s\\n" "$HOME"\nmkdir -p "$HOME/dsh-remote-smoke" && echo READY');
  if (probe.ok !== true) {
    check("ssh reachable", false, probe);
    continue;
  }
  const home = /HOME=(.+)/.exec(probe.stdout)?.[1]?.trim();
  const root = `${home}/dsh-remote-smoke`;
  const repo = `${root}/git-smoke`;

  const bind = await callTool("remote_workspace", { op: "bind", server: server.id, root, label: `git live ${server.id}` }, exec_);
  check("bind", bind.ok === true, bind);

  const setup = await sh(server, [
    `rm -rf ${repo}`,
    `mkdir -p ${repo}`,
    `cd ${repo}`,
    "git init -q -b main",
    "git config user.email live@example.invalid",
    "git config user.name live",
    "printf 'old\\n' > a.txt",
    "git add -A",
    "git commit -qm initial",
    "printf 'new\\n' > a.txt",
    "printf 'untracked\\n' > b.txt",
    "echo SETUP_OK"
  ].join("\n"));
  check("repo setup", setup.ok === true && setup.stdout.includes("SETUP_OK"), setup);

  const status = await callTool("remote_git", { op: "status", path: "git-smoke" }, exec_);
  check("status", status.ok === true && /M a\.txt/.test(status.stdout ?? ""), status);

  const checkpoint = await callTool("remote_git", { op: "checkpoint", path: "git-smoke", name: "exp-live" }, exec_);
  check("checkpoint", checkpoint.ok === true && checkpoint.clean === false && checkpoint.ref === "refs/dsh/ckpt/exp-live", checkpoint);

  const checkpoints = await callTool("remote_git", { op: "checkpoints", path: "git-smoke" }, exec_);
  check("checkpoints list", checkpoints.ok === true && String(checkpoints.stdout).includes("dsh/ckpt/exp-live"), checkpoints);

  await sh(server, `printf 'later\\n' > ${repo}/a.txt`);
  const restore = await callTool("remote_git", {
    op: "restore", path: "git-smoke", ref: "refs/dsh/ckpt/exp-live", paths: ["a.txt"]
  }, exec_);
  check("restore", restore.ok === true && restore.restored === true, restore);
  const content = await callTool("remote_read", { path: "git-smoke/a.txt" }, exec_);
  check("restore content", content.ok === true && content.content === "1: new\n", content);

  const commit = await callTool("remote_git", { op: "commit", path: "git-smoke", message: "live checkpoint commit" }, exec_);
  check("commit", commit.ok === true && commit.committed === true, commit);

  const log = await callTool("remote_git", { op: "log", path: "git-smoke", limit: 5 }, exec_);
  check("log", log.ok === true && String(log.stdout).includes("live checkpoint commit"), log);

  /* experiment worktree on the real server ----------------------------- */
  const worktree = await callTool("remote_git", { op: "worktree_add", path: "git-smoke", name: "exp-live" }, exec_);
  check("worktree created", worktree.ok === true && worktree.created === true, worktree);
  check("worktree branch and location",
    worktree.worktree?.branch === "dsh/wt-exp-live"
    && String(worktree.worktree?.abs_path ?? "").endsWith("/.dsh-worktrees/exp-live"), worktree.worktree);
  const worktreeRead = await callTool("remote_read", { path: ".dsh-worktrees/exp-live/a.txt" }, exec_);
  check("worktree checks out the committed HEAD",
    worktreeRead.ok === true && worktreeRead.content === "1: new\n", worktreeRead);
  const worktreeList = await callTool("remote_git", { op: "worktree", path: "git-smoke" }, exec_);
  check("worktree listed with its own branch", worktreeList.ok === true
    && String(worktreeList.stdout).includes(".dsh-worktrees/exp-live")
    && String(worktreeList.stdout).includes("branch refs/heads/dsh/wt-exp-live"), worktreeList.stdout);
  const worktreeRemove = await callTool("remote_git", {
    op: "worktree_remove", path: "git-smoke", dest: worktree.worktree.abs_path
  }, exec_);
  check("worktree removed", worktreeRemove.ok === true && worktreeRemove.removed === true, worktreeRemove);
  const worktreeGone = await callTool("remote_fs", { op: "stat", path: ".dsh-worktrees/exp-live" }, exec_);
  check("worktree path is gone", worktreeGone.ok === true
    && worktreeGone.entries?.[0]?.exists === false, worktreeGone);

  const push = await callTool("remote_git", { op: "push", path: "git-smoke" }, exec_);
  check("push refused", push.ok === false && push.code === "REMOTE_UNSUPPORTED", push);

  const cleanup = await sh(server, `rm -rf ${repo} && echo CLEANED`);
  check("cleanup", cleanup.ok === true && cleanup.stdout.includes("CLEANED"), cleanup);
}

console.log(`\ngit live: ${passed} passed, ${failed} failed`);
process.exitCode = failed > 0 ? 1 : 0;
rmSync(liveHome, { recursive: true, force: true });
