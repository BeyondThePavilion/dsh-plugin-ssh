/**
 * Offline git contract tests: the runner's git op against a real throwaway repo.
 * Covers read-only commands, checkpoint/restore/commit and the scope guard.
 */

import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { opId, request } from "./support/runner-process.mjs";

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

function git(repo, args) {
  return execFileSync("git", ["-C", repo, ...args], { encoding: "utf8" });
}

async function main() {
  const home = mkdtempSync(join(tmpdir(), "dsh-git-"));
  const workspace = join(home, "ws");
  const repo = join(workspace, "repo");
  mkdirSync(repo, { recursive: true });
  try {
    git(repo, ["init", "-q", "-b", "main"]);
    git(repo, ["config", "user.email", "test@example.invalid"]);
    git(repo, ["config", "user.name", "Test"]);
    writeFileSync(join(repo, "a.txt"), "old\n");
    writeFileSync(join(repo, "keep.txt"), "keep\n");
    git(repo, ["add", "-A"]);
    git(repo, ["commit", "-q", "-m", "initial"]);
    writeFileSync(join(repo, "a.txt"), "new\n");
    writeFileSync(join(repo, "b.txt"), "untracked\n");
    writeFileSync(join(repo, "config.yaml"), "lr: 1e-4\nseed: 7\n");

    const status = await request(home, workspace, { op: "git", sub: "status", path: "repo" });
    check("status ok", status.ok === true && status.result?.exit_code === 0, status);
    check("status mentions modified", /M a\.txt/.test(status.result?.stdout ?? ""), status.result?.stdout);
    check("status mentions untracked", /\?\? b\.txt/.test(status.result?.stdout ?? ""), status.result?.stdout);
    check("status reports repo", status.result?.repo?.endsWith("/repo"), status.result?.repo);

    const diff = await request(home, workspace, { op: "git", sub: "diff", path: "repo" });
    check("diff ok", diff.ok === true && diff.result?.stdout.includes("-old") && diff.result?.stdout.includes("+new"), diff.result?.stdout);

    const log = await request(home, workspace, { op: "git", sub: "log", path: "repo", limit: 5 });
    check("log ok", log.ok === true && log.result?.stdout.includes("initial"), log.result?.stdout);

    const branch = await request(home, workspace, { op: "git", sub: "branch", path: "repo" });
    check("branch ok", branch.ok === true && branch.result?.stdout.includes("main"), branch.result?.stdout);

    const worktrees = await request(home, workspace, { op: "git", sub: "worktree_list", path: "repo" });
    check("worktree list ok", worktrees.ok === true && worktrees.result?.stdout.includes("repo"), worktrees.result?.stdout);

    /* experiment worktrees --------------------------------------------- */
    const wtPath = join(workspace, ".dsh-worktrees", "exp1");
    const wtCreated = await request(home, workspace, {
      op: "git", sub: "worktree_add", path: "repo", name: "exp1", op_id: opId("wt")
    });
    check("worktree created", wtCreated.ok === true && wtCreated.result?.created === true, wtCreated);
    check("worktree gets its own branch and sibling path",
      wtCreated.result?.worktree?.branch === "dsh/wt-exp1"
      && wtCreated.result?.worktree?.abs_path === realpathSync(wtPath), wtCreated.result?.worktree);
    check("worktree exists on disk with its own git link", existsSync(join(wtPath, ".git")), wtPath);
    check("worktree checks out HEAD",
      git(wtPath, ["rev-parse", "HEAD"]).trim() === git(repo, ["rev-parse", "HEAD"]).trim());
    check("the experiment branch exists in the repo",
      git(repo, ["branch", "--list", "dsh/wt-exp1"]).includes("dsh/wt-exp1"));
    const wtListed = await request(home, workspace, { op: "git", sub: "worktree_list", path: "repo" });
    check("worktree appears in the list", String(wtListed.result?.stdout ?? "").includes(wtPath), wtListed.result?.stdout);
    const wtDup = await request(home, workspace, {
      op: "git", sub: "worktree_add", path: "repo", name: "exp1", op_id: opId("wt")
    });
    check("an existing worktree is refused", wtDup.ok === false && wtDup.code === "REMOTE_EXISTS", wtDup);
    const wtOutside = await request(home, workspace, {
      op: "git", sub: "worktree_add", path: "repo", name: "x", dest: join(home, "outside"), op_id: opId("wt")
    });
    check("a worktree outside the writable root is refused",
      wtOutside.ok === false && wtOutside.code === "REMOTE_SCOPE_DENIED", wtOutside);
    writeFileSync(join(wtPath, "wip.txt"), "wip\n");
    const wtDirty = await request(home, workspace, {
      op: "git", sub: "worktree_remove", path: "repo", dest: wtPath, op_id: opId("wt")
    });
    check("a dirty worktree needs force", wtDirty.ok === false && wtDirty.code === "REMOTE_UNSUPPORTED", wtDirty);
    const wtRemoved = await request(home, workspace, {
      op: "git", sub: "worktree_remove", path: "repo", dest: wtPath, force: true, op_id: opId("wt")
    });
    check("worktree removed with force", wtRemoved.ok === true && wtRemoved.result?.removed === true, wtRemoved);
    check("worktree is gone from the list", !git(repo, ["worktree", "list", "--porcelain"]).includes(wtPath));

    /* provenance ----------------------------------------------------- */
    {
      const configSha = createHash("sha256").update(readFileSync(join(repo, "config.yaml"))).digest("hex");
      const provenance = await request(home, workspace, {
        op: "provenance", job_id: "job-prov-1", path: "repo", config_path: "repo/config.yaml"
      });
      check("provenance ok", provenance.ok === true && provenance.result?.repo?.endsWith("/repo"), provenance);
      check("provenance head", provenance.result?.head === git(repo, ["rev-parse", "HEAD"]).trim(), provenance.result?.head);
      check("provenance dirty counts", provenance.result?.dirty?.unstaged === 1 && provenance.result?.dirty?.untracked === 2, provenance.result?.dirty);
      check("provenance checkpoint ref", provenance.result?.checkpoint?.ref === "refs/dsh/jobs/job-prov-1", provenance.result?.checkpoint);
      check("provenance checkpoint exists", git(repo, ["rev-parse", "refs/dsh/jobs/job-prov-1"]).trim() === provenance.result?.checkpoint?.commit, provenance.result?.checkpoint);
      check("provenance config hash", provenance.result?.config?.sha256 === configSha, provenance.result?.config);
    }

    const checkpointId = opId("ck");
    const checkpoint = await request(home, workspace, {
      op: "git", sub: "checkpoint", path: "repo", name: "exp1", op_id: checkpointId
    });
    check("checkpoint captures dirty tree", checkpoint.ok === true && checkpoint.result?.clean === false && /^[0-9a-f]{40}$/.test(checkpoint.result?.commit ?? ""), checkpoint);
    check("checkpoint ref", checkpoint.result?.ref === "refs/dsh/ckpt/exp1", checkpoint.result?.ref);

    const listed = await request(home, workspace, { op: "git", sub: "checkpoints", path: "repo" });
    check("checkpoints listed", listed.ok === true && listed.result?.stdout.includes("dsh/ckpt/exp1"), listed.result?.stdout);

    writeFileSync(join(repo, "a.txt"), "later\n");
    const restore = await request(home, workspace, {
      op: "git", sub: "restore", path: "repo", ref: "refs/dsh/ckpt/exp1", paths: ["a.txt"], op_id: opId("rs")
    });
    check("restore ok", restore.ok === true && restore.result?.restored === true, restore);
    check("restore content", readFileSync(join(repo, "a.txt"), "utf8") === "new\n", readFileSync(join(repo, "a.txt"), "utf8"));

    const commit = await request(home, workspace, {
      op: "git", sub: "commit", path: "repo", message: "checkpoint commit", op_id: opId("cm")
    });
    check("commit ok", commit.ok === true && commit.result?.committed === true && /^[0-9a-f]{40}$/.test(commit.result?.commit ?? ""), commit);
    check("commit visible in log", git(repo, ["log", "--oneline"]).includes("checkpoint commit"));

    const cleanProvenance = await request(home, workspace, { op: "provenance", job_id: "job-prov-2", path: "repo" });
    check("clean provenance", cleanProvenance.ok === true && cleanProvenance.result?.checkpoint?.clean === true, cleanProvenance);
    check("clean dirty counts", cleanProvenance.result?.dirty?.staged === 0 && cleanProvenance.result?.dirty?.unstaged === 0, cleanProvenance.result?.dirty);

    const push = await request(home, workspace, { op: "git", sub: "push", path: "repo" });
    check("push refused", push.ok === false && push.code === "REMOTE_UNSUPPORTED", push);

    const outside = join(home, "outside");
    mkdirSync(outside, { recursive: true });
    git(outside, ["init", "-q", "-b", "main"]);
    const denied = await request(home, workspace, { op: "git", sub: "status", path: "../outside" });
    check("scope denies repo outside root", denied.ok === false && denied.code === "REMOTE_SCOPE_DENIED", denied);
  } finally {
    rmSync(home, { recursive: true, force: true });
  }

  console.log(`\ngit: ${passed} passed, ${failed} failed`);
  if (failed > 0) {
    console.error(failures.join("\n"));
    process.exitCode = 1;
  }
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
