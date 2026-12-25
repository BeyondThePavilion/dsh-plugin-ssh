/**
 * Offline contract tests for the remote runner (runner/runner.py).
 *
 * The runner is exercised as the host would exercise it: one JSON line on
 * stdin, one JSON line on stdout, with HOME pointing at a throwaway directory
 * so journals, locks and job state never touch the real ~/.dsh.
 */

import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdtempSync, mkdirSync, readFileSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const here = fileURLToPath(new URL(".", import.meta.url));
const runnerPath = resolve(here, "..", "runner", "runner.py");

let passed = 0;
let failed = 0;
const failures = [];

function check(name, condition, detail) {
  if (condition) {
    passed += 1;
    return;
  }
  failed += 1;
  failures.push(`${name}${detail === undefined ? "" : ` :: ${JSON.stringify(detail).slice(0, 600)}`}`);
  console.error(`✗ ${name}`, detail === undefined ? "" : detail);
}

function request(home, workspace, payload, { timeoutMs = 20000 } = {}) {
  return new Promise((resolvePromise, reject) => {
    const child = spawn("python3", [runnerPath, "request"], {
      cwd: home,
      env: { ...process.env, HOME: home },
      stdio: ["pipe", "pipe", "pipe"]
    });
    let stdout = "";
    let stderr = "";
    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      reject(new Error(`runner timeout: ${JSON.stringify(payload).slice(0, 200)}`));
    }, timeoutMs);
    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", (chunk) => { stdout += chunk; });
    child.stderr.on("data", (chunk) => { stderr += chunk; });
    child.on("error", (error) => { clearTimeout(timer); reject(error); });
    child.on("close", (code) => {
      clearTimeout(timer);
      const line = stdout.trim().split("\n").filter(Boolean).pop();
      if (line === undefined) {
        reject(new Error(`no response (exit ${code}): ${stderr}`));
        return;
      }
      try {
        resolvePromise(JSON.parse(line));
      } catch (error) {
        reject(new Error(`bad JSON (exit ${code}): ${line.slice(0, 300)} ${stderr}`));
      }
    });
    child.stdin.end(JSON.stringify({ protocol: 1, workspace: "ws_test", roots: [workspace], writable_roots: [workspace], ...payload }) + "\n");
  });
}

function opId(prefix) {
  return `${prefix}-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}`;
}

async function main() {
  const home = mkdtempSync(join(tmpdir(), "dsh-runner-"));
  const workspace = join(home, "ws");
  mkdirSync(workspace, { recursive: true });
  try {
    /* hello ------------------------------------------------------------- */
    {
      const response = await request(home, workspace, { op: "hello" });
      check("hello ok", response.ok === true, response);
      check("hello protocol", response.protocol === 1 && response.end === true, response);
      check("hello runner", response.result?.runner === "1.0.0", response.result);
      check("hello python", /^3\./.test(response.result?.python ?? ""), response.result);
      check("hello features", response.result?.features?.flock === true && response.result?.features?.hardlink === true, response.result?.features);
      const localSha = createHash("sha256").update(readFileSync(runnerPath)).digest("hex");
      check("hello self sha", response.result?.runner_sha256 === localSha, { got: response.result?.runner_sha256, want: localSha });
    }

    /* create + version rules -------------------------------------------- */
    const file = "notes/a.txt";
    mkdirSync(join(workspace, "notes"), { recursive: true });
    let firstVersion;
    {
      const response = await request(home, workspace, {
        op: "fs.write", op_id: opId("w1"), path: file, text: "alpha\nbeta\n"
      });
      check("write create", response.ok === true && response.result?.created === true, response);
      check("write version", /^sha256:[0-9a-f]{64}$/.test(response.result?.version ?? ""), response.result);
      firstVersion = response.result?.version;
    }
    {
      const response = await request(home, workspace, {
        op: "fs.write", op_id: opId("w2"), path: file, text: "blind overwrite\n"
      });
      check("overwrite without version refused", response.ok === false && response.code === "REMOTE_VERSION_REQUIRED", response);
    }
    {
      const response = await request(home, workspace, {
        op: "fs.write", op_id: opId("w3"), path: file, text: "stale\n", expected: `sha256:${"0".repeat(64)}`
      });
      check("stale version refused", response.ok === false && response.code === "REMOTE_STALE_VERSION", response);
      check("stale reports current", response.detail?.current === firstVersion, response.detail);
    }
    {
      const response = await request(home, workspace, {
        op: "fs.write", op_id: opId("w4"), path: file, text: "collide\n", create_only: true
      });
      check("create_only existing refused", response.ok === false && response.code === "REMOTE_EXISTS", response);
    }
    {
      const replayedId = opId("w5");
      const first = await request(home, workspace, { op: "fs.write", op_id: replayedId, path: file, text: "alpha\nbeta\n", expected: firstVersion });
      const second = await request(home, workspace, { op: "fs.write", op_id: replayedId, path: file, text: "should not apply\n", expected: firstVersion });
      check("replay first ok", first.ok === true, first);
      check("replay returns stored result", second.ok === true && second.result?.replayed === true, second);
      const read = await request(home, workspace, { op: "fs.read", path: file });
      check("replay did not re-write", read.result?.content === "alpha\nbeta\n", read.result?.content);
      firstVersion = first.result?.version;
    }

    /* read -------------------------------------------------------------- */
    {
      const response = await request(home, workspace, { op: "fs.read", path: file });
      check("read ok", response.ok === true, response);
      check("read content", response.result?.content === "alpha\nbeta\n", response.result?.content);
      check("read version matches", response.result?.version === firstVersion, { got: response.result?.version, want: firstVersion });
      check("read total lines", response.result?.total_lines === 2, response.result?.total_lines);
    }
    {
      const response = await request(home, workspace, { op: "fs.read", path: file, offset: 2, limit: 1 });
      check("read paging", response.result?.content === "beta\n", response.result?.content);
    }
    {
      const response = await request(home, workspace, { op: "fs.read", path: "missing.txt" });
      check("read missing", response.ok === false && response.code === "REMOTE_NOT_FOUND", response);
    }
    {
      const response = await request(home, workspace, { op: "fs.read", path: "../../etc/passwd" });
      check("read traversal denied", response.ok === false && response.code === "REMOTE_SCOPE_DENIED", response);
    }
    {
      const response = await request(home, workspace, { op: "fs.read", path: "/etc/passwd" });
      check("read absolute outside denied", response.ok === false && response.code === "REMOTE_SCOPE_DENIED", response);
    }
    {
      symlinkSync("/etc/passwd", join(workspace, "escape.txt"));
      const response = await request(home, workspace, { op: "fs.read", path: "escape.txt" });
      check("symlink escape denied", response.ok === false && response.code === "REMOTE_SCOPE_DENIED", response);
    }

    /* edit -------------------------------------------------------------- */
    {
      const response = await request(home, workspace, {
        op: "fs.edit", op_id: opId("e1"), path: file, expected: firstVersion,
        edits: [{ old: "beta", new: "BETA" }]
      });
      check("edit ok", response.ok === true && response.result?.applied === 1, response);
      firstVersion = response.result?.version;
      const read = await request(home, workspace, { op: "fs.read", path: file });
      check("edit content", read.result?.content === "alpha\nBETA\n", read.result?.content);
    }
    {
      const response = await request(home, workspace, {
        op: "fs.edit", op_id: opId("e2"), path: file, expected: firstVersion,
        edits: [{ old: "nope", new: "x" }]
      });
      check("edit not found", response.ok === false && response.code === "REMOTE_EDIT_NOT_FOUND", response);
    }
    {
      writeFileSync(join(workspace, "dup.txt"), "x\nx\n");
      const stat = await request(home, workspace, { op: "fs.stat", path: "dup.txt" });
      const response = await request(home, workspace, {
        op: "fs.edit", op_id: opId("e3"), path: "dup.txt", expected: stat.result?.entries?.[0]?.version,
        edits: [{ old: "x", new: "y" }]
      });
      check("edit ambiguous", response.ok === false && response.code === "REMOTE_AMBIGUOUS_EDIT", response);
    }

    /* search / list ----------------------------------------------------- */
    {
      writeFileSync(join(workspace, "notes", "b.py"), "import torch\nmodel = load()\n");
      const response = await request(home, workspace, { op: "search.grep", pattern: "torch", path: "." });
      check("grep finds", response.ok === true && response.result?.matches?.length === 1, response);
      check("grep fields", response.result?.matches?.[0]?.path === "notes/b.py" && response.result?.matches?.[0]?.line === 1, response.result?.matches?.[0]);
    }
    {
      const response = await request(home, workspace, { op: "search.grep", pattern: "[unclosed" });
      check("grep invalid pattern", response.ok === false && response.code === "REMOTE_INVALID_PATTERN", response);
    }
    {
      const response = await request(home, workspace, { op: "search.glob", pattern: "*.py" });
      check("glob basename", response.ok === true && response.result?.paths?.includes("notes/b.py"), response.result);
    }
    {
      const response = await request(home, workspace, { op: "fs.list", path: ".", depth: 2 });
      check("list depth", response.ok === true && response.result?.entries?.some((entry) => entry.path === "notes/b.py"), response.result);
    }

    /* mkdir / copy / move / delete / restore ---------------------------- */
    {
      const mkdir = await request(home, workspace, { op: "fs.mkdir", op_id: opId("m1"), path: "newdir" });
      check("mkdir", mkdir.ok === true && mkdir.result?.created === true, mkdir);
      const copy = await request(home, workspace, { op: "fs.copy", op_id: opId("c1"), path: "notes/b.py", dest: "newdir/copy.py" });
      check("copy", copy.ok === true, copy);
      const copied = await request(home, workspace, { op: "fs.stat", path: "newdir/copy.py" });
      const move = await request(home, workspace, {
        op: "fs.move", op_id: opId("mv1"), path: "newdir/copy.py", dest: "newdir/moved.py",
        expected: copied.result?.entries?.[0]?.version
      });
      check("move", move.ok === true && move.result?.source_deleted === true, move);
      const removed = await request(home, workspace, {
        op: "fs.delete", op_id: opId("d1"), path: "newdir/moved.py", expected: move.result?.version ?? (await request(home, workspace, { op: "fs.stat", path: "newdir/moved.py" })).result.entries[0].version
      });
      check("delete file", removed.ok === true && removed.result?.deleted === 1, removed);
    }
    {
      const write = await request(home, workspace, { op: "fs.write", op_id: opId("w6"), path: "restore.txt", text: "original\n" });
      const removeId = opId("d2");
      const removed = await request(home, workspace, { op: "fs.delete", op_id: removeId, path: "restore.txt", expected: write.result?.version });
      check("delete for restore", removed.ok === true, removed);
      const restored = await request(home, workspace, { op: "fs.restore", op_id: opId("r1"), snapshot_id: removeId });
      check("restore ok", restored.ok === true, restored);
      const read = await request(home, workspace, { op: "fs.read", path: "restore.txt" });
      check("restore content", read.result?.content === "original\n", read.result);
    }
    {
      const refused = await request(home, workspace, { op: "fs.delete", op_id: opId("d3"), path: "notes" });
      check("delete dir needs recursive", refused.ok === false && refused.code === "REMOTE_INVALID_ARGUMENT", refused);
    }

    /* patch ------------------------------------------------------------- */
    {
      const write = await request(home, workspace, { op: "fs.write", op_id: opId("w7"), path: "patch.txt", text: "one\ntwo\nthree\n" });
      const version = write.result?.version;
      const patch = [
        "--- a/patch.txt",
        "+++ b/patch.txt",
        "@@ -1,3 +1,3 @@",
        " one",
        "-two",
        "+TWO",
        " three",
        ""
      ].join("\n");
      const dry = await request(home, workspace, { op: "fs.patch", dry_run: true, patch, expected_versions: { "patch.txt": version } });
      check("patch dry run", dry.ok === true && dry.result?.would_apply?.length === 1, dry);
      const applied = await request(home, workspace, { op: "fs.patch", op_id: opId("p1"), patch, expected_versions: { "patch.txt": version } });
      check("patch applied", applied.ok === true && applied.result?.files?.[0]?.status === "applied", applied);
      const read = await request(home, workspace, { op: "fs.read", path: "patch.txt" });
      check("patch content", read.result?.content === "one\nTWO\nthree\n", read.result?.content);
      const stale = await request(home, workspace, { op: "fs.patch", op_id: opId("p2"), patch, expected_versions: { "patch.txt": version } });
      check("patch stale", stale.ok === false && stale.code === "REMOTE_STALE_VERSION", stale);
    }

    /* concurrency ------------------------------------------------------- */
    {
      const write = await request(home, workspace, { op: "fs.write", op_id: opId("w8"), path: "race.txt", text: "base\n" });
      const expected = write.result?.version;
      const [left, right] = await Promise.all([
        request(home, workspace, { op: "fs.write", op_id: opId("race-a"), path: "race.txt", text: "left\n", expected }),
        request(home, workspace, { op: "fs.write", op_id: opId("race-b"), path: "race.txt", text: "right\n", expected })
      ]);
      const wins = [left, right].filter((item) => item.ok === true).length;
      const stale = [left, right].filter((item) => item.code === "REMOTE_STALE_VERSION").length;
      check("concurrent write: one wins", wins === 1 && stale === 1, { left, right });
    }

    /* detached job ------------------------------------------------------ */
    {
      const started = await request(home, workspace, {
        op: "job.start", op_id: opId("j1"), cmd: "for i in 1 2 3; do echo $i; sleep 0.2; done", label: "counter"
      });
      check("job start", started.ok === true && started.result?.started === true, started);
      const jobId = started.result?.job_id;
      let state;
      for (let attempt = 0; attempt < 60; attempt += 1) {
        const status = await request(home, workspace, { op: "job.status", job_id: jobId });
        state = status.result;
        if (state?.state !== "running") break;
        await new Promise((resolvePromise) => setTimeout(resolvePromise, 100));
      }
      check("job succeeded", state?.state === "succeeded", state);
      const log = await request(home, workspace, { op: "job.log", job_id: jobId });
      check("job log", log.ok === true && /1\s*\n2\s*\n3/.test(log.result?.text ?? ""), log.result);
      check("job eof", log.result?.eof === true, log.result);
    }
    {
      const started = await request(home, workspace, { op: "job.start", op_id: opId("j2"), cmd: "sleep 30", label: "sleepy" });
      const jobId = started.result?.job_id;
      const cancelled = await request(home, workspace, { op: "job.cancel", job_id: jobId });
      check("job cancel requested", cancelled.ok === true && cancelled.result?.cancelled_now === true, cancelled);
      let state;
      for (let attempt = 0; attempt < 80; attempt += 1) {
        const status = await request(home, workspace, { op: "job.status", job_id: jobId });
        state = status.result;
        if (state?.state !== "running") break;
        await new Promise((resolvePromise) => setTimeout(resolvePromise, 100));
      }
      check("job cancelled", state?.state === "cancelled" && state?.rc === 143, state);
    }
    /* job.start idempotency + explicit retry ---------------------------- */
    {
      const started = await request(home, workspace, { op: "job.start", job_id: opId("jr"), cmd: "echo first-run" });
      const jobId = started.result?.job_id;
      let state;
      for (let attempt = 0; attempt < 60; attempt += 1) {
        const status = await request(home, workspace, { op: "job.status", job_id: jobId });
        state = status.result;
        if (state?.state !== "running") break;
        await new Promise((resolvePromise) => setTimeout(resolvePromise, 100));
      }
      check("idempotency probe job succeeded", state?.state === "succeeded", state);

      const again = await request(home, workspace, { op: "job.start", job_id: jobId, cmd: "echo second-run" });
      check("job.start returns an existing record instead of re-running",
        again.ok === true && again.result?.existing === true && again.result?.state === "succeeded", again);
      const log = await request(home, workspace, { op: "job.log", job_id: jobId });
      check("the first run's log is untouched",
        /first-run/.test(log.result?.text ?? "") && !/second-run/.test(log.result?.text ?? ""), log.result?.text);

      const retried = await request(home, workspace, { op: "job.retry", job_id: jobId });
      check("job.retry is the explicit re-run", retried.ok === true && retried.result?.retried === true, retried);
      let final;
      for (let attempt = 0; attempt < 60; attempt += 1) {
        const status = await request(home, workspace, { op: "job.status", job_id: jobId });
        final = status.result;
        if (final?.state !== "running") break;
        await new Promise((resolvePromise) => setTimeout(resolvePromise, 100));
      }
      check("the retried job succeeds", final?.state === "succeeded", final);
      const both = await request(home, workspace, { op: "job.log", job_id: jobId });
      check("the retry replays the stored command and appends to the log",
        ((both.result?.text ?? "").match(/first-run/g) ?? []).length === 2
          && !/second-run/.test(both.result?.text ?? ""),
        both.result?.text);
    }

  } finally {
    rmSync(home, { recursive: true, force: true });
  }

  console.log(`\nrunner: ${passed} passed, ${failed} failed`);
  if (failed > 0) {
    console.error(failures.join("\n"));
    process.exitCode = 1;
  }
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
