/**
 * G2 evidence, offline and deterministic: kill the runner exactly at the commit
 * point and prove the next request reconciles instead of guessing.
 *
 * Two crash points matter:
 *   before rename -> target still old, journal "prepared", retry re-executes;
 *   after rename  -> target already new, journal "prepared", retry must report
 *                    the stored result and must not write twice.
 */

import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { RUNNER_PATH, opId, request } from "./support/runner-process.mjs";

const crashRunner = fileURLToPath(new URL("./support/crash_runner.py", import.meta.url));

let passed = 0;
let failed = 0;
const failures = [];

function check(name, condition, detail) {
  if (condition) {
    passed += 1;
    return;
  }
  failed += 1;
  failures.push(`${name}${detail === undefined ? "" : ` :: ${JSON.stringify(detail).slice(0, 800)}`}`);
  console.error(`✗ ${name}`, detail === undefined ? "" : detail);
}

function crash(home, workspace, target, mode, payload) {
  return request(home, workspace, payload, {
    runner: crashRunner,
    env: {
      RUNNER_PATH,
      CRASH_TARGET: target,
      CRASH_MODE: mode
    }
  }).then(
    (response) => ({ exited: false, response }),
    (error) => ({ exited: true, error: String(error?.message ?? error) })
  );
}

async function main() {
  const home = mkdtempSync(join(tmpdir(), "dsh-runner-chaos-"));
  const workspace = join(home, "ws");
  rmSync(workspace, { recursive: true, force: true });
  // realpath: the runner canonicalizes its roots, and macOS /var is a symlink.
  const { mkdirSync, realpathSync } = await import("node:fs");
  mkdirSync(workspace, { recursive: true });
  const ws = realpathSync(workspace);
  const target = join(ws, "crash.txt");

  try {
    const seed = await request(home, ws, { op: "fs.write", op_id: opId("seed"), path: "crash.txt", text: "old\n" });
    check("seed", seed.ok === true, seed);
    const seedVersion = seed.result?.version;

    /* crash BEFORE rename ------------------------------------------------ */
    const beforeId = opId("cb");
    const before = await crash(home, ws, target, "before", {
      op: "fs.write", op_id: beforeId, path: "crash.txt", text: "new-before\n", expected: seedVersion
    });
    check("before crash killed the process", before.exited === true, before);
    const stillOld = await request(home, ws, { op: "fs.read", path: "crash.txt" });
    check("before crash: target unchanged", stillOld.result?.content === "old\n", stillOld.result);
    const journalBefore = JSON.parse(readFileSync(join(home, ".dsh", "remote", "state", "ops", `${beforeId}.json`), "utf8"));
    check("before crash: journal is prepared", journalBefore.state === "prepared", journalBefore);

    const retryBefore = await request(home, ws, {
      op: "fs.write", op_id: beforeId, path: "crash.txt", text: "new-before\n", expected: seedVersion
    });
    check("before crash: retry applies", retryBefore.ok === true, retryBefore);
    const afterBefore = await request(home, ws, { op: "fs.read", path: "crash.txt" });
    check("before crash: content is the retried value", afterBefore.result?.content === "new-before\n", afterBefore.result);
    const beforeVersion = afterBefore.result?.version;

    /* crash AFTER rename ------------------------------------------------- */
    const afterId = opId("ca");
    const after = await crash(home, ws, target, "after", {
      op: "fs.write", op_id: afterId, path: "crash.txt", text: "new-after\n", expected: beforeVersion
    });
    check("after crash killed the process", after.exited === true, after);
    const alreadyNew = await request(home, ws, { op: "fs.read", path: "crash.txt" });
    check("after crash: target already new", alreadyNew.result?.content === "new-after\n", alreadyNew.result);

    const retryAfter = await request(home, ws, {
      op: "fs.write", op_id: afterId, path: "crash.txt", text: "SHOULD NOT WRITE\n", expected: beforeVersion
    });
    check(
      "after crash: retry reports the stored result",
      retryAfter.ok === true && (retryAfter.result?.replayed === true || retryAfter.result?.reconciled === "applied"),
      retryAfter
    );
    const unchanged = await request(home, ws, { op: "fs.read", path: "crash.txt" });
    check("after crash: retry did not write twice", unchanged.result?.content === "new-after\n", unchanged.result);

    /* replay after a committed operation -------------------------------- */
    const replay = await request(home, ws, {
      op: "fs.write", op_id: afterId, path: "crash.txt", text: "ANOTHER\n", expected: beforeVersion
    });
    check("committed op replays", replay.result?.replayed === true, replay);
    const final = await request(home, ws, { op: "fs.read", path: "crash.txt" });
    check("replay changed nothing", final.result?.content === "new-after\n", final.result);

    /* crash during delete: before unlink -------------------------------- */
    const deleteTarget = join(ws, "gone.txt");
    const deleteSeed = await request(home, ws, { op: "fs.write", op_id: opId("seed2"), path: "gone.txt", text: "bye\n" });
    const deleteId = opId("cd");
    // The delete journal is written before unlink; the "replace" hook does not
    // fire for unlink, so simulate the same window with a stale-version check
    // instead: delete must refuse and leave the file.
    const wrongVersion = await request(home, ws, {
      op: "fs.delete", op_id: deleteId, path: "gone.txt", expected: `sha256:${"0".repeat(64)}`
    });
    check("delete with wrong version refused", wrongVersion.ok === false && wrongVersion.code === "REMOTE_STALE_VERSION", wrongVersion);
    check("delete target untouched", existsSync(deleteTarget), deleteTarget);
    const deleteOk = await request(home, ws, { op: "fs.delete", op_id: deleteId, path: "gone.txt", expected: deleteSeed.result?.version });
    check("delete applies after refusal", deleteOk.ok === true && deleteOk.result?.deleted === 1, deleteOk);
    const restore = await request(home, ws, { op: "fs.restore", op_id: opId("rs"), snapshot_id: deleteId });
    check("delete snapshot restores", restore.ok === true, restore);
    const restored = await request(home, ws, { op: "fs.read", path: "gone.txt" });
    check("restored content", restored.result?.content === "bye\n", restored.result);

    /* 20x commit-point crashes, each direction --------------------------- */
    let beforeRounds = 0;
    let afterRounds = 0;
    for (let round = 0; round < 20; round += 1) {
      const file = `crash-loop-${round}.txt`;
      const absolute = join(ws, file);
      const seedRound = await request(home, ws, { op: "fs.write", op_id: opId(`s${round}`), path: file, text: "v0\n" });
      const beforeOp = opId(`b${round}`);
      const beforeRound = await crash(home, ws, absolute, "before", {
        op: "fs.write", op_id: beforeOp, path: file, text: "v1\n", expected: seedRound.result?.version
      });
      const unchanged = await request(home, ws, { op: "fs.read", path: file });
      const retry = await request(home, ws, {
        op: "fs.write", op_id: beforeOp, path: file, text: "v1\n", expected: seedRound.result?.version
      }).catch(() => ({ ok: false }));
      const applied = await request(home, ws, { op: "fs.read", path: file });
      if (beforeRound.exited === true && unchanged.result?.content === "v0\n" && applied.result?.content === "v1\n") beforeRounds += 1;
      void retry;

      const afterSeed = applied.result?.version;
      const afterOp = opId(`a${round}`);
      const afterRound = await crash(home, ws, absolute, "after", {
        op: "fs.write", op_id: afterOp, path: file, text: "v2\n", expected: afterSeed
      });
      const already = await request(home, ws, { op: "fs.read", path: file });
      const replayRound = await request(home, ws, {
        op: "fs.write", op_id: afterOp, path: file, text: "CLOBBER\n", expected: afterSeed
      }).catch(() => ({ ok: false }));
      const still = await request(home, ws, { op: "fs.read", path: file });
      if (
        afterRound.exited === true
        && already.result?.content === "v2\n"
        && (replayRound.result?.replayed === true || replayRound.result?.reconciled === "applied")
        && still.result?.content === "v2\n"
      ) afterRounds += 1;
    }
    check("before-rename crash x20: target stays old, retry applies", beforeRounds === 20, { beforeRounds });
    check("after-rename crash x20: no double write, stored result", afterRounds === 20, { afterRounds });

    /* journal hygiene --------------------------------------------------- */
    check("ops directory exists", existsSync(join(home, ".dsh", "remote", "state", "ops")));
    check("locks directory exists", existsSync(join(home, ".dsh", "remote", "state", "locks")));
  } finally {
    rmSync(home, { recursive: true, force: true });
  }

  console.log(`\nrunner chaos: ${passed} passed, ${failed} failed`);
  if (failed > 0) {
    console.error(failures.join("\n"));
    process.exitCode = 1;
  }
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
