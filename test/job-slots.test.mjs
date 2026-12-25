/**
 * Per-session concurrency slots (lib/job-slots.js).
 *
 * The real incident this pins: after cancelling two of five GPU jobs, an
 * immediate resubmit was refused by `job_limit` twice because the cancelled
 * jobs' native records were still `stopping` (draining cancel verification)
 * and an unregistered row (`jobs.get` undefined) was counted as live forever.
 */

import { countLiveRemoteJobs, jobLimitError, liveRemoteJobs, releaseJobSlot } from "../lib/job-slots.js";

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

function nativeJobs(statusById) {
  return {
    get(id) {
      const status = statusById.get(id);
      if (status === undefined) throw new Error("unknown or foreign job");
      return { id, status };
    }
  };
}

function rows(list) {
  return new Map(list.map((row) => [row.job_id, row]));
}

/* live counting ----------------------------------------------------------- */
{
  const rowSessions = rows([
    { job_id: "j-run", sessionId: "s1", serverId: "s1" },
    { job_id: "j-stop", sessionId: "s1", serverId: "s1" },
    { job_id: "j-done", sessionId: "s1", serverId: "s1" },
    { job_id: "j-other", sessionId: "s2", serverId: "s1" },
    { job_id: "j-unknown", sessionId: "s1", serverId: "s1" }
  ]);
  const jobs = nativeJobs(new Map([
    ["j-run", "running"],
    ["j-stop", "stopping"],
    ["j-done", "completed"],
    ["j-other", "running"]
    // j-unknown throws: the registry entry is gone
  ]));
  const live = liveRemoteJobs(rowSessions, jobs, "s1");
  check("running and stopping jobs occupy slots",
    live.map((row) => row.job_id).sort().join(",") === "j-run,j-stop", live);
  check("session isolation: another session's running job is not counted",
    !live.some((row) => row.job_id === "j-other"), live);
  check("a settled native job releases its slot", !live.some((row) => row.job_id === "j-done"), live);
  check("a vanished registry entry (get throws) is not counted forever",
    !live.some((row) => row.job_id === "j-unknown"), live);
  check("count agrees with the list",
    countLiveRemoteJobs(rowSessions, jobs, "s1") === 2, countLiveRemoteJobs(rowSessions, jobs, "s1"));

  /* explicit cancel frees the slot immediately, even while the native record
     is still `stopping` (draining verify). This is the incident's fix. */
  releaseJobSlot(rowSessions, "j-stop");
  const afterCancel = liveRemoteJobs(rowSessions, jobs, "s1");
  check("explicit cancel frees the slot at once while the record is still stopping",
    afterCancel.map((row) => row.job_id).join(",") === "j-run", afterCancel);
  check("release is idempotent and does not touch other rows",
    (releaseJobSlot(rowSessions, "j-stop"), releaseJobSlot(rowSessions, "j-missing"),
      countLiveRemoteJobs(rowSessions, jobs, "s1") === 1), afterCancel);
}

/* missing jobs service ---------------------------------------------------- */
{
  const rowSessions = rows([{ job_id: "j1", sessionId: "s1", serverId: "s1" }]);
  check("without a jobs service nothing counts as live (no phantom slot)",
    countLiveRemoteJobs(rowSessions, undefined, "s1") === 0);
}

/* actionable refusal ------------------------------------------------------ */
{
  const rowSessions = rows([
    { job_id: "ssh-aaa", sessionId: "s1", serverId: "s1", label: "train-a", status: "running" },
    { job_id: "ssh-bbb", sessionId: "s1", serverId: "s1", label: "train-b", status: "running" }
  ]);
  rowSessions.get("ssh-aaa").status = "running";
  const jobs = nativeJobs(new Map([["ssh-aaa", "running"], ["ssh-bbb", "stopping"]]));
  const refused = jobLimitError(rowSessions, jobs, "s1", 2);
  check("job_limit is a typed false result", refused.ok === false && refused.code === "job_limit", refused);
  check("the refusal states used/max", /2\/2/.test(refused.message), refused.message);
  check("the refusal names the occupying job ids and states",
    refused.message.includes("ssh-aaa") && refused.message.includes("ssh-bbb")
      && refused.job_limit.jobs.some((row) => row.status === "stopping"), refused);
  check("the refusal tells the caller an explicit cancel frees the slot immediately",
    /立即释放名额/.test(refused.message), refused.message);
  check("structured occupancy is returned for UIs",
    refused.job_limit.used === 2 && refused.job_limit.max === 2);
}

console.log(`\njob-slots: ${passed} passed, ${failed} failed`);
if (failed > 0) {
  console.error(failures.join("\n"));
  process.exitCode = 1;
}
