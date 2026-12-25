/**
 * Offline tests for the resident broker base.
 *
 * The broker is exercised exactly as a server would see it: `broker-ensure`
 * starts it, `broker-client` proxies one JSON line to the UNIX socket, and HOME
 * points at a throwaway directory so the socket, lock, pid and log never touch
 * the real ~/.dsh. The JavaScript client is tested with an injected local
 * transport so its ensure/retry policy is covered without SSH.
 */

import { spawn } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, statSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { BrokerClient, hasBroker } from "../lib/remote/broker.js";
import { BROKER_PROTOCOL } from "../lib/remote/protocol.js";

const here = fileURLToPath(new URL(".", import.meta.url));
const runnerPath = resolve(here, "..", "runner", "runner.py");
const sleep = (ms) => new Promise((resolvePromise) => setTimeout(resolvePromise, ms));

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

/** One runner subcommand against a throwaway HOME. */
function run(home, subcommand, payload, timeoutMs = 30000) {
  return new Promise((resolvePromise, reject) => {
    const child = spawn("python3", [runnerPath, subcommand], {
      cwd: home,
      env: { ...process.env, HOME: home },
      stdio: ["pipe", "pipe", "pipe"]
    });
    let stdout = "";
    let stderr = "";
    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      reject(new Error(`${subcommand} timeout`));
    }, timeoutMs);
    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", (chunk) => { stdout += chunk; });
    child.stderr.on("data", (chunk) => { stderr += chunk; });
    child.on("error", (error) => {
      clearTimeout(timer);
      reject(error);
    });
    child.on("close", (code) => {
      clearTimeout(timer);
      resolvePromise({ code, stdout, stderr });
    });
    if (payload === undefined) child.stdin.end();
    else child.stdin.end(payload);
  });
}

function lastJson(stdout) {
  const lines = String(stdout ?? "").trim().split("\n").filter(Boolean);
  for (let index = lines.length - 1; index >= 0; index -= 1) {
    const line = lines[index].trim();
    if (!line.startsWith("{")) continue;
    try {
      return JSON.parse(line);
    } catch { /* keep looking upward */ }
  }
  return undefined;
}

function brokerRequest(home, request, timeoutMs = 15000) {
  const payload = `${JSON.stringify({ protocol: BROKER_PROTOCOL, ...request })}\n`;
  return run(home, "broker-client", payload, timeoutMs).then((out) => lastJson(out.stdout));
}

function ensure(home) {
  return run(home, "broker-ensure", undefined, 30000).then((out) => lastJson(out.stdout));
}

function readPid(home) {
  try {
    return Number(readFileSync(join(home, ".dsh", "remote", "run", "broker.pid"), "utf8").trim());
  } catch {
    return undefined;
  }
}

function stopBroker(home) {
  const pid = readPid(home);
  if (!Number.isInteger(pid) || pid <= 0) return;
  try {
    process.kill(pid, "SIGTERM");
  } catch { /* already gone */ }
}

/** Injectable transport: map the remote command back to a local spawn. */
function localRun(home) {
  return async (_ctx, _server, program, options) => {
    const remote = String(options?.remoteCommand ?? "");
    const subcommand = remote.includes("broker-ensure")
      ? "broker-ensure"
      : remote.includes("broker-client")
        ? "broker-client"
        : "request";
    const out = await run(home, subcommand, program === "" ? undefined : program);
    return { ok: true, code: 0, stdout: out.stdout, stderr: out.stderr, exitCode: out.code };
  };
}

async function main() {
  const home = mkdtempSync(join(tmpdir(), "dsh-broker-"));
  try {
    /* a missing broker is a typed failure, never a hang ------------------ */
    {
      const down = await brokerRequest(home, { op: "hello" });
      check("a missing broker answers BROKER_DOWN", down?.ok === false && down?.code === "BROKER_DOWN", down);
    }

    /* ensure starts exactly one broker ----------------------------------- */
    const first = await ensure(home);
    check("ensure starts a broker", first?.ok === true && first?.result?.protocol === BROKER_PROTOCOL, first);
    const pid1 = first?.result?.pid;
    check("ensure reports the daemon pid", Number.isInteger(pid1) && pid1 > 0, first?.result);

    /* hello / doctor ------------------------------------------------------ */
    {
      const hello = await brokerRequest(home, { op: "hello" });
      check("hello answers protocol and capabilities",
        hello?.ok === true
          && hello?.result?.protocol === BROKER_PROTOCOL
          && hello?.result?.capabilities?.queue === true
          && hello?.result?.capabilities?.durable_submit === true,
        hello);
      check("hello reports the same pid", hello?.result?.pid === pid1, hello?.result);

      const doctor = await brokerRequest(home, { op: "doctor" });
      check("doctor reports environment facts",
        doctor?.ok === true && typeof doctor?.result?.python === "string" && doctor?.result?.flock === true,
        doctor);
      check("doctor reports a socket under HOME", String(doctor?.result?.socket).startsWith(home), doctor?.result?.socket);
    }

    /* reuse and concurrent ensure ---------------------------------------- */
    {
      const second = await ensure(home);
      check("a second ensure reuses the broker",
        second?.ok === true && second?.result?.reused === true && second?.result?.pid === pid1, second);

      const results = await Promise.all([ensure(home), ensure(home), ensure(home)]);
      const pids = results.map((row) => row?.result?.pid).filter(Boolean);
      check("concurrent ensures all succeed", pids.length === 3, results);
      check("concurrent ensures converge on one broker", new Set(pids).size === 1 && pids[0] === pid1, pids);
      check("the pid file names the broker", readPid(home) === pid1, readPid(home));
    }

    /* typed rejections ---------------------------------------------------- */
    {
      const unknown = await brokerRequest(home, { op: "nope" });
      check("an unknown op is typed", unknown?.ok === false && unknown?.code === "BROKER_UNSUPPORTED", unknown);

      const mismatch = await run(
        home,
        "broker-client",
        `${JSON.stringify({ protocol: 999, op: "hello" })}\n`
      ).then((out) => lastJson(out.stdout));
      check("a wrong protocol is rejected",
        mismatch?.ok === false && mismatch?.code === "BROKER_PROTOCOL_MISMATCH", mismatch);
    }

    /* permissions --------------------------------------------------------- */
    {
      const runDir = join(home, ".dsh", "remote", "run");
      const mode = statSync(runDir).mode & 0o777;
      check("the run dir is 0700", mode === 0o700, mode.toString(8));
      const socketMode = statSync(join(runDir, "broker.sock")).mode & 0o777;
      check("the socket is 0600", socketMode === 0o600, socketMode.toString(8));
    }

    /* drain then replace -------------------------------------------------- */
    {
      const drained = await brokerRequest(home, { op: "drain" });
      check("drain acknowledges", drained?.ok === true && drained?.result?.draining === true, drained);
      await sleep(400);
      const afterDrain = await ensure(home);
      check("ensure starts a fresh broker after drain",
        afterDrain?.ok === true && afterDrain?.result?.pid !== pid1, afterDrain);
    }

    /* SIGKILL self-heal --------------------------------------------------- */
    {
      const pid2 = await ensure(home).then((row) => row?.result?.pid);
      check("a broker exists before the crash", Number.isInteger(pid2), pid2);
      process.kill(pid2, "SIGKILL");
      await sleep(400);
      const healed = await ensure(home);
      check("ensure heals after SIGKILL", healed?.ok === true && healed?.result?.pid !== pid2, healed);
    }

    /* JavaScript client: auto-ensure, doctor, drain/restart ---------------- */
    {
      const client = new BrokerClient({ ctx: {}, config: {}, run: localRun(home) });
      const auto = await client.call({ id: "s1", name: "S1" }, "hello");
      check("the js client auto-ensures", auto?.ok === true && auto?.result?.protocol === BROKER_PROTOCOL, auto);

      const doc = await client.doctor({ id: "s1" });
      check("the js client doctor works", doc?.ok === true && typeof doc?.result?.python === "string", doc);
      const before = doc?.result?.pid;

      const drain = await client.drain({ id: "s1" });
      check("the js client drains", drain?.ok === true && drain?.result?.draining === true, drain);
      await sleep(400);
      const restarted = await client.status({ id: "s1" });
      check("the js client restarts after drain",
        restarted?.ok === true && restarted?.result?.pid !== before, restarted);
    }

    check("hasBroker reads the capability",
      hasBroker({ features: { broker: BROKER_PROTOCOL } }) === true && hasBroker({ features: {} }) === false);
  } finally {
    stopBroker(home);
    await sleep(300);
    rmSync(home, { recursive: true, force: true });
  }

  console.log(`\nbroker: ${passed} passed, ${failed} failed`);
  if (failed > 0) {
    console.error(failures.join("\n"));
    process.exitCode = 1;
  }
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
