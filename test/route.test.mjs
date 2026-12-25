/**
 * Routing: how one server is reached.
 *
 * The relay used to live only in ~/.ssh/config, invisible to the plugin. These
 * checks pin the replacement contract: a route is optional (default inherits the
 * config file), `direct` really neutralizes BOTH proxy settings, multiplexing
 * never reuses a relayed master for a direct dial, an unexpressible route is
 * refused before any ssh process starts, and `ssh -G` reading reports what ssh
 * will actually do. Offline and deterministic: nothing here opens a connection.
 */
import { sshArgv, routeArgs, routeProblem, normalizeRoute, runRemote, effectiveRoute } from "../lib/ssh.js";
import { serverProjection, Config } from "../lib/index.js";
import { checkServerChange, dispatch } from "../lib/channel.js";

let pass = 0, fail = 0;
const check = (n, c, x) => { if (c) { pass++; console.log("  ok  " + n); } else { fail++; console.log("FAIL  " + n + (x !== undefined ? " :: " + JSON.stringify(x) : "")); } };

const base = { id: "s", host: "h.example", user: "u", port: 22, connectTimeoutMs: 10000 };
/** One `-o KEY=VALUE` option value from an argv, or undefined. */
const opt = (argv, key) => {
  for (let i = 0; i < argv.length - 1; i += 1) {
    if (argv[i] !== "-o") continue;
    const value = String(argv[i + 1]);
    if (value.startsWith(key + "=")) return value.slice(key.length + 1);
  }
  return undefined;
};

console.log("-- mode normalization --");
check("default (absent) inherits the config file", normalizeRoute(undefined) === "ssh-config");
check("unknown mode falls back to inherit", normalizeRoute("bogus") === "ssh-config");
check("direct spellings", ["direct", "none", "no-proxy", "Direct"].every((s) => normalizeRoute(s) === "direct"));
check("jump spellings", ["jump", "proxyjump", "bastion"].every((s) => normalizeRoute(s) === "jump"));
check("socks spellings", ["socks5", "socks"].every((s) => normalizeRoute(s) === "socks5"));
check("command spellings", ["command", "proxycommand", "proxy-command"].every((s) => normalizeRoute(s) === "command"));

console.log("-- ssh-config (the default) changes nothing --");
const inherited = sshArgv(base, {});
check("no proxy option is added", !inherited.some((a) => /ProxyCommand=|ProxyJump=/.test(a)), inherited.join(" "));
check("no -J is added", !inherited.includes("-J"), inherited.join(" "));
check("routeArgs is empty", routeArgs(base).length === 0, routeArgs(base));

console.log("-- direct neutralizes BOTH proxy settings --");
const direct = sshArgv({ ...base, route: "direct" }, {});
check("ProxyCommand=none", opt(direct, "ProxyCommand") === "none", direct.join(" "));
check("ProxyJump=none", opt(direct, "ProxyJump") === "none", direct.join(" "));
check("route args sit before the target", direct.indexOf("u@h.example") > direct.lastIndexOf("ProxyJump=none"));

console.log("-- jump / socks5 / command --");
const jump = sshArgv({ ...base, route: "jump", jumpHost: "bastion" }, {});
check("-J uses the ssh-config alias as given", jump.indexOf("-J") >= 0 && jump[jump.indexOf("-J") + 1] === "bastion", jump.join(" "));
check("jump leaves ProxyCommand alone (ssh derives it)", opt(jump, "ProxyCommand") === undefined);
const socks = sshArgv({ ...base, route: "socks5", socks5Proxy: "127.0.0.1:1080" }, {});
check("socks5 builds the nc ProxyCommand", opt(socks, "ProxyCommand") === "nc -X 5 -x 127.0.0.1:1080 %h %p", opt(socks, "ProxyCommand"));
const command = sshArgv({ ...base, route: "command", proxyCommand: "/bin/nc %h %p" }, {});
check("command passes ProxyCommand verbatim", opt(command, "ProxyCommand") === "/bin/nc %h %p", opt(command, "ProxyCommand"));

console.log("-- multiplexing is keyed by route --");
const pathOf = (s) => opt(sshArgv({ ...base, ...s }, { master: true }), "ControlPath");
const pInherit = pathOf({});
const pDirect = pathOf({ route: "direct" });
const pDirectAgain = pathOf({ route: "direct" });
const pSocks = pathOf({ route: "socks5", socks5Proxy: "127.0.0.1:1080" });
check("direct and inherited do not share a socket", pInherit !== undefined && pDirect !== undefined && pInherit !== pDirect, { pInherit, pDirect });
check("the same route is stable (so masters are reused)", pDirect === pDirectAgain, { pDirect, pDirectAgain });
check("socks5 has its own socket", pSocks !== pDirect && pSocks !== pInherit, pSocks);
check("socket path stays under the 100-byte limit (without %C)", (pDirect ?? "").replace("%C", "x".repeat(40)).length <= 100, pDirect);

console.log("-- an unexpressible route is refused, not silently inherited --");
check("jump without a jump host", String(routeProblem({ route: "jump", jumpHost: "" })).includes("jumpHost"));
check("socks5 without a proxy address", String(routeProblem({ route: "socks5" })).includes("socks5Proxy"));
check("command without a ProxyCommand", String(routeProblem({ route: "command" })).includes("proxyCommand"));
check("socks5 rejects a missing port", String(routeProblem({ route: "socks5", socks5Proxy: "1.2.3.4" })).includes("host:port"));
check("jump rejects whitespace", String(routeProblem({ route: "jump", jumpHost: "a b" })) !== "undefined");
check("IPv6 socks5 target accepted", routeProblem({ route: "socks5", socks5Proxy: "[::1]:1080" }) === undefined);
check("direct never needs a target", routeProblem({ route: "direct" }) === undefined);
check("ssh-config never needs a target", routeProblem({ route: "ssh-config" }) === undefined);

console.log("-- the refusal happens BEFORE a spawn --");
let spawns = 0;
const countingCtx = {
  get: (k) => (k === "subprocess" ? { spawn() { spawns += 1; throw new Error("must not spawn"); } } : undefined),
};
const refused = await runRemote(countingCtx, { ...base, route: "jump" }, "echo hi\n", {});
check("typed route_invalid", refused.ok !== true && refused.code === "route_invalid", refused);
check("no ssh process was started", spawns === 0, spawns);

console.log("-- ssh -G reading (what ssh will actually do) --");
function fakeSubprocess({ stdout = "", stderr = "", exitCode = 0 } = {}) {
  let calls = 0;
  return {
    calls: () => calls,
    spawn() {
      calls += 1;
      return {
        done: Promise.resolve({ exitCode, signal: null }),
        terminate() {},
        collected: {
          stdout: { readFrom: () => ({ text: stdout, nextOffset: 0, lossy: false }) },
          stderr: { readFrom: () => ({ text: stderr, nextOffset: 0, lossy: false }) },
        },
      };
    },
  };
}
const configCtx = (spec) => ({ get: (k) => (k === "subprocess" ? fakeSubprocess(spec) : undefined) });
const withRelay = await effectiveRoute(configCtx({
  stdout: "hostname 192.0.2.10\nproxycommand /usr/bin/nc -X 5 -x 198.51.100.20:1080 %h %p\nproxyjump bastion\n",
}), base);
check("reports the inherited ProxyCommand", withRelay.ok === true && withRelay.proxy_command === "/usr/bin/nc -X 5 -x 198.51.100.20:1080 %h %p", withRelay);
check("reports the inherited ProxyJump", withRelay.ok === true && withRelay.proxy_jump === "bastion", withRelay);
const directRead = await effectiveRoute(configCtx({ stdout: "hostname 192.0.2.10\nport 22\n" }), { ...base, route: "direct" });
check("direct reports no proxy at all", directRead.ok === true && directRead.proxy_command === null && directRead.proxy_jump === null, directRead);
const unreadable = await effectiveRoute(configCtx({ exitCode: 255, stderr: "no such host" }), base);
check("a failed ssh -G is a typed error", unreadable.ok !== true && unreadable.code === "ssh_config_unreadable", unreadable);
let readSpawns = 0;
await effectiveRoute({ get: (k) => (k === "subprocess" ? { spawn() { readSpawns += 1; return { done: Promise.resolve({ exitCode: 0 }), collected: {} }; } } : undefined) }, { ...base, route: "jump" });
check("unroutable profile is not probed either", readSpawns === 0, readSpawns);

console.log("-- config projection --");
const projected = serverProjection(Config({ servers: [
  { host: "a", user: "u" },
  { host: "b", user: "u", route: "DIRECT" },
  { host: "c", user: "u", route: "weird-mode" },
  { host: "d", user: "u", route: "jump", jumpHost: "  bastion  " },
  { host: "e", user: "u", route: "socks5", socks5Proxy: " 127.0.0.1:1080 ", proxyCommand: "ignored" },
] }));
check("absent route means ssh-config", projected.servers[0].route === "ssh-config", projected.servers[0]);
check("explicit direct survives normalization", projected.servers[1].route === "direct", projected.servers[1]);
check("unknown route degrades to ssh-config", projected.servers[2].route === "ssh-config", projected.servers[2]);
check("jump host is trimmed", projected.servers[3].route === "jump" && projected.servers[3].jumpHost === "bastion", projected.servers[3]);
check("socks5 target trimmed, unused fields kept harmless", projected.servers[4].socks5Proxy === "127.0.0.1:1080", projected.servers[4]);

console.log("-- settings page exposes the route (generic field table) --");
const settingsConfig = { servers: [{ host: "h", user: "u", route: "direct", jumpHost: "" }] };
const snapshot = await dispatch({
  packageName: "dsh-plugin-ssh", entryId: "ssh-service", configEditor: undefined,
  readConfig: () => settingsConfig,
  describeServers: () => serverProjection(settingsConfig),
}, "settings.read", {});
check("settings.read succeeds", snapshot.ok === true, snapshot);
check("field table has the route selector", snapshot.value.server_fields.some((f) => f.key === "route" && Array.isArray(f.choices)), snapshot.value.server_fields.map((f) => f.key));
check("field table has jump/socks/command targets", ["jumpHost", "socks5Proxy", "proxyCommand"].every((k) => snapshot.value.server_fields.some((f) => f.key === k)));
check("server row carries the route for the editor", snapshot.value.servers[0].route === "direct", snapshot.value.servers[0]);
check("server row carries the GPU policy for the editor",
  snapshot.value.servers[0].maxGpus === 0 && snapshot.value.servers[0].excludedGpus === "", snapshot.value.servers[0]);

console.log("-- settings-page validation --");
check("route must be a known mode", checkServerChange({ route: "bogus" }).ok === false);
check("route accepts direct", checkServerChange({ route: "direct" }).ok === true);
check("GPU policy fields are validated", checkServerChange({ maxGpus: 2, excludedGpus: "1,GPU-3ab" }).ok === true);
check("maxGpus out of range is refused", checkServerChange({ maxGpus: 99 }).ok === false);
check("socks5Proxy rejects a bare host", checkServerChange({ socks5Proxy: "1.2.3.4" }).ok === false);
check("socks5Proxy accepts host:port", checkServerChange({ socks5Proxy: "127.0.0.1:1080" }).ok === true);
check("jumpHost rejects whitespace", checkServerChange({ jumpHost: "a b" }).ok === false);
check("jumpHost accepts user@host:port", checkServerChange({ jumpHost: "demo@203.0.113.30:2200" }).ok === true);
check("proxyCommand rejects a newline", checkServerChange({ proxyCommand: "a\nb" }).ok === false);

console.log("-- remote.read endpoint --");
const noSummary = await dispatch({ packageName: "dsh-plugin-ssh", entryId: "ssh-service" }, "remote.read", {});
check("remote.read without a summary is empty and flagged", noSummary.ok === true
  && noSummary.value.unavailable === true
  && noSummary.value.workspaces.length === 0
  && noSummary.value.jobs.length === 0, noSummary);
const remoteSnapshot = await dispatch({
  packageName: "dsh-plugin-ssh", entryId: "ssh-service",
  remoteSummary: () => ({
    workspaces: [{ workspace_id: "ws-1", server: "s1", server_name: "lab", root: "/home/x", label: "lab:/home/x", session: "sess", created: "t", drafts: [{ id: "ob-1", paths: ["a.txt"], created: "t" }] }],
    jobs: [{ job_id: "j1", server_id: "s1", label: "train", ts: "t", provenance: { head: "abc" }, alerts: [{ kind: "loss-nan", line: "loss nan", at: "t", count: 1 }] }],
    at: "now",
  }),
}, "remote.read", {});
check("remote.read passes the host projection through", remoteSnapshot.ok === true
  && remoteSnapshot.value.workspaces[0].drafts[0].id === "ob-1"
  && remoteSnapshot.value.jobs[0].alerts[0].kind === "loss-nan", remoteSnapshot);
const throwing = await dispatch({
  packageName: "dsh-plugin-ssh", entryId: "ssh-service",
  remoteSummary: () => { throw new Error("store unreadable"); },
}, "remote.read", {});
check("a broken store is a typed error, not a crash", throwing.ok === false
  && throwing.error.code === "ssh/remote-summary-failed"
  && /store unreadable/.test(throwing.error.message), throwing);
const queueMissing = await dispatch({ packageName: "dsh-plugin-ssh", entryId: "ssh-service" }, "queue.read", {});
check("queue.read without a host reader is empty and flagged", queueMissing.ok === true
  && queueMissing.value.unavailable === true && queueMissing.value.servers.length === 0, queueMissing);
const queueSnapshot = await dispatch({
  packageName: "dsh-plugin-ssh", entryId: "ssh-service",
  queueRead: async () => ({ servers: [{ server_id: "s1", ok: true, tasks: [{ task_id: "t1", bucket: "pending" }] }], at: "now" }),
}, "queue.read", {});
check("queue.read passes the host projection through", queueSnapshot.ok === true
  && queueSnapshot.value.servers[0].tasks[0].task_id === "t1", queueSnapshot);
const queueThrows = await dispatch({
  packageName: "dsh-plugin-ssh", entryId: "ssh-service",
  queueRead: async () => { throw new Error("broker down"); },
}, "queue.read", {});
check("a failed queue.read is a typed error", queueThrows.ok === false
  && queueThrows.error.code === "ssh/queue-read-failed"
  && /broker down/.test(queueThrows.error.message), queueThrows);

console.log("-- jobs.read slots + jobs.output --");
const jobsWithSlots = await dispatch({
  packageName: "dsh-plugin-ssh", entryId: "ssh-service",
  backgroundJobs: (sessionId) => [{ job_id: "ssh-1", label: "train", status: "running", running_seconds: 5 }],
  jobSlots: (sessionId) => ({ used: 1, max: 8 }),
}, "jobs.read", { session_id: "sess-1" });
check("jobs.read returns the session's jobSlots alongside rows", jobsWithSlots.ok === true
  && jobsWithSlots.value.jobs.length === 1
  && jobsWithSlots.value.slots?.used === 1 && jobsWithSlots.value.slots?.max === 8, jobsWithSlots);
const jobsNoSlots = await dispatch({
  packageName: "dsh-plugin-ssh", entryId: "ssh-service",
  backgroundJobs: () => [],
}, "jobs.read", {});
check("jobs.read without a slot projection omits slots", jobsNoSlots.ok === true && jobsNoSlots.value.slots === undefined, jobsNoSlots);
const outputMissing = await dispatch({ packageName: "dsh-plugin-ssh", entryId: "ssh-service" }, "jobs.output", { job_id: "ssh-1" });
check("jobs.output without a host reader is flagged unavailable", outputMissing.ok === true
  && outputMissing.value.unavailable === true && outputMissing.value.job_id === "ssh-1", outputMissing);
const outputEmpty = await dispatch({ packageName: "dsh-plugin-ssh", entryId: "ssh-service" }, "jobs.output", {});
check("jobs.output requires a job_id", outputEmpty.ok === false && outputEmpty.error.code === "ssh/invalid-job", outputEmpty);
const outputRead = await dispatch({
  packageName: "dsh-plugin-ssh", entryId: "ssh-service",
  jobOutput: async (jobId, sessionId) => ({ job_id: jobId, session_id: sessionId, text: "step 1 loss 0.5\n", total_bytes: 16, lossy: false, eof: true }),
}, "jobs.output", { job_id: "ssh-1", session_id: "sess-1" });
check("jobs.output passes job_id and session_id through and returns the tail", outputRead.ok === true
  && outputRead.value.job_id === "ssh-1" && outputRead.value.session_id === "sess-1"
  && outputRead.value.text.includes("loss 0.5"), outputRead);
const outputThrows = await dispatch({
  packageName: "dsh-plugin-ssh", entryId: "ssh-service",
  jobOutput: async () => { throw new Error("foreign job"); },
}, "jobs.output", { job_id: "ssh-2", session_id: "sess-1" });
check("a failed jobs.output is a typed error", outputThrows.ok === false
  && outputThrows.error.code === "ssh/job-output-failed"
  && /foreign job/.test(outputThrows.error.message), outputThrows);
const unknown = await dispatch({ packageName: "dsh-plugin-ssh", entryId: "ssh-service" }, "remote.nope", {});
check("unknown endpoints stay typed errors", unknown.ok === false && unknown.error.code === "ssh/unknown-endpoint", unknown);
