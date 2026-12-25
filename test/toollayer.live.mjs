import { servers as liveServers } from "./support/live-servers.mjs";
/**
 * Integration test of the plugin's OWN tool layer: call apply(ctx, config) with a
 * harness ctx, then invoke the registered tool definitions exactly as the agent
 * would. Exercises defineTool → execute → ShellPool → real ssh.
 */
import { spawn } from "node:child_process";

const toolDefs = new Map();
const subprocessSvc = {
  spawn(spec) {
    const c = spawn(spec.argv[0], spec.argv.slice(1), { cwd: spec.cwd, env: spec.env ?? process.env });
    const out = [];
    c.stdout.on("data", (d) => out.push(d));
    c.stderr.on("data", (d) => out.push(d));
    const sin = spec.stdio && spec.stdio.stdin;
    if (sin === "ignore") c.stdin.end();
    else if (sin && typeof sin === "object" && typeof sin.data === "string") c.stdin.end(sin.data);
    const onAbort = () => { try { c.kill("SIGTERM"); } catch {} };
    if (spec.signal) { if (spec.signal.aborted) onAbort(); else spec.signal.addEventListener("abort", onAbort, { once: true }); }
    let consumed = false;
    return {
      stdout: c.stdout, stderr: c.stderr, stdin: c.stdin,
      done: new Promise((r) => c.on("close", (code, signal) => r({ exitCode: code, signal }))),
      terminate: () => { try { c.kill("SIGTERM"); } catch {} },
      collected: {
        stdout: { readFrom: () => { if (consumed) return { text: "", nextOffset: 0, lossy: false }; consumed = true; return { text: Buffer.concat(out).toString(), nextOffset: 0, lossy: false }; } },
        stderr: { readFrom: () => ({ text: "", nextOffset: 0, lossy: false }) },
      },
    };
  },
};

const ctx = {
  logger: { info: () => {}, warn: () => {}, error: () => {} },
  tools: { register: (def) => { toolDefs.set(def.name, def); return () => {}; } },
  timer: { interval: () => 0 },
  effect: (fn) => { try { fn(); } catch {} return () => {}; },
  credentials: { resolve: async () => undefined, describe: async () => ({ configured: false }), set: async () => {} },
  webServer: undefined,
  connection: undefined,
  get: (k) => (k === "subprocess" ? subprocessSvc : undefined),
};

const { Config, apply } = await import("../lib/index.js");
const config = Config({
  servers: [liveServers[0]],
  shellCommand: "bash -l",
  useControlMaster: true,
});
apply(ctx, config);
await new Promise((r) => setTimeout(r, 200));

const call = async (name, args) => {
  const def = toolDefs.get(name);
  if (!def) throw new Error("tool not registered: " + name);
  return await def.execute(args, { agent: { id: "agent-1", session: { id: "sess-1" } } });
};

let pass = 0, fail = 0;
const check = (n, c, x) => { if (c) { pass++; console.log("  ok  " + n); } else { fail++; console.log("FAIL  " + n + (x !== undefined ? " :: " + JSON.stringify(x).slice(0, 500) : "")); } };

console.log("registered tools:", [...toolDefs.keys()].sort().join(", "));
check("all expected tools registered",
  ["ssh_hosts","ssh_gpu","ssh_check","ssh_notes","ssh_run","ssh_session","ssh_file_read","ssh_file_write","ssh_exec_bg","ssh_job_status","ssh_job_kill","ssh_key_status","ssh_key_set"]
    .every((n) => toolDefs.has(n)),
  [...toolDefs.keys()]);

console.log("== ssh_run: state persists through the tool layer ==");
let r = await call("ssh_run", { server: liveServers[0].id, command: "cd /tmp && pwd" });
check("ok", r.ok === true, r);
check("persistent by default", r.persistent === true, r.persistent);
check("cwd reported", r.cwd === "/tmp", r.cwd);
console.log("    cwd=" + r.cwd + " exit=" + r.exit_code + " shell=" + JSON.stringify(r.shell));

r = await call("ssh_run", { server: liveServers[0].id, command: "pwd" });
check("next call still in /tmp", r.stdout.trim() === "/tmp", r.stdout);
check("startup output shown only once", r.startup_output === undefined, r.startup_output);

r = await call("ssh_run", { server: liveServers[0].id, command: "export TOOL_MARK=via-tool" });
r = await call("ssh_run", { server: liveServers[0].id, command: 'echo "$TOOL_MARK"' });
check("export persists through the tool layer", r.stdout.trim() === "via-tool", r.stdout);

console.log("== ssh_run: cwd parameter ==");
r = await call("ssh_run", { server: liveServers[0].id, command: "pwd", cwd: "/var" });
check("cwd param applied", r.stdout.trim() === "/var", r.stdout);
r = await call("ssh_run", { server: liveServers[0].id, command: "pwd" });
check("cwd param sticks", r.stdout.trim() === "/var", r.stdout);

console.log("== ssh_run: fresh = true is stateless ==");
r = await call("ssh_run", { server: liveServers[0].id, command: "pwd", fresh: true });
check("fresh marked non-persistent", r.persistent === false, r.persistent);
check("fresh starts at login dir", r.stdout.trim() !== "/var", r.stdout.trim());
r = await call("ssh_run", { server: liveServers[0].id, command: "pwd" });
check("fresh did not disturb the persistent shell", r.stdout.trim() === "/var", r.stdout);

console.log("== ssh_run: exit codes and errors ==");
r = await call("ssh_run", { server: liveServers[0].id, command: "sh -c 'exit 3'" });
check("non-zero rc surfaced, tool still ok", r.ok === true && r.exit_code === 3, { ok: r.ok, rc: r.exit_code });
r = await call("ssh_run", { server: "no-such-server", command: "pwd" });
check("unknown server is a typed error", r.ok === false && r.code === "unknown_server", r.code);

console.log("== ssh_file_write / ssh_file_read ==");
const payload = "line-one\nline-two-with-'quotes'\n中文 ✅\n";
r = await call("ssh_file_write", { server: liveServers[0].id, path: "/tmp/dsh_ssh_tool_probe.txt", content: payload });
check("write ok", r.ok === true, r);
check("all bytes landed", r.bytes_on_server === Buffer.byteLength(payload, "utf8"), r);
r = await call("ssh_file_read", { server: liveServers[0].id, path: "/tmp/dsh_ssh_tool_probe.txt" });
check("read ok", r.ok === true, r);
check("content round-trips byte-for-byte", r.content.includes("line-two-with-'quotes'") && r.content.includes("中文 ✅"), r.content);
check("line count reported", r.total_lines === 3, r.total_lines);
r = await call("ssh_file_read", { server: liveServers[0].id, path: "/tmp/dsh_ssh_tool_probe.txt", offset: 2, limit: 1 });
check("paging returns the requested line with its real number", /^\s*2\t/.test(r.content), r.content);
r = await call("ssh_file_write", { server: liveServers[0].id, path: "/tmp/dsh_ssh_tool_probe.txt", content: "appended\n", append: true });
r = await call("ssh_file_read", { server: liveServers[0].id, path: "/tmp/dsh_ssh_tool_probe.txt" });
check("append worked", r.content.includes("appended"), r.content);
r = await call("ssh_file_read", { server: liveServers[0].id, path: "/tmp/definitely_absent_xyz" });
check("missing file is typed", r.ok === false && r.code === "not_found", r.code);
await call("ssh_run", { server: liveServers[0].id, command: "rm -f /tmp/dsh_ssh_tool_probe.txt" });

console.log("== ssh_session status / reset ==");
r = await call("ssh_session", { server: liveServers[0].id, action: "status" });
check("status ok", r.ok === true && Array.isArray(r.shells), r);
check("one live shell", r.live_shells >= 1, r.live_shells);
r = await call("ssh_session", { server: liveServers[0].id, action: "reset" });
check("reset ok", r.ok === true && r.shells[0].closed === true, r);
r = await call("ssh_session", { server: liveServers[0].id, action: "status" });
check("no live shell after reset", r.live_shells === 0, r.live_shells);
r = await call("ssh_run", { server: liveServers[0].id, command: 'test "$PWD" = "$HOME" && echo home' });
check("ssh_run transparently recreates the shell", r.ok === true && r.stdout.trim() === "home", r.stdout);

console.log("== ssh_gpu still works through the tool layer ==");
r = await call("ssh_gpu", { server: liveServers[0].id, fresh: true });
check("gpu ok", r.ok === true && r.connected === true, r.error);
check("cards found", (r.gpus ?? []).length > 0, r.summary);

console.log(`\n${pass} passed, ${fail} failed`);
process.exit(fail === 0 ? 0 : 1);
