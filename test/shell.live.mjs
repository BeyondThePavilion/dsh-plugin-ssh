import { servers as liveServers } from "./support/live-servers.mjs";
import { spawn } from "node:child_process";
import { ShellPool } from "../lib/session-shell.js";
import { runRemote } from "../lib/ssh.js";

function subprocessService() {
  return {
    spawn(spec) {
      const child = spawn(spec.argv[0], spec.argv.slice(1), { cwd: spec.cwd, env: spec.env ?? process.env });
      // Faithful to the provider contract: the spec's abort signal tears the
      // child down. A mock that ignores it hides a real hang.
      const onAbort = () => { try { child.kill("SIGTERM"); } catch {} };
      if (spec.signal !== undefined) {
        if (spec.signal.aborted) onAbort();
        else spec.signal.addEventListener("abort", onAbort, { once: true });
      }
      const sb = { stdout: [], stderr: [] };
      child.stdout.on("data", (d) => sb.stdout.push(d));
      child.stderr.on("data", (d) => sb.stderr.push(d));
      const stdinSpec = spec.stdio && spec.stdio.stdin;
      if (stdinSpec === "ignore") child.stdin.end();
      else if (stdinSpec && typeof stdinSpec === "object" && typeof stdinSpec.data === "string") child.stdin.end(stdinSpec.data);
      let consumed = false;
      return {
        stdout: child.stdout, stderr: child.stderr, stdin: child.stdin,
        done: new Promise((r) => child.on("close", (c, s) => r({ exitCode: c, signal: s }))),
        terminate: () => { try { child.kill("SIGTERM"); } catch {} },
        collected: {
          stdout: { readFrom: () => { if (consumed) return { text: "", nextOffset: 0, lossy: false }; consumed = true; return { text: Buffer.concat(sb.stdout).toString(), nextOffset: 0, lossy: false }; } },
          stderr: { readFrom: () => ({ text: Buffer.concat(sb.stderr).toString(), nextOffset: 0, lossy: false }) },
        },
      };
    },
  };
}
const ctx = { get: (k) => (k === "subprocess" ? subprocessService() : undefined), timer: { interval: () => 0 } };
const server = { connectTimeoutMs: 10000, timeoutMs: 30000, maxOutputBytes: 262144, ...liveServers[0] };
const pool = new ShellPool({ ctx, servers: () => [server], resolveSecret: async () => ({ secret: undefined }), config: { shellCommand: "bash -l", shellIdleMinutes: 30 } });

let pass = 0, fail = 0;
const check = (n, c, x) => { if (c) { pass++; console.log("  ok  " + n); } else { fail++; console.log("FAIL  " + n + (x !== undefined ? " :: " + JSON.stringify(x) : "")); } };
const S = "session-A";

console.log("== 1. state persists like a local shell ==");
let r = await pool.run(S, server, 'cd /tmp && pwd');
check("cd applied", r.output.trim() === "/tmp", r);
check("cwd reported", r.cwd === "/tmp", r.cwd);
r = await pool.run(S, server, "pwd");
check("cd STICKS to the next call", r.output.trim() === "/tmp", r);
r = await pool.run(S, server, "export DSH_MARK=hello-42 && echo set");
r = await pool.run(S, server, 'echo "mark=$DSH_MARK"');
check("export STICKS to the next call", r.output.includes("mark=hello-42"), r);
r = await pool.run(S, server, "mkdir -p dsh_probe && cd dsh_probe && echo here");
r = await pool.run(S, server, "pwd");
check("cwd tracks a multi-step cd", r.output.trim() === "/tmp/dsh_probe", r);
r = await pool.run(S, server, "cd /tmp && rmdir /tmp/dsh_probe");

console.log("== 2. output is exact and rc is real ==");
r = await pool.run(S, server, "printf 'no-trailing-newline'");
check("no newline added to output", r.output === "no-trailing-newline", JSON.stringify(r.output));
check("exit code 0", r.exitCode === 0, r.exitCode);
r = await pool.run(S, server, "echo out; echo err >&2; sh -c 'exit 7'");
check("exit code 7 surfaced (not a tool failure)", r.exitCode === 7, r.exitCode);
check("stdout and stderr interleaved", r.output.includes("out") && r.output.includes("err"), r.output);
r = await pool.run(S, server, "false");
check("false -> rc 1", r.exitCode === 1, r.exitCode);
r = await pool.run(S, server, "echo still-alive");
check("shell survives a non-zero exit", r.output.includes("still-alive"), r);

console.log("== 3. heredoc works, stdin stays safe ==");
r = await pool.run(S, server, "cat <<'EOF'\nline-A\nline-B\nEOF");
check("heredoc passes through", r.output.includes("line-A") && r.output.includes("line-B"), r);
r = await pool.run(S, server, "cat");
check("bare cat gets EOF (does not eat the marker)", r.exitCode === 0 && r.output.trim() === "", r);
r = await pool.run(S, server, 'read -r x; echo "got=[$x]"');
check("read sees nothing but returns", r.output.includes("got=[]"), r);
r = await pool.run(S, server, "echo after-stdin-tests");
check("marker protocol still intact afterwards", r.output.trim() === "after-stdin-tests", r);

console.log("== 4. pipes, redirects, multi-line ==");
r = await pool.run(S, server, "echo a; echo b; echo c | wc -l");
check("multi-line + pipe", r.output.split("\n").filter(Boolean).join(",") === "a,b,1", r.output);
r = await pool.run(S, server, "printf 'x\\ny\\n' > /tmp/dsh_persist_probe && wc -l < /tmp/dsh_persist_probe");
check("redirect to file", r.output.trim() === "2", r);
r = await pool.run(S, server, "rm -f /tmp/dsh_persist_probe");

console.log("== 5. sessions are isolated ==");
await pool.run("session-B", server, "cd /var && echo b");
const a = await pool.run(S, server, "pwd");
const b = await pool.run("session-B", server, "pwd");
check("session A cwd unaffected by B", a.output.trim() === "/tmp", a);
check("session B has its own cwd", b.output.trim() === "/var", b);

console.log("== 6. status / reset ==");
const st = await pool.status(S, server.id);
check("status alive", st.alive === true, st);
const closed = await pool.close(S, server.id);
check("reset closes it", closed === true);
const st2 = await pool.status(S, server.id);
check("status after reset is not alive", st2.alive === false, st2);
r = await pool.run(S, server, "pwd");
check("a fresh shell restarts at the login dir (state lost, honestly)", r.output.trim() !== "/tmp", r.output.trim());

console.log("== 7. startup chatter kept out of command output ==");
check("first-use startup captured separately", typeof r.shell === "object");

console.log("== 8. timeout kills the shell; the next call recovers honestly ==");
{
  await pool.run(S, server, "cd /tmp && export T_MARK=pre");
  let timedOut = false; let code;
  const t0 = Date.now();
  try { await pool.run(S, server, "sleep 30", { timeoutMs: 2000 }); } catch (error) { timedOut = true; code = error.code; }
  const elapsed = Date.now() - t0;
  check("timeout surfaced", timedOut === true, code);
  check("typed as timeout", code === "timeout", code);
  check("bounded near the requested 2s", elapsed < 10000, elapsed + "ms");
  const after2 = await pool.run(S, server, 'echo "mark=${T_MARK:-<empty>}"; pwd');
  check("next call works (shell rebuilt)", after2.exitCode === 0, after2);
  check("state reported as lost, not silently kept", after2.output.includes("<empty>"), after2.output);
}

console.log("== 9. connection reuse (ControlMaster) ==");
{
  const oneShot = async (cmd) => {
    const t = Date.now();
    const r = await runRemote(ctx, server, `${cmd}\n`, { secret: undefined, timeoutMs: 20000, master: true });
    return { ms: Date.now() - t, ok: r.ok, code: r.code };
  };
  const a = await oneShot("echo one");
  const b = await oneShot("echo two");
  const c = await oneShot("echo three");
  console.log(`    first=${a.ms}ms second=${b.ms}ms third=${c.ms}ms`);
  check("all three calls succeeded", a.ok && b.ok && c.ok, [a.code, b.code, c.code]);
  check("a reused connection is faster than the first handshake", Math.min(b.ms, c.ms) < a.ms, { a, b, c });
}

await pool.closeAll();
console.log(`\n${pass} passed, ${fail} failed`);
process.exit(fail === 0 ? 0 : 1);
