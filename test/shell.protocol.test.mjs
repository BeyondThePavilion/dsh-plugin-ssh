/**
 * The persistent-shell wire protocol, exercised against a REAL local bash.
 *
 * No network and no server are needed: the subprocess stand-in ignores the ssh
 * argv it is handed and starts `/bin/bash --noprofile --norc` instead, because
 * the protocol under test is the framing written to the shell's stdin — which is
 * exactly what the remote side sees.
 */
import { spawn } from "node:child_process";
import { ShellPool } from "../lib/session-shell.js";

/** Ignores argv; starts a local bash that speaks the same protocol. */
function localBash() {
  return {
    spawn(spec) {
      const child = spawn("/bin/bash", ["--noprofile", "--norc"], { cwd: process.cwd() });
      const out = [];
      child.stdout.on("data", (d) => out.push(d));
      child.stderr.on("data", (d) => out.push(d));
      const stdinSpec = spec.stdio && spec.stdio.stdin;
      if (stdinSpec === "ignore") child.stdin.end();
      else if (stdinSpec && typeof stdinSpec === "object" && typeof stdinSpec.data === "string") child.stdin.end(stdinSpec.data);
      const onAbort = () => { try { child.kill("SIGKILL"); } catch {} };
      if (spec.signal !== undefined) {
        if (spec.signal.aborted) onAbort();
        else spec.signal.addEventListener("abort", onAbort, { once: true });
      }
      let consumed = false;
      return {
        stdout: child.stdout,
        stderr: child.stderr,
        stdin: child.stdin,
        done: new Promise((r) => child.on("close", (code, signal) => r({ exitCode: code, signal }))),
        terminate: () => { try { child.kill("SIGKILL"); } catch {} },
        collected: {
          stdout: { readFrom: () => { if (consumed) return { text: "", nextOffset: 0, lossy: false }; consumed = true; return { text: Buffer.concat(out).toString(), nextOffset: 0, lossy: false }; } },
          stderr: { readFrom: () => ({ text: "", nextOffset: 0, lossy: false }) },
        },
      };
    },
  };
}

const ctx = { get: (k) => (k === "subprocess" ? localBash() : undefined), timer: { interval: () => 0 } };
const server = { id: "local", host: "localhost", user: "u", port: 22, connectTimeoutMs: 5000, timeoutMs: 8000, maxOutputBytes: 262144 };
const pool = new ShellPool({
  ctx, servers: () => [server],
  resolveSecret: async () => ({ secret: undefined }),
  config: { shellCommand: "bash --noprofile --norc", shellIdleMinutes: 30 },
});

let pass = 0, fail = 0;
const check = (n, c, x) => { if (c) { pass++; console.log("  ok  " + n); } else { fail++; console.log("FAIL  " + n + (x !== undefined ? " :: " + JSON.stringify(x) : "")); } };
const S = "s1";
const run = (cmd, opts) => pool.run(S, server, cmd, opts);

console.log("-- state --");
await run("cd /tmp");
check("cd persists", (await run("pwd")).output.trim() === "/tmp");
await run("export DSH_X=zz9");
check("export persists", (await run('echo "$DSH_X"')).output.trim() === "zz9");
await run("f() { echo from-fn; }");
check("shell functions persist", (await run("f")).output.trim() === "from-fn");
check("cwd is reported", (await run("pwd")).cwd === "/tmp");

console.log("-- exact output --");
check("no trailing newline added", (await run("printf abc")).output === "abc");
check("empty command output is empty", (await run(":")).output === "");
const multi = await run("echo 1; echo 2; echo 3");
check("multi-line output preserved in order", multi.output === "1\n2\n3\n", JSON.stringify(multi.output));

console.log("-- exit codes --");
check("rc 0", (await run("true")).exitCode === 0);
check("rc 1", (await run("false")).exitCode === 1);
check("rc 42", (await run("sh -c 'exit 42'")).exitCode === 42);
check("shell survives non-zero rc", (await run("echo alive")).output.trim() === "alive");

console.log("-- stdin safety (the marker must never be swallowed) --");
check("bare cat returns at once", (await run("cat")).output === "");
check("read gets nothing but returns", (await run('read -r x; echo "[$x]"')).output.trim() === "[]");
check("marker intact after stdin readers", (await run("echo after")).output.trim() === "after");
const heredoc = await run("cat <<'EOF'\nH1\nH2\nEOF");
check("heredoc still delivers its own stdin", heredoc.output.includes("H1") && heredoc.output.includes("H2"), heredoc.output);

console.log("-- grouping and state after pipelines --");
check("pipeline does not disturb state", (await run("pwd")).output.trim() === "/tmp");
await run("cd /tmp && { echo grouped; }");
check("brace group keeps cwd", (await run("pwd")).output.trim() === "/tmp");

console.log("-- sessions isolated --");
await pool.run("s2", server, "cd /");
check("s1 unaffected by s2", (await pool.run(S, server, "pwd")).output.trim() === "/tmp");
check("s2 has its own cwd", (await pool.run("s2", server, "pwd")).output.trim() === "/");

console.log("-- status / reset --");
check("status alive", (await pool.status(S, server.id)).alive === true);
check("reset closes it", (await pool.close(S, server.id)) === true);
check("status after reset", (await pool.status(S, server.id)).alive === false);
check("new shell after reset loses state", (await run("pwd")).output.trim() !== "/tmp");

console.log("-- concurrency is serialized, not interleaved --");
const many = await Promise.all([run("echo a1"), run("echo a2"), run("echo a3"), run("echo a4")]);
check("every concurrent command answered its own output",
  many.map((r) => r.output.trim()).join(",") === "a1,a2,a3,a4",
  many.map((r) => r.output.trim()));

console.log("-- timeout drops the shell, next call recovers --");
let timedOut = false;
try { await run("sleep 5", { timeoutMs: 800 }); } catch (e) { timedOut = e.code === "timeout"; }
check("typed timeout", timedOut === true);
check("recovers afterwards", (await run("echo back")).output.trim() === "back");

await pool.closeAll();
console.log(`\n${pass} passed, ${fail} failed`);
process.exit(fail === 0 ? 0 : 1);
