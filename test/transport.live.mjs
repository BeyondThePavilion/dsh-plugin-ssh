import { servers as liveServers } from "./support/live-servers.mjs";
/**
 * Exercises the plugin's REAL ssh transport (lib/ssh.js runRemote) against a
 * reachable host, using a minimal stand-in for the abstract ctx.subprocess
 * service. Nothing in lib/ssh.js is stubbed: argv construction, stdin-passed
 * programs, collected-stream reading, timeout, and typed-error mapping are all
 * shipped code paths.
 */
import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { runRemote } from "../lib/ssh.js";
import { defaultGpuProgram, splitSections, parseGpuSections, summarizeGpus } from "../lib/gpu.js";

function makeSubprocess() {
  return {
    spawn(spec) {
      const stdinMode = spec.stdio?.stdin;
      const child = spawn(spec.argv[0], spec.argv.slice(1), { cwd: spec.cwd, env: spec.env ?? process.env });
      const buf = { stdout: [], stderr: [] };
      child.stdout.on("data", (d) => buf.stdout.push(d));
      child.stderr.on("data", (d) => buf.stderr.push(d));
      if (stdinMode === "ignore") child.stdin.end();
      else if (typeof stdinMode === "object" && typeof stdinMode.data === "string") child.stdin.end(stdinMode.data);
      const done = new Promise((resolve) => { child.on("close", (code, signal) => resolve({ exitCode: code, signal })); });
      return {
        done,
        terminate: () => { try { child.kill("SIGTERM"); } catch {} },
        collected: {
          stdout: { readFrom: () => ({ text: Buffer.concat(buf.stdout).toString("utf8"), nextOffset: 0, lossy: false }) },
          stderr: { readFrom: () => ({ text: Buffer.concat(buf.stderr).toString("utf8"), nextOffset: 0, lossy: false }) },
        },
      };
    },
  };
}
const ctx = { get: (k) => (k === "subprocess" ? makeSubprocess() : undefined) };

let pass = 0, fail = 0;
const check = (n, c, x) => { if (c) { pass++; console.log("  ok  " + n); } else { fail++; console.log("FAIL  " + n + (x !== undefined ? " :: " + JSON.stringify(x) : "")); } };

const server = {
  identityFile: "", gpuCommand: "", gpuBinary: "nvidia-smi",
  connectTimeoutMs: 10000, timeoutMs: 30000, maxOutputBytes: 262144, ...liveServers[0]
};

console.log("== 1. reachability + host facts ==");
const facts = await runRemote(ctx, server, 'echo "host=$(hostname)"; echo "user=$(whoami)"; echo "kernel=$(uname -sr)"; exit 0\n', {});
check("ok", facts.ok === true, facts);
check("exit 0", facts.exitCode === 0, facts.exitCode);
check("user is the configured one", facts.stdout.split("\n").includes(`user=${server.user}`), facts.stdout);
console.log("    " + facts.stdout.trim().split("\n").join(" | "));

console.log("== 2. byte-exactness: the remote hexdump of its own literal ==");
// The decisive check. `printf '%s' '<literal>' | od -An -tx1` makes the remote
// shell reproduce the EXACT bytes of <literal>; comparing that hexdump with the
// local UTF-8 encoding proves every byte survived the transport — while the
// literal also carries quotes, backticks, $vars and non-ASCII that must still be
// interpreted correctly by the remote shell.
//
// This is deliberately NOT a stdin-hash probe: stdin is consumed by `sh -s`
// interpreting the program, so the remote command cannot also read it (test 7).
const literal = `quote:' backtick:\` dollar:$HOME slash:\\ newline:\n cjk:中文 emoji:✅`;
const literalHex = Buffer.from(literal, "utf8").toString("hex");
const probeProgram = `printf '%s' '${literal.replace(/'/g, "'\\''")}' | od -An -tx1 | tr -d ' \\n'; echo\n`;
const hexRun = await runRemote(ctx, server, probeProgram, {});
check("hexdump probe ok", hexRun.ok === true, hexRun);
const remoteHex = hexRun.stdout.trim().toLowerCase();
console.log("    local  utf8 = " + literalHex);
console.log("    remote utf8 = " + remoteHex);
check("TRANSPORTED BYTES IDENTICAL (hexdump round-trip)", remoteHex === literalHex, { localHex: literalHex, remoteHex, literal });

console.log("== 3. a quoting-hostile program still EXECUTES correctly ==");
const trickyProgram = [
  'printf "%s\\n" \'single\' "double" `echo backtick` $HOME',
  'echo "escaped \\"inner\\" quote"',
  'echo "多字节中文 ✅ emoji"',
  'echo "trailing backslash \\\\"',
  'echo HASH_MARKER',
].join("\n") + "\n";
const ran = await runRemote(ctx, server, trickyProgram, {});
check("ran ok", ran.ok === true, ran);
check("single quotes intact", ran.stdout.includes("single"), ran.stdout);
check("double quotes intact", ran.stdout.includes("double"), ran.stdout);
check("backticks evaluated remotely", ran.stdout.includes("backtick"), ran.stdout);
check("$HOME expanded remotely", /\/(home|Users|root)/.test(ran.stdout), ran.stdout);
check("escaped inner quotes survive", ran.stdout.includes('escaped "inner" quote'), ran.stdout);
check("multibyte CJK + emoji survive", ran.stdout.includes("多字节中文 ✅ emoji"), ran.stdout);
check("trailing backslash survives", ran.stdout.includes("trailing backslash \\"), ran.stdout);

console.log("== 4. non-zero exit is a typed failure, not a throw ==");
const bad = await runRemote(ctx, server, "echo to-stdout; echo to-stderr >&2; exit 7\n", {});
check("ok false", bad.ok === false, bad);
check("typed remote_command_failed", bad.code === "remote_command_failed", bad.code);
check("stdout preserved", bad.stdout.includes("to-stdout"), bad.stdout);
check("exit code in message", /7/.test(bad.message), bad.message);
console.log("    " + bad.message.replace(/\n/g, " / "));

console.log("== 5. the real GPU batch, end to end ==");
const gpu = await runRemote(ctx, server, defaultGpuProgram(server.gpuBinary), { timeoutMs: 30000 });
check("gpu batch ok", gpu.ok === true, gpu);
const parsed = parseGpuSections(splitSections(gpu.stdout));
check("cards found through the plugin path", parsed.gpus.length > 0, parsed.gpus.length);
const s = summarizeGpus(parsed.gpus);
console.log(`    ${s.gpu_total} cards · busy ${s.gpu_busy} · idle ${s.gpu_idle} · avg util ${s.utilization_avg}% · first ${parsed.gpus[0]?.name} ${parsed.gpus[0]?.memory_used_mb}/${parsed.gpus[0]?.memory_total_mb}MiB ${parsed.gpus[0]?.temperature_c}C`);
check("every card has a name", parsed.gpus.every((g) => typeof g.name === "string" && g.name.length > 0));
check("every card has memory totals", parsed.gpus.every((g) => g.memory_total_mb > 0));
check("free computed for every card", parsed.gpus.every((g) => g.memory_free_mb >= 0));
check("busy + idle == total", s.gpu_busy + s.gpu_idle === s.gpu_total, s);
check("not misreported as missing driver", parsed.missing_driver !== true);

console.log("== 6. unreachable host: typed connection failure, bounded time ==");
const dead = { ...server, host: "203.0.113.1", port: 22, connectTimeoutMs: 3000, timeoutMs: 9000 };
const t0 = Date.now();
const unreachable = await runRemote(ctx, dead, "echo never\n", {});
const elapsed = Date.now() - t0;
check("ok false", unreachable.ok === false, unreachable);
check("typed ssh_connection_failed (not a remote exit code)", unreachable.code === "ssh_connection_failed", unreachable.code);
check("did not hang past timeout", elapsed < 25000, elapsed);
console.log(`    ${unreachable.code} after ${elapsed}ms :: ${String(unreachable.message).split("\n")[0]}`);

console.log("== 7. stdin is consumed by the interpreter (documented limitation) ==");
const catOut = await runRemote(ctx, server, "cat\n", {});
check("bare cat gets EOF (stdin already used)", catOut.ok === true && catOut.stdout.trim() === "", catOut);
const readOut = await runRemote(ctx, server, "read -r x; echo \"got=[$x]\"\n", {});
check("remote read sees no input", readOut.ok === true && readOut.stdout.includes("got=[]"), readOut.stdout);

console.log(`\n${pass} passed, ${fail} failed`);
process.exit(fail === 0 ? 0 : 1);
