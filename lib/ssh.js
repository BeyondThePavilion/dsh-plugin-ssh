/**
 * dsh-plugin-ssh — SSH transport for one configured server.
 *
 * Design constraints, all deliberate:
 *
 *  - The transport is the SYSTEM `ssh` client, spawned through the abstract
 *    `ctx.subprocess` service. No `ssh2` dependency, no native build: the user's
 *    existing `~/.ssh/config` (ProxyJump, bastion, per-host IdentityFile),
 *    known_hosts, agent and ControlMaster multiplexing all keep working.
 *  - Remote commands travel on the child's STDIN (`sh -s`), never in argv. A
 *    command therefore needs no shell quoting, and never shows up in the host's
 *    process table.
 *  - Password / key-passphrase authentication uses the documented
 *    SSH_ASKPASS protocol (`SSH_ASKPASS_REQUIRE=force`, honored by OpenSSH 8.4+
 *    on every platform). The secret is never passed in argv or in the child
 *    environment: it is written into an owner-only (0600) file inside an
 *    owner-only (0700) temp directory, the askpass helper reads it by path, and
 *    the whole directory is removed in a `finally`. Keys and agent remain the
 *    recommended path; this exists so a password-only host still works.
 *  - Passwords are redacted from every returned string, so a remote echo of the
 *    secret cannot leak into tool output or into the model's context.
 *
 * Failure faces are typed codes, never thrown across the tool boundary.
 */

import { createHash } from "node:crypto";
import { mkdtemp, rm, writeFile, chmod } from "node:fs/promises";
import { mkdirSync, chmodSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

/** How long one SSH invocation may take before the runner gives up. */
export const DEFAULT_TIMEOUT_MS = 30_000;
/** Hard cap: a hung server must never pin a tool call open indefinitely. */
export const MAX_TIMEOUT_MS = 900_000;

/** Stable typed error; safe for model consumption. */
export function err(code, message) {
  return { code, message };
}

/**
 * The askpass helper. It is a POSIX shell script, not a Node program, because a
 * remote-login host is not assumed to have node installed — the helper runs
 * LOCALLY (it is the local ssh that prompts), but the same script must work
 * wherever the DSH host runs.
 *
 * The password itself is passed OUT OF BAND, as the file named `secret` next to
 * this script: nothing about the secret appears in any command line.
 */
const ASKPASS_SOURCE = `#!/bin/sh
# dsh-plugin-ssh askpass helper. The secret is read from the 'secret' file in
# the same private directory; the ssh prompt text arrives on argv and is ignored.
dir=\${0%/*}
cat "\$dir/secret"
`;

/**
 * One materialized askpass directory: {dir, env, cleanup}.
 * `env` is merged into the spawned environment; `cleanup` is idempotent.
 */
async function makeAskpass(secret) {
  const dir = await mkdtemp(join(tmpdir(), "dsh-ssh-"));
  await chmod(dir, 0o700);
  const helper = join(dir, "askpass.sh");
  const secretFile = join(dir, "secret");
  await writeFile(secretFile, secret, { mode: 0o600 });
  await writeFile(helper, ASKPASS_SOURCE, { mode: 0o700 });
  await chmod(helper, 0o700);
  await chmod(secretFile, 0o600);
  let cleaned = false;
  return {
    dir,
    env: {
      SSH_ASKPASS: helper,
      SSH_ASKPASS_REQUIRE: "force",
      // ssh skips the askpass program entirely without an X display unless
      // SSH_ASKPASS_REQUIRE=force; setting DISPLAY too covers older clients.
      DISPLAY: process.env.DISPLAY ?? "dsh-ssh-askpass:0"
    },
    async cleanup() {
      if (cleaned) return;
      cleaned = true;
      try {
        await rm(dir, { recursive: true, force: true });
      } catch { /* best effort: a stale 0700 dir holds no reachable secret */ }
    }
  };
}

/** Public alias: the persistent shell materializes its own askpass env. */
export const createAskpass = makeAskpass;

/** Strip a secret out of any string headed for tool output or a log line. */
export function redact(text, secret) {
  const s = String(text ?? "");
  if (typeof secret !== "string" || secret.length === 0) return s;
  return s.split(secret).join("[redacted]");
}

/* ------------------------------------------------------------------ *
 * Routing: how one server is reached (direct / jump / socks / command).
 *
 * Why this exists at all: the relay used to live only in ~/.ssh/config, where
 * the plugin could neither see nor override it. When a network path changes
 * (a jump host is retired, a host becomes directly reachable), a stale
 * ProxyCommand in that file silently keeps breaking every call. `route` makes
 * the path an explicit, optional per-server choice:
 *
 *   ssh-config  the default: inherit ~/.ssh/config exactly as before
 *   direct      force a direct dial, ignoring any ProxyCommand/ProxyJump in it
 *   jump        dial through the jump host named in `jumpHost`
 *   socks5      dial through the SOCKS5 proxy named in `socks5Proxy`
 *   command     pass `proxyCommand` to ssh verbatim
 *
 * Both proxy options must be neutralized for `direct`: SSH treats ProxyJump and
 * ProxyCommand as independent settings, so `ProxyJump=none` alone still leaves a
 * ProxyCommand from the config in effect (verified against OpenSSH).
 * ------------------------------------------------------------------ */

/** The routing modes a server profile may select. */
export const ROUTES = ["ssh-config", "direct", "jump", "socks5", "command"];

/** Accept a few spellings for the route mode; anything unknown means inherit. */
export function normalizeRoute(raw) {
  const s = String(raw ?? "").trim().toLowerCase();
  if (s === "direct" || s === "none" || s === "no-proxy" || s === "noproxy" || s === "直连") return "direct";
  if (s === "jump" || s === "proxyjump" || s === "bastion" || s === "跳板") return "jump";
  if (s === "socks5" || s === "socks" || s === "socks5h") return "socks5";
  if (s === "command" || s === "proxycommand" || s === "proxy-command") return "command";
  return "ssh-config";
}

/** The target string one route mode needs (jump host, proxy address or command). */
export function routeTarget(server) {
  const route = normalizeRoute(server?.route);
  if (route === "jump") return String(server?.jumpHost ?? "").trim();
  if (route === "socks5") return String(server?.socks5Proxy ?? "").trim();
  if (route === "command") return String(server?.proxyCommand ?? "").trim();
  return "";
}

/**
 * A typed pre-flight problem for a route that cannot be expressed, or undefined.
 *
 * This is checked BEFORE spawning: a `route: jump` without a jump host must not
 * fall back to whatever ~/.ssh/config happens to say (that is exactly the
 * silent behavior this option exists to end) and must not be shelled into ssh.
 */
export function routeProblem(server) {
  const route = normalizeRoute(server?.route);
  const target = routeTarget(server);
  if (route === "ssh-config" || route === "direct") return undefined;
  if (target.length === 0) {
    const field = route === "jump" ? "跳板机（jumpHost）"
      : route === "socks5" ? "SOCKS5 代理（socks5Proxy）"
        : "自定义 ProxyCommand（proxyCommand）";
    return `该服务器的路由方式为 ${route}，但没有填写${field}。请在设置页补上，或把路由方式改回 ssh-config / direct。`;
  }
  if (route === "jump" && /\s/.test(target)) return "跳板机（jumpHost）不能含空白字符。";
  if (route === "socks5" && !/^(?:\[[0-9A-Fa-f:]+\]|[^\s:\[\]]+):\d{1,5}$/.test(target)) {
    return `SOCKS5 代理要写成 host:port（收到 ${JSON.stringify(target)}，例如 127.0.0.1:1080）。`;
  }
  if (route === "command" && /[\r\n]/.test(target)) return "自定义 ProxyCommand 不能含换行。";
  return undefined;
}

/** The ssh options one server's route contributes (empty for ssh-config). */
export function routeArgs(server) {
  const route = normalizeRoute(server?.route);
  if (route === "direct") {
    return ["-o", "ProxyCommand=none", "-o", "ProxyJump=none"];
  }
  const target = routeTarget(server);
  if (target.length === 0) return [];
  if (route === "jump") return ["-J", target];
  // `nc -X 5 -x` is OpenBSD/netcat-openbsd's SOCKS5 client, the same recipe the
  // user's own ~/.ssh/config used; a host with a different nc uses route=command.
  if (route === "socks5") return ["-o", `ProxyCommand=nc -X 5 -x ${target} %h %p`];
  if (route === "command") return ["-o", `ProxyCommand=${target}`];
  return [];
}

/**
 * Short stable key for the route, mixed into the ControlMaster socket name.
 *
 * Multiplexing keys on the connection target alone: without this, a master
 * opened through the old relay would be reused after switching to `direct` (or
 * the reverse), so the socket would answer for a path the profile no longer
 * selects. Hashing the route keeps both paths live and separate.
 */
function routeKey(server) {
  const material = [normalizeRoute(server?.route), routeTarget(server)].join("|");
  return createHash("sha1").update(material).digest("hex").slice(0, 8);
}

/**
 * One line naming the path a failed dial actually attempted.
 *
 * A stale relay and a wrong port both surface as exit 255 with an opaque
 * message; the difference is which route the profile asked for, so that is
 * stated instead of letting the reader guess at ~/.ssh/config.
 */
function routeHint(server) {
  const route = normalizeRoute(server?.route);
  const target = routeTarget(server);
  if (route === "direct") return "（route=direct：已强制绕过 ~/.ssh/config 的 ProxyCommand/ProxyJump；仍连不上请检查主机、端口与网络。）";
  if (route === "jump") return `（route=jump：经跳板 ${target}；跳板本身不可达时同样报 255。）`;
  if (route === "socks5") return `（route=socks5：经 SOCKS5 ${target}；代理不可达时同样报 255。）`;
  if (route === "command") return "（route=command：使用自定义 ProxyCommand；该命令本身失败时同样报 255。）";
  return "（route=ssh-config：本次沿用了 ~/.ssh/config 的路由。若其中的跳板/代理已不需要或已失效，把该服务器的 route 设为 direct。）";
}


/**
 * Build the ssh argv for one invocation.
 *
 * `-T` disables pseudo-terminal allocation: we want a clean byte stream for
 * both stdout and stderr, not terminal echo. `-o BatchMode=yes` is deliberately
 * NOT set — it would also disable the askpass path we rely on for passwords.
 * Instead `NumberOfPasswordPrompts` bounds the interactive fallback so a wrong
 * credential fails fast instead of hanging.
 *
 * Options:
 *  - `secret`        the server needs an askpass answer
 *  - `remoteCommand` run this instead of the default `sh -s`; used by the
 *                    persistent shell, which needs the command (bash) in argv and
 *                    its STDIN kept open for further commands
 *  - `master`        let this connection become/reuse a ControlMaster so later
 *                    calls skip the handshake
 */
export function sshArgv(server, { secret = false, remoteCommand, master = false } = {}) {
  const argv = [
    "ssh",
    "-o", "ConnectTimeout=" + String(Math.max(1, Math.round((server.connectTimeoutMs ?? 10_000) / 1000))),
    "-o", "ServerAliveInterval=15",
    "-o", "ServerAliveCountMax=4",
    // Never silently trust a changed host key; a first-time host is accepted
    // only when the user turned acceptNewHostKey on for that server.
    "-o", "StrictHostKeyChecking=" + (server.acceptNewHostKey === true ? "accept-new" : "yes"),
    "-o", "NumberOfPasswordPrompts=" + (secret ? "1" : "0"),
    // Route flags sit before the target like every other option; for
    // `ssh-config` this contributes nothing at all (today's behavior).
    ...routeArgs(server),
    "-T",
    "-p", String(server.port ?? 22)
  ];
  if (master) {
    // Multiplex: the first call pays the handshake, later ones ride the same
    // master socket. %C hashes the connection parameters, so different hosts,
    // ports and users never share (or collide on) a socket; the route suffix
    // keeps a relayed connection from being reused for a direct one.
    const path = controlPath(routeKey(server));
    if (path !== undefined) {
      argv.push(
        "-o", "ControlMaster=auto",
        "-o", `ControlPath=${path}`,
        "-o", "ControlPersist=300"
      );
    }
  }
  if (typeof server.identityFile === "string" && server.identityFile.length > 0) {
    argv.push("-i", server.identityFile);
    // A key that is not in the agent can only be used with IdentitiesOnly.
    argv.push("-o", "IdentitiesOnly=yes");
  }
  argv.push(`${server.user}@${server.host}`);
  // Default: the remote command arrives on stdin and `sh -s` reads and executes
  // it, so nothing user-supplied reaches remote argv. The persistent shell
  // instead names its interpreter here and keeps stdin open.
  argv.push(remoteCommand ?? "sh -s");
  return argv;
}

/**
 * Where ControlMaster sockets live.
 *
 * Unix-domain socket paths are capped at 104 bytes on macOS and 108 on Linux, and
 * `%C` expands to a 40-char hash — so a long $TMPDIR silently breaks every
 * connection with "ControlPath too long". The base is therefore the SHORTEST
 * usable directory (`/tmp` on posix), not os.tmpdir(), and it is owner-only so a
 * shared /tmp is still private to this user.
 *
 * `suffix` is the route key: 40-char %C plus "-" plus 8 hex still fits the
 * limit with room to spare.
 */
function controlPath(suffix = "") {
  const tail = suffix.length > 0 ? `-${suffix}` : "";
  const uid = typeof process.getuid === "function" ? process.getuid() : "u";
  const candidates = ["/tmp", tmpdir()].filter((d) => typeof d === "string" && d.length > 0);
  for (const base of candidates) {
    const dir = join(base, `.dsh-ssh-cm-${uid}`);
    // 22-ish + 40-char hash + 9-char route suffix must stay under the limit.
    if (Buffer.byteLength(join(dir, "x".repeat(40) + tail)) > 100) continue;
    try {
      mkdirSync(dir, { recursive: true, mode: 0o700 });
      chmodSync(dir, 0o700);
      return join(dir, `%C${tail}`);
    } catch { /* try the next base */ }
  }
  // No usable short directory: disable multiplexing rather than break ssh.
  return undefined;
}

/**
 * Await `promise`, but bound the post-abort wait: once the signal fires, give the
 * child `graceMs` to exit, then reject with a timeout-shaped error.
 */
function withGrace(promise, controller, graceMs) {
  return new Promise((resolve, reject) => {
    let settled = false;
    const done = (fn, value) => { if (!settled) { settled = true; fn(value); } };
    promise.then((v) => done(resolve, v), (e) => done(reject, e));
    const watch = setInterval(() => {
      if (!controller.signal.aborted) return;
      clearInterval(watch);
      setTimeout(() => done(reject, Object.assign(new Error("远程命令超时（连接未及时关闭）"), { code: "timeout" })), graceMs);
    }, 50);
    // Stop watching once the promise settles.
    promise.catch(() => {}).finally(() => clearInterval(watch));
  });
}

/**
 * Run one remote shell program. Never throws.
 *
 * @returns {Promise<{ok: true, stdout: string, stderr: string, exitCode: number|null,
 *   signal: string|null, durationMs: number, truncated: boolean}
 *   | {ok: false, code: string, message: string, stdout?: string, stderr?: string}>}
 */
export async function runRemote(ctx, server, program, options = {}) {
  const subprocess = typeof ctx.get === "function" ? ctx.get("subprocess") : undefined;
  if (subprocess === undefined || typeof subprocess.spawn !== "function") {
    return err("subprocess_unavailable", "本会话没有 subprocess 服务，无法启动 ssh。");
  }
  // An unexpressible route is a configuration error, not a dial failure: refuse
  // before spawning so nothing silently falls back to ~/.ssh/config's proxy.
  const unroutable = routeProblem(server);
  if (unroutable !== undefined) return err("route_invalid", unroutable);
  const timeoutMs = Math.min(
    MAX_TIMEOUT_MS,
    Math.max(1000, Number(options.timeoutMs ?? server.timeoutMs ?? DEFAULT_TIMEOUT_MS))
  );
  const collectMax = Math.max(4096, Number(options.maxOutputBytes ?? server.maxOutputBytes ?? 262_144));

  let askpass;
  if (typeof options.secret === "string" && options.secret.length > 0) {
    try {
      askpass = await makeAskpass(options.secret);
    } catch (error) {
      return err("askpass_unavailable", `无法建立临时 askpass 目录：${error?.message ?? error}`);
    }
  }

  const controller = new AbortController();
  const started = Date.now();
  let handle;
  try {
    handle = subprocess.spawn({
      argv: sshArgv(server, {
        secret: askpass !== undefined,
        master: options.master === true,
        // A caller that brings its own remote program names it here; the
        // default `sh -s` interprets stdin as a shell program instead.
        ...(typeof options.remoteCommand === "string" ? { remoteCommand: options.remoteCommand } : {})
      }),
      cwd: process.cwd(),
      stdio: {
        stdin: { data: program },
        stdout: { maxBytes: collectMax },
        stderr: { maxBytes: Math.min(collectMax, 65_536) }
      },
      graceMs: 2000,
      signal: controller.signal,
      ...(askpass === undefined ? {} : { env: { ...process.env, ...askpass.env } })
    });
  } catch (error) {
    await askpass?.cleanup();
    return err("spawn_failed", `无法启动 ssh：${error?.message ?? error}`);
  }

  const timer = setTimeout(() => controller.abort(), timeoutMs);
  let outcome;
  try {
    // Bounded wait. The provider contract says abort starts its documented
    // teardown, but a provider that ignores the signal must not be able to hang
    // a tool call forever — so after an abort we wait one short grace and give
    // up with a typed timeout instead of awaiting `done` indefinitely.
    outcome = await withGrace(handle.done, controller, 5000);
  } catch (error) {
    clearTimeout(timer);
    await askpass?.cleanup();
    const stderr = readCollected(handle, "stderr");
    const message = (stderr.text || String(error?.message ?? error)).trim();
    return err(controller.signal.aborted ? "timeout" : "ssh_failed", redact(message, options.secret) || "ssh 调用失败。");
  } finally {
    clearTimeout(timer);
    await askpass?.cleanup();
  }

  const stdoutRead = readCollected(handle, "stdout");
  const stderrRead = readCollected(handle, "stderr");
  const stdout = redact(stdoutRead.text, options.secret);
  const stderr = redact(stderrRead.text, options.secret);

  if (outcome.exitCode !== 0) {
    const detail = (stderr.trim() || stdout.trim()).split("\n").slice(-6).join("\n");
    // ssh reserves 255 for "ssh itself failed" — an unreachable host, a refused
    // key, a host-key mismatch. Reporting that as a plain remote exit code sends
    // the reader looking at their command instead of at the connection, so it
    // gets its own code.
    const transport = outcome.exitCode === 255;
    return {
      ok: false,
      code: transport ? "ssh_connection_failed" : "remote_command_failed",
      message: transport
        ? `SSH 连接失败：${detail || "未知原因（退出码 255）"}${routeHint(server)}`
        : `远程命令退出码 ${outcome.exitCode ?? "?"}${detail ? `：${detail}` : ""}`,
      stdout,
      stderr
    };
  }
  return {
    ok: true,
    stdout,
    stderr,
    exitCode: outcome.exitCode,
    signal: outcome.signal ?? null,
    durationMs: Date.now() - started,
    truncated: stdoutRead.lossy === true || stderrRead.lossy === true
  };
}

/** Read one collected stream without consuming it. */
function readCollected(handle, channel) {
  try {
    const reader = handle?.collected?.[channel];
    if (reader === undefined || typeof reader.readFrom !== "function") return { text: "", lossy: false };
    const read = reader.readFrom(0);
    return { text: typeof read?.text === "string" ? read.text : "", lossy: read?.lossy === true };
  } catch {
    return { text: "", lossy: false };
  }
}

/**
 * What ssh will ACTUALLY do for this server, without connecting.
 *
 * `ssh -G` expands the client configuration — ~/.ssh/config plus the route flags
 * this plugin passes — and prints the final settings. It is the only way to see
 * a relay that lives outside the plugin, which is precisely the case that makes
 * a "connection closed" error hard to explain. Images and proxies are not
 * exercised; nothing is dialed.
 *
 * @returns {Promise<{ok: true, proxy_command: string|null, proxy_jump: string|null}
 *   | {ok: false, code: string, message: string}>}
 */
export async function effectiveRoute(ctx, server) {
  const subprocess = typeof ctx.get === "function" ? ctx.get("subprocess") : undefined;
  if (subprocess === undefined || typeof subprocess.spawn !== "function") {
    return err("subprocess_unavailable", "本会话没有 subprocess 服务，无法读取 ssh 有效配置。");
  }
  const unroutable = routeProblem(server);
  if (unroutable !== undefined) return err("route_invalid", unroutable);
  const argv = [
    "ssh", "-G",
    ...routeArgs(server),
    "-p", String(server.port ?? 22),
    `${server.user}@${server.host}`
  ];
  const controller = new AbortController();
  let handle;
  try {
    handle = subprocess.spawn({
      argv,
      cwd: process.cwd(),
      stdio: { stdin: "ignore", stdout: { maxBytes: 262_144 }, stderr: { maxBytes: 65_536 } },
      graceMs: 1000,
      signal: controller.signal
    });
  } catch (error) {
    return err("spawn_failed", `无法运行 ssh -G：${error?.message ?? error}`);
  }
  const timer = setTimeout(() => controller.abort(), 15_000);
  let outcome;
  try {
    outcome = await withGrace(handle.done, controller, 3000);
  } catch (error) {
    clearTimeout(timer);
    return err("ssh_config_unreadable", `读取 ssh 有效配置失败：${String(error?.message ?? error).slice(0, 300)}`);
  }
  clearTimeout(timer);
  const text = readCollected(handle, "stdout").text;
  if (outcome.exitCode !== 0) {
    const detail = readCollected(handle, "stderr").text.trim().split("\n").slice(-3).join("\n");
    return err("ssh_config_unreadable", `读取 ssh 有效配置失败${detail ? `：${detail}` : "（ssh -G 退出码非 0）"}`);
  }
  /** First value of one `ssh -G` key, or null when ssh printed none. */
  const pick = (key) => {
    for (const line of text.split("\n")) {
      if (line.startsWith(key + " ")) return line.slice(key.length + 1).trim();
    }
    return null;
  };
  return {
    ok: true,
    proxy_command: pick("proxycommand"),
    proxy_jump: pick("proxyjump")
  };
}

/** POSIX single-quote a value for embedding in a remote shell program. */
export function shQuote(value) {
  return `'${String(value).split("'").join(`'\\''`)}'`;
}
