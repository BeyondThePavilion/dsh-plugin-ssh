/**
 * dsh-plugin-ssh — persistent remote shell.
 *
 * Why this exists: a per-call `ssh host 'cmd'` is stateless. `cd` does not
 * stick, `export` does not stick, and every call pays a handshake. A local
 * shell does not behave that way, so remote work felt different from local work.
 *
 * One long-lived `ssh -T host <shell>` is kept per (session, server) and commands
 * are written to its STDIN, so the remote shell keeps its own state between
 * calls: working directory, exported variables, shell functions, conda envs.
 * That is what "like local" actually requires.
 *
 * Protocol (all internal to this module):
 *
 *   {                      <- brace group: runs in the CURRENT shell, so `cd` and
 *     <command>                `export` persist, unlike a subshell
 *   } < /dev/null 2>&1     <- stdin redirected away from the wire, so a command
 *                             that reads stdin cannot swallow the marker below;
 *                             stderr is merged HERE so the remote shell, not
 *                             ssh, decides their order — an ssh multiplexed
 *                             channel can deliver a late stderr write after the
 *                             END marker, which would drop it from this command
 *   __dsh_ssh_rc=$?
 *   printf '__DSH_SSH_CWD_<nonce>_%s__\n' "$PWD"
 *   printf '__DSH_SSH_END_<nonce>_%s__\n' "$__dsh_ssh_rc"
 *
 * The reader collects bytes until the END marker, so it reports the command's
 * exact output (no added newline), its exit status, and the resulting working
 * directory. A per-command nonce keeps markers from colliding with real output.
 *
 * Limits, reported honestly rather than papered over:
 *  - No pseudo-terminal: interactive/TUI programs cannot be driven this way.
 *  - A command that ignores its redirected stdin is fine, but one that blocks
 *    forever (a server wait, a `while true`) hits the timeout and the whole
 *    shell is closed — the next call starts a fresh one and says state was lost.
 *  - Losing the network kills the shell; the next call restarts it.
 */

import { sshArgv, routeProblem, createAskpass, redact } from "./ssh.js";

/** Hard ceiling on buffered shell output; frames are read from the tail only. */
const MAX_BUFFER_CHARS = 16 * 1024 * 1024;

/** Random hex, per command, so a marker cannot be forged by command output. */
function nonce() {
  return Math.random().toString(16).slice(2, 10) + Date.now().toString(16).slice(-6);
}

/** One interactive-ish remote shell process. */
class RemoteShell {
  constructor({ subprocess, server, secret, shellCommand, onExit }) {
    this.subprocess = subprocess;
    this.server = server;
    this.secret = secret;
    this.shellCommand = shellCommand;
    this.onExit = onExit;
    this.buffer = "";
    this.pending = null;
    this.dead = false;
    this.deadReason = undefined;
    this.startup = "";
    this.startupShown = false;
    this.lastUsed = Date.now();
    this.queue = Promise.resolve();
    this.askpass = undefined;
    this.handle = undefined;
  }

  async start() {
    if (this.secret !== undefined && this.secret.length > 0) {
      this.askpass = await createAskpass(this.secret);
    }
    let child;
    try {
      child = this.subprocess.spawn({
        argv: sshArgv(this.server, { secret: this.askpass !== undefined, remoteCommand: this.shellCommand }),
        cwd: process.cwd(),
        stdio: {
          stdin: "pipe",
          // The live frame protocol is consumed incrementally through the
          // stream handlers below, so both outputs MUST be pipes: the
          // subprocess contract exposes `handle.stdout`/`handle.stderr` only
          // for `'pipe'`. A collect object leaves them undefined, the shell then
          // never sees its own ready/end markers, and every command waits out a
          // full timeout (measured against the real provider).
          stdout: "pipe",
          stderr: "pipe"
        },
        graceMs: 2000,
        ...(this.askpass === undefined ? {} : { env: { ...process.env, ...this.askpass.env } })
      });
    } catch (error) {
      await this.dispose();
      throw Object.assign(new Error(`无法启动 ssh：${error?.message ?? error}`), { code: "spawn_failed" });
    }
    this.handle = child;
    // stderr joins the same stream: to the reader this is one terminal, and
    // ordering between the two matters more than their origin.
    this.attach(child.stdout, false);
    this.attach(child.stderr, true);
    child.done.then(
      (outcome) => this.markDead(`ssh 退出（code ${outcome?.exitCode ?? "?"}）`),
      (error) => this.markDead(`ssh 进程错误：${error?.message ?? error}`)
    );
    // Consume the shell's own startup chatter (login banners, conda notices)
    // before the first real command, so it is never mistaken for that command's
    // output. It is surfaced once, separately.
    const ready = nonce();
    this.write(`printf '__DSH_SSH_READY_${ready}__\\n'\n`);
    const first = await this.waitFor(new RegExp(`__DSH_SSH_READY_${ready}__`), this.server.timeoutMs ?? 30000);
    this.startup = String(first.head ?? "").trim();
    this.dead = false;
    return this;
  }

  attach(stream, isErr) {
    if (stream === undefined || typeof stream.on !== "function") return;
    try { stream.setEncoding?.("utf8"); } catch { /* non-Node stream */ }
    stream.on("data", (chunk) => {
      const text = typeof chunk === "string" ? chunk : Buffer.from(chunk).toString("utf8");
      this.buffer += redact(text, this.secret);
      // Only the tail matters to the frame reader, so a runaway command must
      // not be able to grow this buffer without bound (pipes have no cap).
      if (this.buffer.length > MAX_BUFFER_CHARS) {
        this.buffer = this.buffer.slice(this.buffer.length - MAX_BUFFER_CHARS);
      }
      this.drain();
    });
    stream.on("error", () => { /* surfaced through done → markDead */ });
  }

  /**
   * Resolve the current waiter once its closing frame has arrived.
   *
   * Frames are matched with a bounded REGEX, never a bare `indexOf` on a prefix:
   * a prefix-only match leaves the marker's own tail (the rc digits) in the
   * buffer, which then leaks into the next command's output.
   */
  drain() {
    const pending = this.pending;
    if (pending === null) return;
    const match = pending.regex.exec(this.buffer);
    if (match === null) return;
    let rest = this.buffer.slice(match.index + match[0].length);
    if (rest.startsWith("\r\n")) rest = rest.slice(2);
    else if (rest.startsWith("\n")) rest = rest.slice(1);
    const head = this.buffer.slice(0, match.index);
    this.buffer = rest;
    this.pending = null;
    clearTimeout(pending.timer);
    pending.resolve({ head, match, groups: match.slice(1) });
  }

  waitFor(regex, timeoutMs) {
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        if (this.pending !== null && this.pending.regex === regex) {
          this.pending = null;
          this.markDead(`命令超时（${Math.round(timeoutMs / 1000)}s）`);
          reject(Object.assign(new Error(`远程命令超时（${Math.round(timeoutMs / 1000)} 秒）`), { code: "timeout" }));
        }
      }, timeoutMs);
      this.pending = { regex, resolve, reject, timer };
      this.drain();
    });
  }

  write(data) {
    const stdin = this.handle?.stdin;
    if (stdin === undefined || stdin === null || this.dead) {
      throw Object.assign(new Error(this.deadReason ?? "远程 shell 不可用"), { code: "shell_unavailable" });
    }
    stdin.write(data);
  }

  /** Run one command in the live shell. Serialized: one command at a time. */
  exec(command, timeoutMs) {
    const run = async () => {
      if (this.dead === true) {
        throw Object.assign(new Error(this.deadReason ?? "远程 shell 已断开"), { code: "shell_dead" });
      }
      const id = nonce();
      const endRegex = new RegExp(`__DSH_SSH_END_${id}_(-?\\d+)__`);
      const cwdRegex = new RegExp(`__DSH_SSH_CWD_${id}_([^\\n]*)__`);
      const wrapped = [
        "{",
        command,
        "} < /dev/null 2>&1",
        "__dsh_ssh_rc=$?",
        `printf '__DSH_SSH_CWD_${id}_%s__\\n' "$PWD"`,
        `printf '__DSH_SSH_END_${id}_%s__\\n' "$__dsh_ssh_rc"`
      ].join("\n") + "\n";
      const started = Date.now();
      this.lastUsed = started;
      try {
        this.write(wrapped);
      } catch (error) {
        throw Object.assign(new Error(String(error?.message ?? error)), { code: "shell_unavailable" });
      }
      const { head, groups } = await this.waitFor(endRegex, timeoutMs);
      // `head` is <this command's output><cwd frame>. Everything from the cwd
      // frame on belongs to the protocol, not to the command.
      const cwdMatch = cwdRegex.exec(head);
      const output = cwdMatch === null ? head : head.slice(0, cwdMatch.index);
      const cwd = cwdMatch === null ? undefined : cwdMatch[1];
      return {
        output,
        cwd,
        exitCode: groups.length > 0 ? Number(groups[0]) : undefined,
        durationMs: Date.now() - started
      };
    };
    // Serialize: the shell speaks one protocol at a time.
    const next = this.queue.then(run, run);
    this.queue = next.catch(() => {});
    return next;
  }

  markDead(reason) {
    if (this.dead === true) return;
    this.dead = true;
    this.deadReason = reason;
    const pending = this.pending;
    this.pending = null;
    if (pending !== null) {
      clearTimeout(pending.timer);
      pending.reject(Object.assign(new Error(reason), { code: "shell_died" }));
    }
    void this.dispose();
    try { this.onExit?.(this, reason); } catch { /* pool bookkeeping is best effort */ }
  }

  async dispose() {
    try { this.handle?.terminate?.(); } catch { /* already gone */ }
    try { this.handle?.stdin?.end?.(); } catch { /* already gone */ }
    await this.askpass?.cleanup?.();
    this.askpass = undefined;
  }

  describe() {
    return {
      server_id: this.server.id,
      alive: this.dead !== true,
      ...(this.dead === true ? { dead_reason: this.deadReason } : {}),
      idle_seconds: Math.round((Date.now() - this.lastUsed) / 1000) || 0,
      // Omitted rather than left undefined: the tool wire rejects a whole
      // result that is not lossless JSON.
      ...(this.startup.length > 0 ? { startup: this.startup.slice(0, 500) } : {})
    };
  }
}

/**
 * One shell per (session, server), lazily started, reaped when idle.
 *
 * Session scoping is deliberate: two conversations (or a subagent) get separate
 * shells, exactly as they would get separate local terminals.
 */
export class ShellPool {
  constructor({ ctx, servers, resolveSecret, config }) {
    this.ctx = ctx;
    this.servers = servers;
    this.resolveSecret = resolveSecret;
    this.config = config;
    this.shells = new Map();
    this.starting = new Map();
  }

  key(sessionId, serverId) {
    return `${sessionId}::${serverId}`;
  }

  subprocess() {
    return typeof this.ctx.get === "function" ? this.ctx.get("subprocess") : undefined;
  }

  shellCommand(server) {
    return (this.config.shellCommand ?? "bash -l").trim() || "bash -l";
  }

  /** Get (or start) the shell for one session+server. */
  async acquire(sessionId, server) {
    const key = this.key(sessionId, server.id);
    const existing = this.shells.get(key);
    if (existing !== undefined && existing.dead !== true) return existing;
    if (existing !== undefined) {
      this.shells.delete(key);
      void existing.dispose();
    }
    // Collapse concurrent starts for the same key onto one shell.
    const inFlight = this.starting.get(key);
    if (inFlight !== undefined) return await inFlight;
    const subprocess = this.subprocess();
    if (subprocess === undefined || typeof subprocess.spawn !== "function") {
      throw Object.assign(new Error("本会话没有 subprocess 服务，无法启动远程 shell。"), { code: "subprocess_unavailable" });
    }
    const auth = await this.resolveSecret(server);
    if (auth.error !== undefined) {
      throw Object.assign(new Error(auth.error.message), { code: auth.error.code });
    }
    // A route that cannot be expressed must fail here, before a shell is
    // spawned: falling through would reuse whatever ~/.ssh/config says.
    const unroutable = routeProblem(server);
    if (unroutable !== undefined) {
      throw Object.assign(new Error(unroutable), { code: "route_invalid" });
    }
    const task = (async () => {
      const shell = new RemoteShell({
        subprocess,
        server,
        secret: auth.secret,
        shellCommand: this.shellCommand(server),
        onExit: (dead) => {
          if (this.shells.get(key) === dead) this.shells.delete(key);
        }
      });
      await shell.start();
      this.shells.set(key, shell);
      return shell;
    })();
    this.starting.set(key, task);
    try {
      return await task;
    } finally {
      this.starting.delete(key);
    }
  }

  /** Run a command, transparently (re)starting the shell when needed. */
  async run(sessionId, server, command, { timeoutMs, freshShell = false } = {}) {
    if (freshShell === true) {
      await this.close(sessionId, server.id);
    }
    const shell = await this.acquire(sessionId, server);
    const result = await shell.exec(command, Math.max(1000, timeoutMs ?? server.timeoutMs ?? 30000));
    // Login banners and conda notices are shown ONCE, separately from the
    // command's own output, so they can never be mistaken for it.
    const showStartup = shell.startupShown === false && shell.startup.length > 0;
    shell.startupShown = true;
    return {
      ...result,
      ...(showStartup ? { startup_output: shell.startup } : {}),
      shell: shell.describe()
    };
  }

  async status(sessionId, serverId) {
    const shell = this.shells.get(this.key(sessionId, serverId));
    if (shell === undefined) return { server_id: serverId, alive: false, note: "尚未建立远程 shell（下一次 ssh_run 会新建）。" };
    return shell.describe();
  }

  async close(sessionId, serverId) {
    const key = this.key(sessionId, serverId);
    const shell = this.shells.get(key);
    this.shells.delete(key);
    if (shell === undefined) return false;
    // Mark dead first so an in-flight command fails fast instead of hanging.
    shell.markDead("远程 shell 已被关闭");
    await shell.dispose();
    return true;
  }

  async closeAll() {
    const all = [...this.shells.values()];
    this.shells.clear();
    for (const shell of all) {
      shell.markDead("插件已卸载");
      await shell.dispose();
    }
    return all.length;
  }

  /** Close shells idle for longer than the configured window. */
  reapIdle(idleMs) {
    let closed = 0;
    for (const [key, shell] of [...this.shells.entries()]) {
      if (Date.now() - shell.lastUsed <= idleMs) continue;
      this.shells.delete(key);
      shell.markDead(`闲置超过 ${Math.round(idleMs / 60000)} 分钟，已回收`);
      void shell.dispose();
      closed += 1;
    }
    return closed;
  }

  get size() {
    return this.shells.size;
  }
}
