/**
 * dsh-plugin-ssh — one remote task mirrored into the native DSH job registry.
 *
 * Why this is a module rather than inline tool code: the mirror has four
 * independent lifecycle edges (output pump, producer outcome, user cancel,
 * fiber teardown) and getting any one of them wrong strands a job — visible in
 * the Jobs panel as a row that never settles. Keeping them in one place makes
 * each edge explicit and testable.
 *
 * Contract notes measured against the live `ctx.jobs` service:
 *  - `start(spec)` is SYNCHRONOUS and returns the registry-issued id; `spec.run`
 *    is invoked during that call, before `start` returns.
 *  - Output should travel through `spec.output` pull sources, not ad-hoc
 *    `handle.append()` calls: the registry pumps a source and drains it once
 *    more before settlement, which is exactly the guarantee that a command's
 *    final output line survives the settle it caused. Pushed appends have no
 *    such ordering against `done`.
 *  - `run()` must return `{done, cancel}` immediately. `done` settles the job;
 *    `cancel` is the cancellation hook the registry calls on `kill`.
 *  - A pull source is read by BYTE offset (`read(fromByte) -> {text, nextOffset,
 *    lossy}`), so the ring tracks a byte offset and a text index per append.
 */

import { sshArgv, routeProblem, redact } from "./ssh.js";

/** Hard cap on one mirrored job's retained ring. */
export const RING_MAX_BYTES = 512 * 1024;

/** Append to the ring, dropping whole chunks from the head past the cap. */
export function pushChunk(row, text, channel) {
  if (row === undefined || typeof text !== "string" || text.length === 0) return;
  const bytes = Buffer.byteLength(text, "utf8");
  row.chunks.push({ text, bytes, channel });
  row.bytesTotal += bytes;
  while (row.bytesTotal - row.bytesStart > RING_MAX_BYTES && row.chunks.length > 1) {
    const dropped = row.chunks.shift();
    row.bytesStart += dropped.bytes;
  }
}

/** Read the ring for one byte window, honouring the lossy contract. */
export function readRing(row, fromByte) {
  const from = Math.max(0, Number.isFinite(fromByte) ? Number(fromByte) : 0);
  const lossy = from < row.bytesStart;
  const start = Math.max(from, row.bytesStart);
  let offset = row.bytesStart;
  let text = "";
  for (const chunk of row.chunks) {
    const end = offset + chunk.bytes;
    if (end > start) text += chunk.text;
    offset = end;
  }
  return { text, nextOffset: offset, lossy };
}

/**
 * Non-consuming read of one collected stream.
 *
 * NOTE: this is only a FALLBACK. Measured against the live `ctx.subprocess`
 * provider, a collected reader's `readFrom(0)` does not reliably re-serve bytes
 * that the registry already pumped, so post-hoc collection silently loses
 * stdout while stderr (never pumped) survives. The primary path therefore
 * streams `handle.stdout`/`handle.stderr` as they arrive, which is both live and
 * immune to that offset bookkeeping.
 */
function readChannel(handle, channel) {
  try {
    const reader = handle?.collected?.[channel];
    if (reader === undefined || typeof reader.readFrom !== "function") return "";
    const read = reader.readFrom(0);
    return typeof read?.text === "string" ? read.text : "";
  } catch {
    return "";
  }
}

/** Attach a live stream to the ring, decoding UTF-8 across chunk boundaries. */
function pipeStream(stream, row, channel, secret) {
  if (stream === undefined || typeof stream.on !== "function") return false;
  try {
    stream.setEncoding?.("utf8");
  } catch { /* some providers expose a non-Node stream */ }
  stream.on("data", (chunk) => {
    const text = typeof chunk === "string" ? chunk : Buffer.from(chunk).toString("utf8");
    pushChunk(row, secret === undefined ? text : redact(text, secret), channel);
  });
  stream.on("error", () => { /* the settlement path reports the failure */ });
  return true;
}

/**
 * Start one remote command as a mirrored background job.
 *
 * @returns {{ok: true, jobId: string} | {ok: false, code: string, message: string}}
 */
export function startRemoteJob({ jobs, subprocess, server, command, label, owner, secret, env }) {
  if (jobs === undefined || typeof jobs.start !== "function") {
    return { ok: false, code: "jobs_unavailable", message: "本会话没有 job 控制器，无法桥接后台任务。" };
  }
  if (subprocess === undefined || typeof subprocess.spawn !== "function") {
    return { ok: false, code: "subprocess_unavailable", message: "本会话没有 subprocess 服务，无法启动 ssh。" };
  }
  const unroutable = routeProblem(server);
  if (unroutable !== undefined) {
    return { ok: false, code: "route_invalid", message: unroutable };
  }

  /** The live row, read by the output source. Created inside run(). */
  let row;

  const jobId = jobs.start({
    kind: "ssh",
    label: `SSH ${server.id} · ${label}`,
    owner,
    output: [{
      read(fromByte) {
        if (row === undefined) return { text: "", nextOffset: 0, lossy: false };
        // A terminal marker (exit code, cancellation) is appended lazily on the
        // first read after it happened, so it lands inside the drained window.
        if (row.pendingTerminal !== undefined) {
          pushChunk(row, row.pendingTerminal);
          row.pendingTerminal = undefined;
        }
        return readRing(row, fromByte);
      }
    }],
    run: (handle) => {
      row = {
        jobId: handle.id,
        chunks: [],
        bytesTotal: 0,
        bytesStart: 0,
        startedAt: Date.now(),
        settled: false,
        cancelled: false,
        pendingTerminal: undefined
      };

      let child;
      try {
        child = subprocess.spawn({
          argv: sshArgv(server, { secret: secret !== undefined }),
          cwd: process.cwd(),
          stdio: {
            stdin: { data: `${command}\n` },
            stdout: { maxBytes: 8 * 1024 * 1024 },
            stderr: { maxBytes: 2 * 1024 * 1024 }
          },
          graceMs: 2000,
          ...(env === undefined ? {} : { env: { ...process.env, ...env } })
        });
      } catch (error) {
        row.pendingTerminal = `\n[ssh] 无法启动：${error?.message ?? error}\n`;
        return {
          done: Promise.resolve({ status: "failed", detail: `spawn 失败：${error?.message ?? error}`.slice(0, 300) }),
          cancel: () => {}
        };
      }

      row.terminate = () => { try { child.terminate(); } catch { /* already exited */ } };

      // Live mirror: attach both pipes immediately so the Jobs panel shows
      // output while the command runs, and so nothing depends on the collected
      // readers' offsets (see the note on readChannel).
      const streamedOut = pipeStream(child.stdout, row, "stdout", secret);
      const streamedErr = pipeStream(child.stderr, row, "stderr", secret);

      // The producer's outcome: awaited exit facts, then the final drain. Both
      // settle paths (natural exit and cancellation) converge here.
      const finished = child.done.then(
        (outcome) => ({ outcome }),
        (error) => ({ spawnError: String(error?.message ?? error) })
      );

      // Cancellation resolves the settle path without waiting for the child, so
      // a wedged connection cannot keep the panel row spinning.
      const stopped = new Promise((resolve) => { row.resolveStop = resolve; });
      const settled = Promise.race([
        finished.then((result) => ({ kind: "exit", result })),
        stopped.then((reason) => ({ kind: "cancel", reason }))
      ]);

      settled.then(async ({ kind, result, reason }) => {
        if (row.settled === true) return;
        if (kind === "cancel") {
          row.pendingTerminal = `\n[ssh] 已取消：${reason ?? "用户请求"}\n`;
          row.settled = true;
          row.decide?.({ status: "killed", detail: `已取消（${reason ?? "用户请求"}）` });
          row.terminate();
          return;
        }
        if (result.spawnError !== undefined) {
          row.pendingTerminal = `\n[ssh] 运行失败：${result.spawnError}\n`;
          row.settled = true;
          row.decide?.({ status: "failed", detail: result.spawnError.slice(0, 300) });
          return;
        }
        // Anything the live pipes did not deliver (a provider without stream
        // handles) is picked up from the collected readers as a fallback; the
        // ring is byte-based, so re-appending is not detectable here, and the
        // streams are the primary path.
        if (!streamedOut) {
          const late = redact(readChannel(child, "stdout"), secret);
          if (late.length > 0) pushChunk(row, late, "stdout");
        }
        if (!streamedErr) {
          const late = redact(readChannel(child, "stderr"), secret);
          if (late.length > 0) pushChunk(row, late, "stderr");
        }
        const exitCode = result.outcome?.exitCode;
        const seconds = ((Date.now() - row.startedAt) / 1000).toFixed(1);
        if (exitCode === 0) {
          row.pendingTerminal = `\n[ssh] 完成：退出码 0，用时 ${seconds}s\n`;
          row.settled = true;
          row.decide?.({ status: "completed", detail: `退出码 0，用时 ${seconds}s` });
          return;
        }
        const tail = readChannel(child, "stderr").trim().split("\n").slice(-3).join("\n").slice(0, 400);
        row.pendingTerminal = `\n[ssh] 退出码 ${exitCode ?? "?"}（信号 ${result.outcome?.signal ?? "无"}）${tail ? `：${tail}` : ""}\n`;
        row.settled = true;
        row.decide?.({ status: "failed", detail: `退出码 ${exitCode ?? "?"}` });
      }).catch(() => {
        row.settled = true;
        row.decide?.({ status: "failed", detail: "runner error" });
      });

      try { handle.updateProgress(`已连接 ${server.id}，任务运行中`); } catch { /* settled */ }

      return {
        done: new Promise((resolve) => { row.decide = resolve; }),
        cancel: (reason) => {
          if (row.settled === true) return;
          row.cancelled = true;
          try { handle.updateProgress(`取消中：${reason ?? "用户请求"}`); } catch { /* settled */ }
          row.resolveStop(reason);
        }
      };
    }
  });

  return { ok: true, jobId };
}

/** Terminate the SSH child behind a settled job (fiber teardown / explicit kill). */
export function terminateJob(row) {
  try { row?.terminate?.(); } catch { /* already exited */ }
}
