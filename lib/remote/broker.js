/**
 * Client for the resident broker.
 *
 * The broker is the only resident component on a server. It owns the GPU queue,
 * durable submission and task services; everything else stays a one-shot
 * request on the stateless runner, so a broker outage can only degrade queueing.
 *
 * Transport: the caller runs `broker-client` on the far side of an SSH channel,
 * and that process proxies one JSON line to `~/.dsh/remote/run/broker.sock`.
 * No TCP port is opened.
 *
 * Recovery contract:
 *  - a failed exchange is reported as BROKER_DOWN, never as success;
 *  - `call()` re-ensures once on BROKER_DOWN / BROKER_PROTOCOL_MISMATCH /
 *    BROKER_DRAINING, then retries the same request exactly once;
 *  - `ensure()` is idempotent and serialized on the server by a flock, so a
 *    burst of callers starts at most one broker.
 */

import { randomUUID } from "node:crypto";
import { runRemote } from "../ssh.js";
import {
  BROKER_COMMAND,
  BROKER_ENSURE_COMMAND,
  BROKER_PROTOCOL,
  MAX_RESPONSE_BYTES
} from "./protocol.js";

const EXCHANGE_TIMEOUT_MS = 15000;
const ENSURE_TIMEOUT_MS = 30000;
const DOCTOR_TIMEOUT_MS = 25000;

function lastJsonLine(stdout) {
  const lines = String(stdout ?? "").split("\n");
  for (let index = lines.length - 1; index >= 0; index -= 1) {
    const line = lines[index].trim();
    if (!line.startsWith("{")) continue;
    try {
      return JSON.parse(line);
    } catch { /* keep looking upward */ }
  }
  return undefined;
}

function stderrTail(run) {
  const text = String(run?.stderr ?? "").trim() || String(run?.stdout ?? "").trim();
  return text.split("\n").slice(-4).join("\n").slice(0, 600);
}

export class BrokerClient {
  /**
   * @param {object} options
   * @param {object} options.ctx - host context (needs `subprocess`).
   * @param {object} [options.config] - plugin config (ControlMaster flag).
   * @param {object} [options.log] - logger.
   * @param {Function} [options.run] - injectable transport (tests use a local spawn).
   */
  constructor({ ctx, config, log, run = runRemote } = {}) {
    this.ctx = ctx;
    this.config = config;
    this.log = log;
    this.run = run;
    this.ensured = new Map(); // serverId -> timestamp of the last successful ensure
  }

  #transport(secret, timeoutMs) {
    return {
      timeoutMs,
      maxOutputBytes: MAX_RESPONSE_BYTES,
      secret,
      master: this.config?.useControlMaster !== false
    };
  }

  async #exchange(server, body, { secret, timeoutMs } = {}) {
    const run = await this.run(this.ctx, server, `${body}\n`, {
      ...this.#transport(secret, timeoutMs ?? EXCHANGE_TIMEOUT_MS),
      remoteCommand: BROKER_COMMAND
    });
    if (run.ok !== true) {
      return {
        ok: false,
        code: "BROKER_DOWN",
        message: run.message ?? "broker 通道不可用。",
        detail: { transport: run.code, stderr: stderrTail(run) }
      };
    }
    const response = lastJsonLine(run.stdout);
    if (response === undefined) {
      return {
        ok: false,
        code: "BROKER_DOWN",
        message: "broker 响应不是 JSON。",
        detail: { stderr: stderrTail(run) }
      };
    }
    if (response.protocol !== undefined && response.protocol !== BROKER_PROTOCOL) {
      return {
        ok: false,
        code: "BROKER_PROTOCOL_MISMATCH",
        message: `broker 协议 ${response.protocol} 与客户端 ${BROKER_PROTOCOL} 不符。`
      };
    }
    return response;
  }

  /** Reuse a matching broker or start one. Returns `{ok, reused, pid, ...}`. */
  async ensure(server, { secret } = {}) {
    const run = await this.run(this.ctx, server, "", {
      ...this.#transport(secret, ENSURE_TIMEOUT_MS),
      remoteCommand: BROKER_ENSURE_COMMAND
    });
    if (run.ok !== true) {
      return {
        ok: false,
        code: "REMOTE_OFFLINE",
        message: run.message ?? "SSH 不可用，无法 ensure broker。",
        detail: { transport: run.code, stderr: stderrTail(run) }
      };
    }
    const response = lastJsonLine(run.stdout);
    if (response === undefined) {
      return {
        ok: false,
        code: "BROKER_UNAVAILABLE",
        message: "broker-ensure 没有返回 JSON。",
        detail: { stderr: stderrTail(run) }
      };
    }
    if (response.ok !== true) {
      return {
        ok: false,
        code: typeof response.code === "string" ? response.code : "BROKER_UNAVAILABLE",
        message: typeof response.message === "string" ? response.message : "broker ensure 失败。"
      };
    }
    const result = response.result ?? {};
    this.ensured.set(server.id, Date.now());
    return { ok: true, ...result };
  }

  /**
   * One broker request. A dead or stale broker is replaced once and the same
   * request is retried; a second failure is returned as-is (no retry storm).
   */
  async call(server, op, payload = {}, { secret, timeoutMs } = {}) {
    const body = JSON.stringify({
      protocol: BROKER_PROTOCOL,
      id: `br-${randomUUID().slice(0, 8)}`,
      op,
      ...payload
    });
    let response = await this.#exchange(server, body, { secret, timeoutMs });
    const recoverable = response.ok !== true
      && (response.code === "BROKER_DOWN"
        || response.code === "BROKER_PROTOCOL_MISMATCH"
        || response.code === "BROKER_DRAINING");
    if (!recoverable) return response;
    this.log?.info?.(`ssh: broker on ${server.id} unavailable (${response.code}); ensuring`);
    const ensured = await this.ensure(server, { secret });
    if (ensured.ok !== true) return ensured;
    response = await this.#exchange(server, body, { secret, timeoutMs });
    return response;
  }

  async status(server, options = {}) {
    return this.call(server, "hello", {}, options);
  }

  async doctor(server, { secret } = {}) {
    return this.call(server, "doctor", {}, { secret, timeoutMs: DOCTOR_TIMEOUT_MS });
  }

  async drain(server, options = {}) {
    return this.call(server, "drain", {}, options);
  }

  /** Last successful ensure time for a server, for diagnostics only. */
  lastEnsured(serverId) {
    return this.ensured.get(serverId);
  }
}

/** True when a runner `hello` advertises the broker capability. */
export function hasBroker(hello) {
  return Number(hello?.features?.broker ?? 0) === BROKER_PROTOCOL;
}
