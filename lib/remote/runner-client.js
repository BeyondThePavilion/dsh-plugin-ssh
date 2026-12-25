/**
 * Transport + deployment for the remote runner.
 *
 * One class owns three things the tools must not each re-invent:
 *  - deploying/upgrading `~/.dsh/remote/runner-v1.py` and verifying its sha256;
 *  - the JSON-line request/response contract, including the truncated-response
 *    rule (`end: true` absent means a mutation is UNCERTAIN, never "failed");
 *  - a small per-server circuit breaker so an unreachable host fails fast and
 *    reads can fall back to cache instead of hanging every tool call.
 */

import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { runRemote } from "../ssh.js";
import {
  MAX_REQUEST_BYTES,
  MAX_RESPONSE_BYTES,
  RUNNER_COMMAND,
  RUNNER_PROTOCOL,
  remoteError
} from "./protocol.js";

const RUNNER_SOURCE = fileURLToPath(new URL("../../runner/runner.py", import.meta.url));
const DEPLOY_TIMEOUT_MS = 120000;
const HELLO_TIMEOUT_MS = 25000;
const BREAKER_THRESHOLD = 3;
const BREAKER_BASE_MS = 30000;
const BREAKER_MAX_MS = 300000;

let cachedSource;
function runnerSource() {
  if (cachedSource === undefined) {
    const bytes = readFileSync(RUNNER_SOURCE);
    cachedSource = {
      base64: bytes.toString("base64"),
      sha256: createHash("sha256").update(bytes).digest("hex"),
      bytes: bytes.byteLength
    };
  }
  return cachedSource;
}

function lastJsonLine(stdout) {
  const lines = stdout.split("\n");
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

/** Map a transport failure onto the REMOTE_* namespace. */
function transportFailure(run, { mutation }) {
  const detail = { transport: run?.code, stderr: stderrTail(run) };
  if (run?.code === "timeout") {
    return mutation
      ? remoteError("REMOTE_UNCERTAIN", "请求已发出但连接超时，无法确认是否生效。", detail)
      : remoteError("REMOTE_OFFLINE", "读取超时，服务器未响应。", detail);
  }
  if (run?.code === "ssh_connection_failed") {
    return remoteError("REMOTE_OFFLINE", run.message ?? "SSH 连接失败。", detail);
  }
  if (run?.code === "subprocess_unavailable" || run?.code === "spawn_failed") {
    return remoteError("REMOTE_TRANSPORT", "本会话无法启动 ssh。", detail);
  }
  const text = `${run?.stdout ?? ""}\n${run?.stderr ?? ""}`;
  if (/python3: (command )?not found|python3: No such file|(?:can(?:no|')t) open file/i.test(text)) {
    return remoteError("REMOTE_RUNNER_MISSING", "远端缺少 python3 或 runner 未安装。", detail);
  }
  return remoteError("REMOTE_TRANSPORT", run?.message ?? "远端调用失败。", detail);
}

export class RunnerClient {
  constructor({ ctx, config, log }) {
    this.ctx = ctx;
    this.config = config;
    this.log = log;
    this.helloByServer = new Map();
    this.failures = new Map();
    this.openUntil = new Map();
  }

  source() {
    return runnerSource();
  }

  helloCacheKey(server) {
    return server.id;
  }

  isOpen(serverId) {
    const until = this.openUntil.get(serverId);
    if (until === undefined) return false;
    if (Date.now() >= until) {
      this.openUntil.delete(serverId);
      return false;
    }
    return true;
  }

  noteFailure(serverId) {
    const count = (this.failures.get(serverId) ?? 0) + 1;
    this.failures.set(serverId, count);
    if (count >= BREAKER_THRESHOLD) {
      const exponent = Math.min(count - BREAKER_THRESHOLD, 4);
      const wait = Math.min(BREAKER_BASE_MS * 2 ** exponent, BREAKER_MAX_MS);
      this.openUntil.set(serverId, Date.now() + wait);
    }
  }

  noteSuccess(serverId) {
    this.failures.delete(serverId);
    this.openUntil.delete(serverId);
  }

  /**
   * One request/response exchange. Returns `{ok:true, result}` or a typed error.
   * `mutation` changes the meaning of an unparseable/truncated response: it
   * becomes UNCERTAIN rather than PROTOCOL_MISMATCH.
   */
  async callRaw(server, request, { secret, timeoutMs, mutation = false } = {}) {
    const payload = `${JSON.stringify({ protocol: RUNNER_PROTOCOL, ...request })}\n`;
    if (Buffer.byteLength(payload) > MAX_REQUEST_BYTES) {
      return remoteError("REMOTE_TOO_LARGE", `请求 ${Buffer.byteLength(payload)} 字节，超过上限 ${MAX_REQUEST_BYTES}。`);
    }
    const run = await runRemote(this.ctx, server, payload, {
      remoteCommand: RUNNER_COMMAND,
      timeoutMs: timeoutMs ?? Math.max(30000, Number(this.config?.commandTimeoutMs) || 30000),
      maxOutputBytes: MAX_RESPONSE_BYTES,
      secret,
      master: this.config?.useControlMaster !== false
    });
    if (run.ok !== true) {
      this.noteFailure(server.id);
      return transportFailure(run, { mutation });
    }
    this.noteSuccess(server.id);
    const response = lastJsonLine(run.stdout);
    if (response === undefined) {
      return mutation
        ? remoteError("REMOTE_UNCERTAIN", "runner 响应无法解析，操作结果不确定。", { stderr: stderrTail(run) })
        : remoteError("REMOTE_PROTOCOL_MISMATCH", "runner 响应不是 JSON。", { stderr: stderrTail(run) });
    }
    if (response.end !== true) {
      return mutation
        ? remoteError("REMOTE_UNCERTAIN", "runner 响应被截断，操作结果不确定。", { op_id: request.op_id })
        : remoteError("REMOTE_PROTOCOL_MISMATCH", "runner 响应被截断。", { op_id: request.op_id });
    }
    if (response.protocol !== RUNNER_PROTOCOL) {
      return remoteError("REMOTE_PROTOCOL_MISMATCH", `协议版本不符：runner=${response.protocol}，client=${RUNNER_PROTOCOL}。`);
    }
    if (response.ok !== true) {
      return {
        ok: false,
        code: typeof response.code === "string" ? response.code : "REMOTE_INTERNAL",
        message: typeof response.message === "string" ? response.message : "runner 报告失败。",
        ...(response.detail === undefined || response.detail === null ? {} : { detail: response.detail })
      };
    }
    return { ok: true, result: response.result ?? {} };
  }

  async hello(server, { secret } = {}) {
    const response = await this.callRaw(server, { op: "hello" }, { secret, timeoutMs: HELLO_TIMEOUT_MS });
    if (response.ok === true) {
      this.helloByServer.set(this.helloCacheKey(server), { at: Date.now(), value: response.result });
    }
    return response;
  }

  /**
   * Make sure a current runner answers on this server. Reuses a recent hello,
   * redeploys on a hash mismatch or a missing runner, and never deploys twice.
   */
  async ensure(server, { secret, fresh = false } = {}) {
    if (!fresh && this.isOpen(server.id)) {
      return remoteError("REMOTE_OFFLINE", `服务器 ${server.id} 处于熔断冷却中（连续失败）。`);
    }
    const key = this.helloCacheKey(server);
    const cached = this.helloByServer.get(key);
    if (!fresh && cached !== undefined && Date.now() - cached.at < 60000 && cached.value?.runner_sha256 === this.source().sha256) {
      return { ok: true, hello: cached.value, cached: true };
    }
    let hello = await this.hello(server, { secret });
    if (hello.ok === true && hello.result?.runner_sha256 === this.source().sha256) {
      return { ok: true, hello: hello.result, cached: false };
    }
    if (hello.ok === true) {
      this.log?.info?.(`ssh: runner sha mismatch on ${server.id} (${hello.result?.runner_sha256 ?? "unknown"} != ${this.source().sha256}), redeploying`);
    } else if (hello.code !== "REMOTE_RUNNER_MISSING" && hello.code !== "REMOTE_PROTOCOL_MISMATCH") {
      return hello;
    }
    const deployed = await this.deploy(server, { secret });
    if (deployed.ok !== true) return deployed;
    hello = await this.hello(server, { secret });
    if (hello.ok !== true) return hello;
    if (hello.result?.runner_sha256 !== this.source().sha256) {
      return remoteError("REMOTE_PROTOCOL_MISMATCH", "runner 部署后校验不一致。", {
        out: hello.result?.runner_sha256,
        expected: this.source().sha256
      });
    }
    return { ok: true, hello: hello.result, cached: false, deployed: true };
  }

  async deploy(server, { secret } = {}) {
    const source = this.source();
    const program = [
      "umask 077",
      "python3 - <<'__DSH_INSTALL__'",
      "import base64, hashlib, json, os",
      `payload = r"""${source.base64}"""`,
      "data = base64.b64decode(payload)",
      'base = os.path.expanduser("~/.dsh/remote")',
      'state = os.path.join(base, "state")',
      'for path in (base, state, os.path.join(state, "locks"), os.path.join(state, "ops"), os.path.join(state, "jobs")):',
      "    os.makedirs(path, mode=0o700, exist_ok=True)",
      "    try:",
      "        os.chmod(path, 0o700)",
      "    except OSError:",
      "        pass",
      'tmp = os.path.join(base, "runner-v1.py.new")',
      'with open(tmp, "wb") as handle:',
      "    handle.write(data)",
      "os.chmod(tmp, 0o700)",
      "digest = hashlib.sha256(data).hexdigest()",
      'os.replace(tmp, os.path.join(base, "runner-v1.py"))',
      "print(json.dumps({\"ok\": True, \"sha256\": digest, \"bytes\": len(data)}))",
      "__DSH_INSTALL__"
    ].join("\n") + "\n";
    const run = await runRemote(this.ctx, server, program, {
      timeoutMs: DEPLOY_TIMEOUT_MS,
      maxOutputBytes: 65536,
      secret,
      master: this.config?.useControlMaster !== false
    });
    if (run.ok !== true) {
      this.noteFailure(server.id);
      const failure = transportFailure(run, { mutation: false });
      if (failure.code === "REMOTE_OFFLINE" || failure.code === "REMOTE_TRANSPORT") {
        return remoteError("REMOTE_RUNNER_MISSING", `无法部署 runner：${failure.message}`, failure.detail);
      }
      return failure;
    }
    const report = lastJsonLine(run.stdout);
    if (report === undefined || report.ok !== true) {
      return remoteError("REMOTE_RUNNER_MISSING", "runner 部署没有返回可用的校验信息。", { stderr: stderrTail(run) });
    }
    if (report.sha256 !== source.sha256) {
      return remoteError("REMOTE_PROTOCOL_MISMATCH", "runner 部署后 sha256 与本地不一致。", {
        remote: report.sha256,
        local: source.sha256
      });
    }
    this.log?.info?.(`ssh: runner ${source.sha256.slice(0, 12)} deployed to ${server.id} (${report.bytes} bytes)`);
    this.helloByServer.delete(this.helloCacheKey(server));
    return { ok: true, sha256: report.sha256, bytes: report.bytes };
  }

  /** Capabilities for panel/status use; never throws. */
  capabilities(server) {
    const cached = this.helloByServer.get(this.helloCacheKey(server));
    return cached?.value ?? undefined;
  }
}
