/**
 * Wire protocol constants and the error namespace shared by the remote tools.
 *
 * The runner is versioned by protocol, not by plugin version: a protocol bump
 * means every installed runner must be redeployed, which is why the handshake
 * carries it explicitly.
 */

import { randomBytes } from "node:crypto";

export const RUNNER_PROTOCOL = 1;
export const RUNNER_VERSION = "1.0.0";
export const RUNNER_REMOTE_PATH = "~/.dsh/remote/runner-v1.py";
export const RUNNER_COMMAND = 'python3 "$HOME/.dsh/remote/runner-v1.py" request';

/**
 * The resident broker speaks its own protocol, versioned independently of the
 * request protocol: a broker upgrade drains and replaces the process, while the
 * one-shot runner keeps answering the same request protocol.
 */
export const BROKER_PROTOCOL = 2;
export const BROKER_VERSION = "0.2.0";
export const BROKER_COMMAND = 'python3 "$HOME/.dsh/remote/runner-v1.py" broker-client';
export const BROKER_ENSURE_COMMAND = 'python3 "$HOME/.dsh/remote/runner-v1.py" broker-ensure';
export const BROKER_DOCTOR_COMMAND = 'python3 "$HOME/.dsh/remote/runner-v1.py" broker-doctor';

export const MAX_REQUEST_BYTES = 12 * 1024 * 1024;
export const MAX_WRITE_BYTES = 8 * 1024 * 1024;
export const MAX_RESPONSE_BYTES = 8 * 1024 * 1024;
export const DEFAULT_READ_BYTES = 51200;
export const READ_LIMIT = 2000;
export const BATCH_READ_MAX = 20;

const ULID_ALPHABET = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";

/** Lexicographically sortable op id (26 chars, Crockford base32). */
export function newOpId(prefix = "op") {
  let time = Date.now();
  let stamp = "";
  for (let index = 0; index < 10; index += 1) {
    stamp = ULID_ALPHABET[time % 32] + stamp;
    time = Math.floor(time / 32);
  }
  const bytes = randomBytes(16);
  let tail = "";
  for (let index = 0; index < 16; index += 1) {
    tail += ULID_ALPHABET[bytes[index] % 32];
  }
  return `${prefix}-${stamp}${tail}`;
}

/** One typed failure in the REMOTE_* namespace. */
export function remoteError(code, message, detail) {
  return {
    ok: false,
    code,
    message,
    ...(detail === undefined ? {} : { detail })
  };
}

export const MUTATION_OPS = new Set([
  "fs.write",
  "fs.edit",
  "fs.mkdir",
  "fs.delete",
  "fs.copy",
  "fs.move",
  "fs.restore",
  "fs.patch"
]);

export function isMutation(op) {
  return MUTATION_OPS.has(op);
}

/** Human hint appended to a typed code, for the model. */
export const CODE_HINTS = {
  REMOTE_OFFLINE: "当前连不上服务器。已有缓存可读（标 stale）；写操作被拒绝。恢复后重试。",
  REMOTE_UNCERTAIN: "操作已发出但结果未确认。用 remote_fs op=stat 复核，或原样重试同一次操作（op_id 幂等）。",
  REMOTE_NO_WORKSPACE: "先 remote_workspace bind server=<id> root=<绝对路径>。",
  REMOTE_UNKNOWN_SERVER: "用 ssh_hosts 查看已配置的服务器 id。",
  REMOTE_ROOT_INVALID: "工作区根必须是已存在的目录。",
  REMOTE_SCOPE_DENIED: "目标在绑定根之外（或软链逃逸）。只能在 bind 的根内操作。",
  REMOTE_EXISTS: "目标已存在。覆盖请先读版本。",
  REMOTE_STALE_VERSION: "文件已变。重新 remote_read 取新版本后重做。",
  REMOTE_VERSION_REQUIRED: "覆盖已存在文件必须带 expected_version：先 remote_read。",
  REMOTE_AMBIGUOUS_EDIT: "old 匹配到多处。补上下文，或改用 remote_patch。",
  REMOTE_EDIT_NOT_FOUND: "old 在文件里找不到。先 remote_read 确认原文。",
  REMOTE_PATCH_MISMATCH: "补丁与当前内容不符。先用 dry_run 看每个文件的结果。",
  REMOTE_DRAFT_CONFLICT: "草稿的基线版本与远端不符（离线期间被改过）。details.conflicts 里有草稿 hunk 与当前区域；修正后可用同一 outbox_id 重试，先用 dry_run 预检。",
  REMOTE_TOO_LARGE: "超过单次上限。分块读/写，或改用 remote_transfer。",
  REMOTE_CONFLICT: "传输偏移与远端不一致。用 remote_transfer op=status 查看后按 next_offset 续传。",
  REMOTE_CHECKSUM_MISMATCH: "校验失败，目标未提交。保留的 .part 可用于排查或重传。",
  REMOTE_LOCK_TIMEOUT: "文件被另一个操作锁住。稍后重试。",
  REMOTE_RUNNER_MISSING: "远端 runner 未装或 python3 缺失。重新 bind 会部署 runner。",
  REMOTE_PROTOCOL_MISMATCH: "runner 版本不符。重新部署（bind 会自动处理）。",
  REMOTE_UNSUPPORTED: "远端缺少该能力，看 backend/features。",
  REMOTE_INVALID_ARGUMENT: "参数不合法，看 message 指明的那一项。",
  REMOTE_INVALID_PATTERN: "正则或 glob 无效。",
  REMOTE_TIMEOUT: "远端操作超时；结果可能需要复核。",
  BROKER_DOWN: "服务器上的 broker 没有运行。ensure 会自动拉起；持续失败看 ~/.dsh/remote/run/broker.log。",
  BROKER_UNAVAILABLE: "broker 起不来。检查远端 python3、磁盘空间与 ~/.dsh/remote/run 权限。",
  BROKER_PROTOCOL_MISMATCH: "broker 协议版本不符，ensure 会先 drain 再替换；仍失败说明旧进程没有退出。",
  BROKER_DRAINING: "broker 正在退出（升级或重启），稍后重试。",
  BROKER_UNSUPPORTED: "该 broker 版本不支持这个操作，先升级 runner。",
  BROKER_UNAUTHORIZED: "socket 只接受同 uid 连接；检查 ~/.dsh/remote/run 的属主与权限。"
};

/** Attach a stable hint when the code is known. */
export function withHint(result) {
  if (result?.ok === false && result.code !== undefined && result.hint === undefined) {
    const hint = CODE_HINTS[result.code];
    if (hint !== undefined) return { ...result, hint };
  }
  return result;
}
