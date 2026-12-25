/**
 * dsh-plugin-ssh — SSH GPU server management for DeepSeek Harness.
 *
 * Named exports only (official cordis reads name/inject/Config/apply).
 *
 * Shape of this phase:
 *  - one fiber; tools registered by the fiber itself (single-entry pattern:
 *    subpath fibers do not resolve from the dsh process graph for
 *    profile-installed packages);
 *  - the transport is the SYSTEM ssh client spawned through the abstract
 *    `ctx.subprocess` service, so the user's existing ~/.ssh/config, keys,
 *    agent, known_hosts and ControlMaster keep working and no native dependency
 *    is added. Remote programs travel on the child's stdin, never in argv;
 *  - server profiles live in this plugin's own Config, so they land in the
 *    profile configuration file and render in the DSH settings panel. SSH
 *    secrets never do: only a credential REFERENCE is stored, and the secret
 *    itself stays in the DSH credential store, read at call time through
 *    `ctx.credentials.resolve(ref)`;
 *  - a long-running remote task is bridged into the native DSH background-job
 *    registry (`ctx.jobs`), so it appears in the Jobs panel with live output,
 *    is cancellable from there, and wakes the owning session on completion
 *    through the ordinary followup/inject path.
 *
 * Failure faces are typed codes, never thrown across the tool boundary.
 */

import z from "@deepseek-ai/schemastery";
import { defineTool } from "@deepseek-ai/dsh-tools";
import { runRemote, err as sshErr, shQuote, normalizeRoute, routeTarget, effectiveRoute } from "./ssh.js";
import { BrokerClient } from "./remote/broker.js";
import { gpuFromTool, phaseOf, resolveSubmittedTask, startCoordinator, submitTasks, summarizeTasks, taskSpec } from "./remote/submission.js";
import { registerRemoteTools } from "./remote/tools.js";
import { launchDetachedJob, mirrorDetachedJob } from "./remote/detach.js";
import { newOpId } from "./remote/protocol.js";
import { appendJob, findJobRecord, readServerJobs, serversWithJobs } from "./remote/job-ledger.js";
import { reconcileRemoteJobs } from "./remote/reconcile.js";
import { GpuScheduler } from "./gpu-scheduler.js";
import { QueuePlaceholders } from "./queue-jobs.js";
import {
  jobLimitError as jobLimitErrorOf,
  liveRemoteJobs as liveRemoteJobsOf,
  releaseJobSlot as releaseJobSlotOf
} from "./job-slots.js";
import { describeCards, pinEnv } from "./gpu-plan.js";
import { deliverPendingJobNotices, announcePendingDrafts, gpuStartedNotice, gpuUsageNotice } from "./remote/notice.js";
import { Outbox } from "./remote/outbox.js";
import { ShellPool } from "./session-shell.js";
import {
  defaultGpuProgram,
  parseGpuSections,
  parseCustomGpuOutput,
  splitSections,
  summarizeGpus
} from "./gpu.js";

const name = "dsh-plugin-ssh";

const inject = ["tools", "timer", "credentials", "connection"];

/**
 * Prompt guidance for long remote jobs. It sits right after the harness's own
 * background-jobs section so it refines that rule ("collect every job before a
 * final answer") instead of fighting it: remote training is collected by the
 * completion notice, so the agent ends the turn after submitting.
 */
const SSH_LONG_TASK_RULE = [
  "## 远程训练与评测任务",
  "训练、评测、批量推理，以及任何需要轮询或预计超过约 30 秒的远程命令，**优先用 `ssh_exec_bg`（单条）或 `ssh_batch`（一批）**；提交后**立即结束本回合**，完成（成功、失败或取消）时原生后台任务通知会唤醒你。",
  "- **短任务直接用 `ssh_run` 执行掉**：秒级、几十秒内、单卡快速验证（包括 GPU 短任务）不必为了排队而拆成后台任务。",
  "- 不要用 `ssh_run` 起长训练/评测，也不要用 `nohup`/`&` 把长任务丢到后台：那些进程不会出现在任务管理里、没有日志偏移、也不会唤醒你。",
  "- 非 GPU 长任务同样用 `ssh_exec_bg`（不传 `gpu`）：服务器会直接启动、不占 GPU、**不排队**。",
  "- 不要用 `wait_agent`、`job_output wait:true`、sleep 或反复 `ssh_job_status` 去等这类任务。",
  "- 本条优先于「给出最终答复前收集所有后台任务」的默认要求：远程训练/评测按长任务处理，提交后结束回合。",
  "- 被唤醒后：`ssh_job_status` 看阶段与 rc，`ssh_job_log` 按 offset 读完整日志；取消用 `ssh_job_kill`。`job_output` 是消费式且只保留尾部。",
  "- 秒级查询用 `ssh_run`。"
].join("\n");

/**
 * Optional, generic workflow guidance for remote experiment projects. It is
 * intentionally project-agnostic: project-specific paths (artifact roots, shared
 * bare repo addresses, machine roles) belong in the server's `notes` or the
 * project's AGENTS.md. Off by default — it encodes opinions about worktree use
 * that should not silently apply to every project sharing this plugin.
 */
const EXPERIMENT_GUIDANCE = [
  "## 远程实验工作流建议（可选提示）",
  "以下是一般性建议，不是强制规则；若当前项目的 AGENTS.md、服务器 notes 或用户当次指令更具体，以其为准。",
  "- **分支与 worktree**：每条实验线用一个长期分支（如 `exp/<slug>`），在关键节点打 tag；同一实验线换轮次或修 bug 时在该分支/worktree 内继续提交，不要每轮 `git worktree add` 新目录。只有两条实验线需要**同时**修改并运行不同代码时才临时建 worktree；完成后 `git worktree move` 进归档或 `git worktree remove`，不要长期堆积。`remote_git op=worktree_add` 会新建 worktree 和分支——先 `remote_git op=worktree` 看现有工作树，能复用就复用，别把它当成每轮实验的默认动作。",
  "- **产物出仓库**：runs、checkpoint、logits/score 缓存、特征/中间数组、大图与长日志写到仓库外独立的产物根（例如 `~/artifacts/<project>-artifacts/<slug 或 EXP-ID>/`、`~/datasets/...`），不要留在 worktree 里，也不要让大产物进 git 历史。worktree 只留源码、配置、小摘要与 manifest；每个 RUN 在产物目录留 `manifest.json`（commit、分支/tag、命令、seed、环境、文件清单）。",
  "- **跨机同步**：两台机器之间只通过 git 同步代码版本（共享 bare repo，或 `git bundle` 的 fetch/push）；另一台机器各自 `git fetch` 后 `git switch` 或在本机 `git worktree add`。不要把整棵含 `.git` 的 worktree rsync/scp 到另一台机器，也不要拷含另一台绝对路径的 `.git` 文件或手工 mv 后建软链冒充 worktree。",
  "- **归档**：先迁出并核对未跟踪的大产物、生成清单；确认跟踪文件无未提交修改；用 `git worktree move`/`git worktree remove` 交给 git 维护注册表，而不是只 `mv` 目录；保留分支、tag 与可恢复的 bundle。",
  "- **记录代码版本**：RUN 记录写 `commit sha + 分支/tag + 产物根路径`，worktree 名只作辅助定位，不作为唯一版本标识。"
].join("\n");

/** One configured server profile. Kept flat so the settings page can edit it. */
const ServerConfig = z.object({
  id: z.string().default("").description("服务器 id（工具与面板引用它）；留空时按 name 生成。"),
  name: z.string().default("").description("显示名，如「实验室 A100」。"),
  host: z.string().default("").description("主机名或 IP。"),
  port: z.number().default(22).description("SSH 端口。"),
  user: z.string().default("").description("SSH 用户名。"),
  auth: z.string().default("agent").description("认证方式：agent（本机密钥/agent，推荐）或 password（密码存凭据存储）。"),
  credentialRef: z.string().default("").description("密码/私钥口令的凭据 ref 名（auth=password 时必填）；密钥本体存凭据存储。"),
  identityFile: z.string().default("").description("可选：私钥路径（留空则用 ssh 自身配置与 agent）。"),
  acceptNewHostKey: z.boolean().default(false).description("允许首次连接时自动接受未知主机指纹（StrictHostKeyChecking=accept-new）。"),
  route: z.string().default("ssh-config").description("路由方式（可选）：ssh-config＝沿用 ~/.ssh/config 里的跳板/代理（默认）；direct＝强制直连，忽略 ~/.ssh/config 的 ProxyCommand/ProxyJump；jump＝经 jumpHost 指定的跳板；socks5＝经 socks5Proxy 的 SOCKS5 代理；command＝把 proxyCommand 原样交给 ssh。"),
  jumpHost: z.string().default("").description("route=jump 时的跳板机：~/.ssh/config 里的别名（如 bastion），或 user@host[:port]。"),
  socks5Proxy: z.string().default("").description("route=socks5 时的代理地址 host:port（经 nc -X 5 -x 连接）。"),
  proxyCommand: z.string().default("").description("route=command 时的自定义 ProxyCommand（原样传给 ssh -o ProxyCommand=...，%h/%p 由 ssh 展开）。"),
  gpuCommand: z.string().default("").description("可选：自定义 GPU 查询命令（CSV：index,name,util,memUsed,memTotal,temp[,uuid[,busId]]）；留空用内置 nvidia-smi 批量查询。"),
  gpuBinary: z.string().default("nvidia-smi").description("GPU 查询可执行文件名（gpuCommand 留空时生效）。"),
  maxGpus: z.number().min(0).max(64).default(0).description("并发额度：本机作业最多同时占用几张卡（0=不限）。按实际占用的卡数计，不限定必须是哪几张——前几张被占时照样可以用后面的空卡。"),
  excludedGpus: z.string().default("").description("不参与调度的卡：index 或 uuid 前缀，逗号分隔（如 \"2,GPU-3ab\"）。"),
  preferredGpus: z.string().default("").description("优先使用的卡（软偏好，不硬排除）：index、uuid 或型号名（如 \"4090\"、\"RTX 4090\"）或型号子串，逗号分隔；在空卡/非空卡各自的档内排最前，不改变空卡优先与 maxGpus 上限。"),
  sharedPlacement: z.string().default("own_first").description("没有可用空卡时的共享选卡策略（空卡永远第一优先级，且不超过 maxGpus）：own_first＝先复用本机作业已持有的卡（受每卡共享并发上限约束）/ busy_first＝优先占他人程序已在使用的卡 / spread＝尽量分散到负载最低、进程数最少的卡。"),
  maxSharedPerCard: z.number().min(1).max(64).default(2).description("每张卡最多同时接受几个本机共享任务（1–64，默认 2）。这是防止共享任务全堆在一张卡上的硬上限；他人进程数不在此计数内。"),
  notes: z.string().default("").description("该服务器的使用说明（Markdown）：登录方式、队列/分区约定、数据盘路径、注意事项等。模型在操作该服务器前会先读它。")
}).description("一台 SSH GPU 服务器");

const Config = z.object({
  enabled: z.boolean().default(true).description("启用 SSH GPU 服务器管理"),
  servers: z.array(ServerConfig).default([]).description("服务器清单（在设置页可视化增删改）"),
  connectTimeoutMs: z.number().min(1000).max(120000).default(10000).description("SSH 连接超时（毫秒）"),
  commandTimeoutMs: z.number().min(1000).max(900000).default(30000).description("单条远程命令默认超时（毫秒）"),
  gpuCacheSeconds: z.number().min(0).max(3600).default(30).description("GPU 视图缓存秒数（0=不缓存）；面板刷新靠它避免频繁打服务器"),
  shellCommand: z.string().default("bash -l").description("远程持久 shell 的启动命令（默认 bash -l，登录环境：PATH/conda/alias 都在）"),
  shellIdleMinutes: z.number().min(1).max(1440).default(30).description("远程 shell 闲置多少分钟后自动回收"),
  useControlMaster: z.boolean().default(true).description("用 ControlMaster 复用 SSH 连接：首次握手后后续命令走同一连接，快一个数量级"),
  maxOutputBytes: z.number().min(4096).max(8388608).default(262144).description("单条命令保留的输出上限（字节）"),
  pollIntervalSeconds: z.number().min(5).max(3600).default(15).description("后台任务输出回传轮询间隔（秒）"),
  maxBackgroundJobsPerSession: z.number().min(1).max(64).default(8).description("每会话最多同时运行的远程后台任务数"),
  gpuQueuePollSeconds: z.number().min(5).max(300).default(15).description("GPU 队列检查间隔（秒）：有排队或运行中的 GPU 作业时才真正拨号"),
  gpuVramMarginMb: z.number().min(0).max(65536).default(1024).description("共享模式的显存安全余量（MB）：估计值之外再留这么多才允许放进去"),
  remoteCacheMaxMb: z.number().min(0).max(4096).default(512).description("remote_* 读取缓存上限（MB，0=不缓存）：离线读只从缓存回答并标 stale，绝不冒充新内容。"),
  experimentGuidance: z.boolean().default(true).description("在系统提示里注入一段远程实验工作流建议（默认是通用的：长期分支+tag、worktree 按需建、大产物出仓库、跨机走 git、归档用 worktree move/remove；填了 projectGuidance 就用它）。默认开启；设为 false 可关闭。"),
  projectGuidance: z.string().default("").description("可选：自定义项目规范文本（Markdown）。experimentGuidance=true 且本字段非空时，用它代替内置通用建议注入系统提示；可写 项目专属路径、产物根、共享仓库地址等。留空则用内置通用建议。")
}).description("SSH GPU 服务器管理设置");

/** Accept a few spellings for the auth mode; anything unknown means agent. */
function normalizeAuth(raw) {
  const s = String(raw ?? "").trim().toLowerCase();
  if (s === "password" || s === "passphrase" || s === "secret") return "password";
  return "agent";
}

/**
 * Slugify a display name into a tool-safe id.
 *
 * Non-ASCII is ENCODED rather than dropped: a name like 「实验室 A100」 must not
 * collapse to `a100`, or every same-model server in the same list would collide
 * onto one id and the tools could not tell them apart. Unicode escapes keep the
 * id ASCII (safe in tool arguments and URLs) and still unique per name.
 */
function slugify(raw) {
  return String(raw ?? "")
    .replace(/[^\x20-\x7e]+/g, (chunk) => Array.from(chunk).map((c) => `u${c.codePointAt(0).toString(16)}`).join(""))
    .replace(/[^A-Za-z0-9_-]+/g, "-")
    .replace(/-+/g, "-")
    .replace(/^-+|-+$/g, "")
    .toLowerCase();
}

/** Derive a stable, tool-safe server id from whatever the user supplied. */
function deriveServerId(server, index) {
  const explicit = String(server.id ?? "").trim();
  if (explicit.length > 0) return explicit;
  const fromName = slugify(server.name);
  if (fromName.length > 0) return fromName.slice(0, 64);
  const fromHost = slugify(server.host);
  return fromHost.length > 0 ? fromHost.slice(0, 64) : `server-${index + 1}`;
}

/** Project config servers into the resolved runtime shape, dropping unusable rows. */
function resolveServers(config) {
  return serverProjection(config).servers;
}

/**
 * One pass over `config.servers` producing BOTH the raw rows with their write
 * coordinates (index + resolved id) and the resolved runtime shape.
 *
 * Both halves must be derived together: a server's id falls back to its name
 * (then its host), and duplicates get a numeric suffix. Re-deriving an id in a
 * second place would silently disagree with the tool/panel lookup, so the
 * settings page and the tools share this single projection.
 */
function serverProjection(config) {
  const rows = Array.isArray(config.servers) ? config.servers : [];
  const servers = [];
  const entries = [];
  const seen = new Set();
  rows.forEach((raw, index) => {
    const host = String(raw?.host ?? "").trim();
    const user = String(raw?.user ?? "").trim();
    let id = deriveServerId(raw, index);
    if (seen.has(id)) {
      let n = 2;
      while (seen.has(`${id}-${n}`)) n += 1;
      id = `${id}-${n}`;
    }
    seen.add(id);
    // Incomplete profiles stay in the settings list (so they can be finished)
    // but never reach the tools, where they could only produce a failed dial.
    const complete = host.length > 0 && user.length > 0;
    entries.push({ index, resolved_id: id, complete });
    if (!complete) return;
    servers.push({
      id,
      name: String(raw?.name ?? "").trim() || id,
      host,
      port: Number(raw?.port ?? 22) || 22,
      user,
      auth: normalizeAuth(raw?.auth),
      credentialRef: String(raw?.credentialRef ?? "").trim(),
      identityFile: String(raw?.identityFile ?? "").trim(),
      acceptNewHostKey: raw?.acceptNewHostKey === true,
      // Routing stays optional: an absent/unknown value means "inherit
      // ~/.ssh/config", which is exactly what the plugin did before.
      route: normalizeRoute(raw?.route),
      jumpHost: String(raw?.jumpHost ?? "").trim(),
      socks5Proxy: String(raw?.socks5Proxy ?? "").trim(),
      proxyCommand: String(raw?.proxyCommand ?? "").trim(),
      gpuCommand: String(raw?.gpuCommand ?? "").trim(),
      gpuBinary: String(raw?.gpuBinary ?? "").trim() || "nvidia-smi",
      maxGpus: Number.isFinite(Number(raw?.maxGpus)) ? Math.max(0, Math.min(64, Math.floor(Number(raw?.maxGpus)))) : 0,
      excludedGpus: String(raw?.excludedGpus ?? "").trim(),
      preferredGpus: String(raw?.preferredGpus ?? "").trim(),
      sharedPlacement: ["own_first", "busy_first", "spread"].includes(String(raw?.sharedPlacement ?? "").trim())
        ? String(raw?.sharedPlacement ?? "").trim()
        : "own_first",
      maxSharedPerCard: Number.isFinite(Number(raw?.maxSharedPerCard))
        ? Math.max(1, Math.min(64, Math.floor(Number(raw?.maxSharedPerCard))))
        : 2,
      notes: String(raw?.notes ?? ""),
      connectTimeoutMs: config.connectTimeoutMs ?? 10000,
      timeoutMs: config.commandTimeoutMs ?? 30000,
      maxOutputBytes: config.maxOutputBytes ?? 262144
    });
  });
  return { servers, entries };
}

/* ------------------------------------------------------------------ *
 * Tool output schemas (JSON Schema, wire shape).
 * ------------------------------------------------------------------ */

const ERR_PROPERTIES = {
  code: { type: "string" },
  message: { type: "string" }
};
const ERROR_SCHEMA = {
  type: "object",
  additionalProperties: false,
  properties: { ...ERR_PROPERTIES }
};
/** The shape most tools return: a typed body, or a typed error. */
const RESULT_SCHEMA = {
  type: "object",
  additionalProperties: true,
  properties: { ok: { type: "boolean" }, ...ERR_PROPERTIES }
};

function renderValue(_args, value) {
  return [{ type: "text", text: JSON.stringify(value) }];
}

function presentCall(title, kind, rawInput) {
  return { card: "generic", title, kind, ...(rawInput === undefined ? {} : { rawInput }) };
}

const SERVER_ID_PARAM = {
  server: { type: "string", required: true, description: "服务器 id（用 ssh_hosts 查看已配置的 id/名称）。" }
};

/**
 * Stable typed error result; safe for model consumption.
 *
 * `ok: false` is added so EVERY result from this plugin carries the same
 * discriminator: successes say `ok: true`, failures say `ok: false` with a
 * `code`. Without it a caller cannot tell a failure object from a success that
 * simply has a `code` field.
 */
function err(code, message) {
  return { ok: false, ...sshErr(code, message) };
}
function internalError(message) {
  return sshErr("internal_error", message ?? "The ssh operation failed.");
}

/* ------------------------------------------------------------------ *
 * apply — GPU cache, tools, settings channel.
 * ------------------------------------------------------------------ */

function apply(ctx, config) {
  if (config.enabled === false) return;

  /** Resolved servers, recomputed per call so a config edit applies at once. */
  const serversNow = () => resolveServers(config);
  const findServer = (key) => {
    const needle = String(key ?? "").trim().toLowerCase();
    if (needle.length === 0) return undefined;
    const all = serversNow();
    // No "only one server so it must be that one" guess: a mistyped server id
    // must fail loudly instead of silently running a command on the only host.
    return all.find((s) => s.id.toLowerCase() === needle)
      ?? all.find((s) => s.name.toLowerCase() === needle)
      ?? all.find((s) => s.host.toLowerCase() === needle);
  };
  /** Actionable miss: an unknown id must not look like a broken server. */
  function serverMiss(key) {
    const all = serversNow();
    if (all.length === 0) return err("no_servers", "还没有配置任何服务器：在设置页「SSH GPU 服务器」里添加一台，或改本插件 config 的 servers。");
    return err("unknown_server", `没有匹配的服务器 ${JSON.stringify(key)}。已配置：${all.map((s) => s.id).join(", ")}。`);
  }

  /**
   * Resolve the secret for one server, if its auth mode needs one.
   * Returns {secret} / {secret: undefined} / {error}.
   */
  async function resolveSecret(server) {
    if (server.auth !== "password") return { secret: undefined };
    if (server.credentialRef.length === 0) {
      return { error: err("credential_ref_missing", `服务器 ${server.id} 用密码认证但没有配置凭据 ref。请在设置页填写凭据 ref 名并写入密钥。`) };
    }
    try {
      const resolved = await ctx.credentials.resolve(server.credentialRef);
      if (resolved === undefined || resolved.value === undefined || String(resolved.value).length === 0) {
        return { error: err("credential_missing", `凭据 ${server.credentialRef} 未设置。用 ssh_key_set 或在设置页写入。`) };
      }
      return { secret: String(resolved.value) };
    } catch (error) {
      return { error: err("credential_error", `读取凭据 ${server.credentialRef} 失败：${error?.message ?? error}`) };
    }
  }

  /** Run one remote program on one server, resolving auth first. Never throws. */
  async function exec(server, program, options = {}) {
    const auth = await resolveSecret(server);
    if (auth.error !== undefined) return auth.error;
    return await runRemote(ctx, server, program, {
      ...options,
      secret: auth.secret,
      // One-shot calls ride a multiplexed connection: the panel's 30 s refresh
      // and back-to-back probes then cost a channel, not a handshake.
      master: options.master ?? (config.useControlMaster !== false),
      timeoutMs: options.timeoutMs ?? server.timeoutMs,
      maxOutputBytes: options.maxOutputBytes ?? server.maxOutputBytes
    });
  }

  /* ---------------- persistent remote shell ------------------------------ */

  /**
   * One long-lived shell per (session, server). This is what makes remote
   * execution behave like a local shell: `cd`, `export`, shell functions and
   * conda envs survive between calls because it is the SAME shell process.
   */
  const shells = new ShellPool({
    ctx,
    servers: serversNow,
    resolveSecret,
    config
  });
  const shellIdleMs = Math.max(1, config.shellIdleMinutes ?? 30) * 60 * 1000;
  const reaper = ctx.timer.interval(() => {
    try { shells.reapIdle(shellIdleMs); } catch { /* reaping is best effort */ }
  }, 60_000);
  ctx.effect?.(() => () => {
    clearInterval(reaper);
    void shells.closeAll();
  });

  /* ---------------- GPU collection (shared by tool + panel) -------------- */

  const gpuCache = new Map(); // serverId -> {at, value}
  const gpuCacheMs = Math.max(0, config.gpuCacheSeconds ?? 30) * 1000;

  /** Build the remote program for one server: custom command or the default batch. */
  function gpuProgram(server) {
    if (server.gpuCommand.length > 0) {
      // A custom command's output is not sentinel-delimited; it carries the CSV
      // shape directly (that is what the setting documents).
      return { program: `${server.gpuCommand} 2>&1; exit 0\n`, custom: true };
    }
    return { program: defaultGpuProgram(server.gpuBinary), custom: false };
  }

  /** Collect one server's GPU state. `fresh` bypasses the panel cache. */
  async function collectGpu(server, { fresh = false } = {}) {
    const cached = gpuCache.get(server.id);
    if (!fresh && gpuCacheMs > 0 && cached !== undefined && Date.now() - cached.at < gpuCacheMs) {
      return { ...cached.value, cached: true, age_ms: Date.now() - cached.at };
    }
    const { program, custom } = gpuProgram(server);
    const run = await exec(server, program, { timeoutMs: Math.max(server.timeoutMs, 20000) });
    if (run.ok !== true) {
      const value = {
        server_id: server.id,
        server_name: server.name,
        host: `${server.user}@${server.host}:${server.port}`,
        connected: false,
        error: { code: run.code, message: run.message }
      };
      // A transport failure is cached very briefly: enough to keep one panel
      // refresh from re-dialling an unreachable host, short enough that a
      // recovered host shows up on the next tick.
      gpuCache.set(server.id, { at: Date.now() - Math.max(0, gpuCacheMs - 3000), value });
      return { ...value, cached: false };
    }
    const parsed = custom
      ? parseCustomGpuOutput(run.stdout)
      : parseGpuSections(splitSections(run.stdout));
    const summary = summarizeGpus(parsed.gpus);
    const value = {
      server_id: server.id,
      server_name: server.name,
      host: `${server.user}@${server.host}:${server.port}`,
      connected: true,
      gpus: parsed.gpus,
      summary,
      unattributed_processes: parsed.unattributed_processes,
      processes_visible: parsed.processes_visible,
      missing_driver: parsed.missing_driver === true,
      collected_at: new Date().toISOString(),
      duration_ms: run.durationMs,
      truncated: run.truncated === true
    };
    gpuCache.set(server.id, { at: Date.now(), value });
    return { ...value, cached: false };
  }

  /** Collect every configured server concurrently. One bad host never blocks. */
  async function collectAll({ fresh = false } = {}) {
    const all = serversNow();
    const results = await Promise.all(all.map(async (server) => {
      try {
        return await collectGpu(server, { fresh });
      } catch (error) {
        return {
          server_id: server.id,
          server_name: server.name,
          host: `${server.user}@${server.host}:${server.port}`,
          connected: false,
          error: { code: "internal_error", message: String(error?.message ?? error) }
        };
      }
    }));
    return results;
  }

  /* ---------------- session activity (background jobs) ------------------- */

  /**
   * Ownership index for mirrored remote tasks: jobId -> {sessionId, serverId,
   * label, command, startedAt}. The job registry owns the jobs themselves (its
   * records outlive this fiber by design); this map answers only "which of my
   * remote tasks is this", which the registry does not model.
   */
  const rowSessions = new Map();
  // Process-local memory for the "drafts are ready" reminder, so reopening a
  // session does not repeat the same row.
  const announcedDrafts = new Set();

  ctx.effect?.(() => () => {
    // The registry cancels live work when the producer's scope is disposed, and
    // it announces those settlements with cause 'teardown'. Clear only our own
    // index; killing here would fight the registry's own teardown ordering.
    rowSessions.clear();
  });

  /* ---------------- remote workspace (tools only, no preset) ------------- */

  // Host-plane tools that operate inside a bound remote root. Deliberately no
  // ctx.fs/ctx.shell provider and no preset.
  const remoteApi = registerRemoteTools({ ctx, config, findServer, resolveSecret, serversNow, log: ctx.logger });

  const broker = new BrokerClient({ ctx, config, log: ctx.logger });
  /** Ledger job id -> live coordinator job id (restart adoption). */
  const reconciledSubmissions = new Map();
  /** server id -> hash of the last policy pushed to its broker. */
  const policyPushed = new Map();

  /**
   * Push the settings-page limits to the server, which is the authority for
   * placement. Only `maxGpus`/`excludedGpus` are projected; other policy knobs
   * stay server-owned and are read back through `ssh_queue`.
   */
  async function ensureServerPolicy(server) {
    const desired = {
      max_cards: Math.max(0, Number(server.maxGpus ?? 0) || 0),
      excluded_cards: String(server.excludedGpus ?? "").split(/[,\s]+/).filter(Boolean),
      // Commas split entries only: a GPU model name may contain spaces
      // ("RTX 4090"), so its two words must stay one token.
      preferred_cards: String(server.preferredGpus ?? "")
        .split(",")
        .map((token) => token.trim())
        .filter((token) => token.length > 0),
      shared_placement: server.sharedPlacement ?? "own_first",
      max_shared_per_card: Math.max(1, Number(server.maxSharedPerCard ?? 2) || 2)
    };
    const key = JSON.stringify(desired);
    if (policyPushed.get(server.id) === key) return;
    const auth = await resolveSecret(server);
    if (auth.error !== undefined) return;
    const current = await broker.call(server, "queue.policy.get", {}, { secret: auth.secret, timeoutMs: 20000 });
    if (current.ok !== true) return;
    const merged = { ...(current.result?.policy ?? {}), ...desired };
    const pushed = await broker.call(server, "queue.policy.set", { policy: merged }, { secret: auth.secret, timeoutMs: 20000 });
    if (pushed.ok === true) {
      policyPushed.set(server.id, key);
      ctx.logger.info(`ssh: pushed policy to ${server.id} (max_cards=${desired.max_cards}, excluded=${desired.excluded_cards.join("|") || "none"}, preferred=${desired.preferred_cards.join("|") || "none"}, shared_placement=${desired.shared_placement}, max_shared_per_card=${desired.max_shared_per_card})`);
    }
  }

  try {
    const systemPrompt = typeof ctx.get === "function" ? ctx.get("systemPrompt") : undefined;
    if (systemPrompt !== undefined && typeof systemPrompt.section === "function") {
      systemPrompt.section({
        name: "ssh-remote-long-tasks",
        order: systemPrompt.getSectionOrder("TOOL_JOBS") + 10,
        text: SSH_LONG_TASK_RULE
      });
      if (config?.experimentGuidance !== false) {
        const custom = typeof config?.projectGuidance === "string" ? config.projectGuidance.trim() : "";
        systemPrompt.section({
          name: "ssh-experiment-guidance",
          order: 510,
          text: custom.length > 0 ? custom : EXPERIMENT_GUIDANCE
        });
      }
    }
  } catch (error) {
    ctx.logger.warn(`ssh: registering the long-task prompt section failed: ${error?.message ?? error}`);
  }

  /** Live, still-counted rows for one session (native registry is the liveness authority). */
  const liveRemoteJobs = (sessionId) =>
    liveRemoteJobsOf(rowSessions, typeof ctx.get === "function" ? ctx.get("jobs") : undefined, sessionId);

  function countLiveRemoteJobs(sessionId) {
    return liveRemoteJobs(sessionId).length;
  }

  /** Mark a row as no longer holding its concurrency slot (idempotent). */
  function releaseJobSlot(jobId) {
    releaseJobSlotOf(rowSessions, jobId);
  }

  /** One actionable `job_limit` refusal with occupancy and what to do next. */
  function jobLimitError(sessionId, maxJobs) {
    return jobLimitErrorOf(
      rowSessions,
      typeof ctx.get === "function" ? ctx.get("jobs") : undefined,
      sessionId,
      maxJobs
    );
  }

  /**
   * Capture git/config provenance once for the bound workspace. The queue task
   * carries it into the remote job's meta, so an experiment can still be traced
   * back to the exact checkout.
   */
  async function captureProvenance({ server, auth, agent, cwd, configPath, seed, enabled }) {
    if (enabled === false) return undefined;
    const bound = remoteApi.registry.find({ sessionId: agent.session.id });
    if (bound.ok !== true) return undefined;
    const chosenCwd = typeof cwd === "string" && cwd.length > 0 ? cwd : bound.binding.root;
    const inside = chosenCwd === bound.binding.root || chosenCwd.startsWith(`${bound.binding.root}/`);
    if (!inside) return undefined;
    const captured = await remoteApi.runner.callRaw(server, {
      op: "provenance",
      job_id: newOpId("prov"),
      path: chosenCwd,
      ...(typeof configPath === "string" && configPath.length > 0 ? { config_path: configPath } : {}),
      roots: bound.binding.roots,
      writable_roots: bound.binding.writable_roots
    }, { secret: auth.secret, timeoutMs: 30000 });
    if (captured.ok !== true) return undefined;
    return { ...captured.result, seed: seed ?? null };
  }

  /**
   * Degraded path when the broker cannot start: no queue, but a plain detached
   * task still runs and is mirrored. GPU requests never take this path because
   * placement must not be guessed.
   */
  async function legacyDetached({ args, server, auth, agent, command }) {
    const label = String(args.label ?? "").trim() || `${server.id}: ${command.split("\n")[0].slice(0, 60)}`;
    const sessionId = agent.session.id;
    const wantedCwd = typeof args.cwd === "string" && args.cwd.trim().length > 0 ? args.cwd.trim() : undefined;
    const provenanceArgs = {
      enabled: args.provenance !== false,
      ...(typeof args.config_path === "string" ? { config_path: args.config_path } : {}),
      ...(args.seed === undefined ? {} : { seed: args.seed })
    };
    const started = await startDetached({
      server,
      command,
      label,
      sessionId,
      cwd: wantedCwd,
      env: args.env,
      conda: args.conda,
      provenanceArgs
    });
    if (started.ok !== true) return err(started.code ?? "job_start_failed", started.message);
    return {
      ok: true,
      job_id: started.job_id,
      remote_job_id: started.remote_job_id,
      server_id: server.id,
      label,
      mode: "detach",
      scheduler: "local-fallback",
      pid: started.pid,
      note: "服务器队列不可用，已退回无队列的 detach；修复 broker 后才能排队与分配显卡。"
    };
  }


  /* ---------------- GPU job scheduler ------------------------------------ */

  /**
   * Tell one session its queued GPU job finally started (or finished with the
   * sampled memory). Delivery is `agent.inject` — no spontaneous turn.
   */
  function announceToSession(sessionId, message) {
    if (message === undefined || typeof sessionId !== "string") return;
    const agents = typeof ctx.get === "function" ? ctx.get("agents") : undefined;
    const agent = agents?.get?.(sessionId);
    if (agent === undefined || typeof agent.inject !== "function") return;
    try {
      agent.inject(message);
    } catch { /* a notice must never break the job path */ }
  }

  /**
   * Start one detached remote job (remote-first, then mirror + ledger).
   *
   * Shared by the `ssh_exec_bg` tool and the GPU queue dispatcher. `gpu` is the
   * placement the scheduler already decided on: it pins CUDA_VISIBLE_DEVICES,
   * records the card set, and lets settlement report the sampled memory.
   */
  async function startDetached({ server, command, label, sessionId, cwd, env, conda, provenanceArgs, gpu }) {
    const auth = await resolveSecret(server);
    if (auth.error !== undefined) return auth;
    const jobs = typeof ctx.get === "function" ? ctx.get("jobs") : undefined;
    if (jobs === undefined || typeof jobs.start !== "function") {
      return { ok: false, code: "jobs_unavailable", message: "本会话没有 job 控制器，无法桥接后台任务：请改用 ssh_run（前台执行，有超时），或在有任务面板的会话里调用。" };
    }
    const ensured = await remoteApi.runner.ensure(server, { secret: auth.secret });
    if (ensured.ok !== true) return ensured;
    const bound = remoteApi.registry.find({ sessionId });
    const boundRoot = bound.ok === true ? bound.binding.root : undefined;
    const chosenCwd = cwd !== undefined ? cwd : boundRoot;
    const plannedJobId = newOpId("job");
    let provenance;
    if (provenanceArgs?.enabled !== false && chosenCwd !== undefined && bound.ok === true) {
      const inside = chosenCwd === bound.binding.root || chosenCwd.startsWith(`${bound.binding.root}/`);
      if (inside) {
        const captured = await remoteApi.runner.callRaw(server, {
          op: "provenance",
          job_id: plannedJobId,
          path: chosenCwd,
          ...(typeof provenanceArgs?.config_path === "string" ? { config_path: provenanceArgs.config_path } : {}),
          roots: bound.binding.roots,
          writable_roots: bound.binding.writable_roots
        }, { secret: auth.secret, timeoutMs: 30000 });
        if (captured.ok === true) provenance = { ...captured.result, seed: provenanceArgs?.seed ?? null };
      }
    }
    const jobEnv = gpu === undefined ? env : pinEnv(gpu.cards, env);
    const launched = await launchDetachedJob({
      runner: remoteApi.runner,
      server,
      secret: auth.secret,
      command,
      label,
      jobId: plannedJobId,
      ...(chosenCwd === undefined ? {} : { cwd: chosenCwd }),
      ...(jobEnv === undefined ? {} : { env: jobEnv }),
      ...(conda === undefined ? {} : { conda }),
      ...(provenance === undefined ? {} : { provenance })
    });
    if (launched.ok !== true) return launched;
    const pollMs = Math.max(1000, Math.min(10000, Number(config.pollIntervalSeconds ?? 15) * 1000));
    let mirroredJobId;
    const alerts = [];
    const gpuRecord = gpu === undefined ? undefined : {
      mode: gpu.mode,
      cards: describeCards(gpu.cards),
      vram_mb: gpu.vram_mb ?? 0,
      requested_count: gpu.count ?? 1
    };
    const mirrored = mirrorDetachedJob({
      jobs,
      runner: remoteApi.runner,
      server,
      secret: auth.secret,
      remoteJobId: launched.remoteJobId,
      command,
      label,
      owner: sessionId,
      pollMs,
      onAlert: (alert) => { alerts.push(alert); },
      // Teardown (owner/session/service disposal) also cancels the mirror; only
      // an explicit reason may reach the remote host. Audit what arrived so the
      // next restart shows the real reason instead of another guess.
      ownerIsLive: () => (typeof ctx.get === "function" ? ctx.get("agents")?.get?.(sessionId) : undefined) !== undefined,
      onCancel: (info) => {
        // An explicit cancel (from ssh_job_kill or the native task panel)
        // frees the session concurrency slot at once. Teardown only stops the
        // mirror and must not release anything by itself.
        if (info?.teardown !== true && mirroredJobId !== undefined) {
          try { releaseJobSlot(mirroredJobId); } catch { /* slot bookkeeping is best effort */ }
        }
        try {
          appendJob(remoteApi.state, server.id, {
            job_id: mirroredJobId ?? launched.remoteJobId,
            remote_job_id: launched.remoteJobId,
            server_id: server.id,
            session: sessionId,
            state: "cancel-observed",
            reason: info.reason,
            owner_live: info.ownerLive,
            teardown: info.teardown
          });
        } catch { /* audit only */ }
      },
      onMetrics: (metrics) => {
        const entry = mirroredJobId === undefined ? undefined : rowSessions.get(mirroredJobId);
        if (entry !== undefined) entry.metrics = metrics;
      },
      onSettle: (result) => {
        // Teardown only stops the mirror: the job is still running remotely and
        // the next start's reconcile will pick it up. Writing "settled" here
        // would hide it from that pass.
        if (result?.teardown === true) return;
        const settledId = mirroredJobId ?? launched.remoteJobId;
        const usage = gpuRecord === undefined ? undefined : gpuScheduler.noteSettled(settledId)?.usage;
        // Keep the sampled usage on the registry row too: a completed job
        // stays listed, and dropping the reservation must not erase its report.
        if (gpuRecord !== undefined && mirroredJobId !== undefined) {
          const entry = rowSessions.get(mirroredJobId);
          if (entry !== undefined) {
            entry.gpu = {
              ...gpuRecord,
              usage: usage ?? { samples: 0, cards: gpuRecord.cards, shared: gpuRecord.mode === "shared" }
            };
          }
        }
        appendJob(remoteApi.state, server.id, {
          job_id: settledId,
          remote_job_id: launched.remoteJobId,
          server_id: server.id,
          label,
          command,
          session: sessionId,
          state: "settled",
          result: result.status,
          detail: result.detail,
          rc: result.rc,
          ...(alerts.length === 0 ? {} : { alerts }),
          ...(result.metrics === undefined ? {} : { metrics: result.metrics }),
          ...(gpuRecord === undefined ? {} : { gpu: { ...gpuRecord, usage: usage ?? null } })
        });
        if (gpuRecord !== undefined) {
          // Even a job shorter than one sampling interval reports: no samples
          // is a fact, not a reason to stay silent.
          const reported = usage === undefined
            ? { samples: 0, cards: gpuRecord.cards, shared: gpuRecord.mode === "shared", vram_mb: gpuRecord.vram_mb }
            : { ...usage, vram_mb: gpuRecord.vram_mb };
          announceToSession(sessionId, gpuUsageNotice({
            label,
            status: result.status,
            detail: result.detail,
            usage: reported
          }));
        }
      }
    });
    if (mirrored.ok !== true) {
      void remoteApi.runner.callRaw(server, { op: "job.cancel", job_id: launched.remoteJobId }, { secret: auth.secret }).catch(() => undefined);
      return { ok: false, code: mirrored.code, message: mirrored.message };
    }
    mirroredJobId = mirrored.jobId;
    rowSessions.set(mirrored.jobId, {
      sessionId,
      serverId: server.id,
      label,
      command,
      startedAt: Date.now(),
      remoteJobId: launched.remoteJobId,
      mode: "detach",
      ...(provenance === undefined ? {} : { provenance }),
      ...(gpuRecord === undefined ? {} : { gpu: gpuRecord }),
      alerts
    });
    try {
      appendJob(remoteApi.state, server.id, {
        job_id: mirrored.jobId,
        remote_job_id: launched.remoteJobId,
        pid: launched.pid,
        server: server.id,
        server_id: server.id,
        label,
        command,
        cwd: chosenCwd ?? null,
        session: sessionId,
        created: new Date().toISOString(),
        state: "started",
        ...(provenance === undefined ? {} : { provenance }),
        ...(gpuRecord === undefined ? {} : { gpu: gpuRecord })
      });
    } catch { /* the ledger is not the launch path */ }
    return {
      ok: true,
      job_id: mirrored.jobId,
      remote_job_id: launched.remoteJobId,
      server_id: server.id,
      label,
      mode: "detach",
      pid: launched.pid,
      ...(gpuRecord === undefined ? {} : { gpu: gpuRecord })
    };
  }

  const gpuScheduler = new GpuScheduler({
    collectGpu,
    findServer,
    marginMb: Math.max(0, Number(config.gpuVramMarginMb ?? 1024)),
    pollMs: Math.max(5000, Number(config.gpuQueuePollSeconds ?? 15) * 1000),
    state: remoteApi.state,
    log: ctx.logger,
    start: async (record, cards) => {
      const server = findServer(record.serverId);
      if (server === undefined) return { ok: false, message: `未知服务器：${record.serverId}` };
      return startDetached({
        server,
        command: record.command,
        label: record.label,
        sessionId: record.sessionId,
        cwd: record.cwd,
        env: record.env,
        conda: record.conda,
        provenanceArgs: record.provenanceArgs,
        gpu: { ...record.gpu, cards }
      });
    },
    onStarted: (jobId, record, started) => {
      queuePlaceholders.dispatched(record.id, jobId);
      announceToSession(record.sessionId, gpuStartedNotice({
        label: record.label,
        jobId,
        cards: started?.gpu?.cards
      }));
    },
    // Legacy local-placement queue: show a "GPU 排队" row in the native task
    // panel while the request waits. (Broker-backed submissions already have a
    // coordinator row whose progress carries queue position/reason, so they
    // need no separate placeholder.)
    onQueued: (_serverId, record, info) => {
      queuePlaceholders.open({
        sessionId: record.sessionId,
        record,
        position: info.position,
        reason: info.reason
      });
    }
  });

  // Requests queued before a restart are still valid; restore them once.
  try {
    const restoredQueues = gpuScheduler.restoreAll();
    if (restoredQueues > 0) ctx.logger.info(`ssh: restored ${restoredQueues} queued GPU job(s) from disk`);
    // Reservations for jobs that were running when DSH stopped come from the
    // ledger too: the queue must not think those cards (or that budget) is free.
    let restoredRunning = 0;
    for (const serverId of serversWithJobs(remoteApi.state)) {
      // `cancel-observed` is an audit row written at teardown; the job itself is
      // still running remotely, so it must count as a reservation candidate.
      const running = readServerJobs(remoteApi.state, serverId)
        .filter((record) => record.gpu !== undefined
          && (record.state === "started" || record.state === "running-observed" || record.state === "cancel-observed"));
      restoredRunning += gpuScheduler.restoreRunning(serverId, running);
    }
    if (restoredRunning > 0) ctx.logger.info(`ssh: restored ${restoredRunning} running GPU reservation(s) from the ledger`);
  } catch (error) {
    ctx.logger.warn(`ssh: restoring the GPU state failed: ${error?.message ?? error}`);
  }

  // Queued requests get a placeholder row in the native job panel; it settles
  // as soon as the request is dispatched or explicitly cancelled.
  const queuePlaceholders = new QueuePlaceholders({
    getJobs: () => (typeof ctx.get === "function" ? ctx.get("jobs") : undefined),
    onCancel: (queueId) => gpuScheduler.cancelById(queueId),
    log: ctx.logger
  });

  const gpuPollMs = Math.max(5000, Number(config.gpuQueuePollSeconds ?? 15) * 1000);
  if (typeof ctx.timer?.interval === "function") {
    const gpuTimer = ctx.timer.interval(() => {
      if (gpuScheduler.hasWork()) void gpuScheduler.tick();
    }, gpuPollMs);
    ctx.effect?.(() => () => {
      try { clearInterval(gpuTimer); } catch { /* already gone */ }
    });
  }

  /* ---------------- restart reconciliation (detached jobs) --------------- */

  /**
   * The remote jobs outlive DSH; the registry does not. One pass re-reads the
   * durable ledger, settles what finished while DSH was down, and re-attaches
   * mirrors for jobs whose owning session is live again. Scheduled, not awaited:
   * plugin startup must not block on SSH.
   */
  let reconciling;
  let reconciledAt = 0;
  let reconcilingSubmissions;
  /**
   * Re-adopt submissions that were live when DSH stopped. The ledger keeps the
   * task ids; the broker keeps the truth. One pass either re-attaches a single
   * coordinator or, when every member already finished, records the settlement
   * once and leaves it for the offline notice path.
   */
  const reconcileSubmissionsOnce = () => {
    if (reconcilingSubmissions !== undefined) return reconcilingSubmissions;
    reconcilingSubmissions = (async () => {
      const jobs = typeof ctx.get === "function" ? ctx.get("jobs") : undefined;
      const agents = typeof ctx.get === "function" ? ctx.get("agents") : undefined;
      if (jobs === undefined || typeof jobs.start !== "function") return;
      const touchedSessions = new Set();
      for (const serverId of serversWithJobs(remoteApi.state)) {
        const server = findServer(serverId);
        if (server === undefined) continue;
        for (const record of readServerJobs(remoteApi.state, serverId)) {
          if (!Array.isArray(record.task_ids) || record.task_ids.length === 0) continue;
          if (record.state === "settled") continue;
          if (typeof record.session !== "string") continue;
          const native = reconciledSubmissions.get(record.job_id);
          if (native !== undefined && rowSessions.has(native)) continue;
          const auth = await resolveSecret(server);
          if (auth.error !== undefined) continue;
          const listed = await broker.call(server, "queue.list", { limit: 500 }, { secret: auth.secret, timeoutMs: 30000 });
          if (listed.ok !== true) continue;
          const byId = new Map((listed.result?.tasks ?? []).map((row) => [row.task_id, row]));
          const tasks = record.task_ids.map((taskId) => byId.get(taskId)).filter((row) => row !== undefined);
          if (tasks.length === 0) continue;
          const allTerminal = tasks.length === record.task_ids.length
            && tasks.every((row) => ["succeeded", "failed", "cancelled"].includes(String(row.state)));
          if (allTerminal) {
            const outcome = summarizeTasks(tasks);
            appendJob(remoteApi.state, serverId, {
              job_id: record.job_id,
              task_ids: record.task_ids,
              batch_id: record.batch_id ?? null,
              server_id: serverId,
              label: record.label,
              session: record.session,
              state: "settled",
              result: outcome.status,
              detail: `重启对账：${outcome.detail}`,
              tasks,
              rc: tasks[0]?.rc ?? null,
              notify_pending: true,
              recovered: true
            });
            touchedSessions.add(record.session);
            continue;
          }
          // A closed session cannot adopt a coordinator; the record stays
          // "started"/"detached" and a later pass (when it reopens) adopts it.
          if (agents?.get?.(record.session) === undefined) continue;
          let coordinator;
          const started = startCoordinator({
            jobs,
            broker,
            server,
            secret: auth.secret,
            taskIds: record.task_ids,
            label: record.label ?? record.job_id,
            owner: record.session,
            batchId: record.batch_id,
            teardown: "detach",
            ownerIsLive: () => agents?.get?.(record.session) !== undefined,
            onCancelRequested: () => {
              if (coordinator !== undefined) releaseJobSlot(coordinator.jobId);
            },
            onSettle: ({ status, detail, tasks: settledTasks, teardown }) => {
              appendJob(remoteApi.state, serverId, {
                job_id: record.job_id,
                task_ids: record.task_ids,
                batch_id: record.batch_id ?? null,
                server_id: serverId,
                label: record.label,
                session: record.session,
                state: teardown === true ? "detached" : "settled",
                result: teardown === true ? undefined : status,
                detail: `重启对账：${detail}`,
                tasks: settledTasks ?? [],
                rc: (settledTasks ?? [])[0]?.rc ?? null,
                notify_pending: teardown === true ? false : agents?.get?.(record.session) === undefined,
                recovered: true
              });
              if (coordinator !== undefined) rowSessions.delete(coordinator.jobId);
            }
          });
          if (started.ok !== true) continue;
          coordinator = started;
          reconciledSubmissions.set(record.job_id, started.jobId);
          rowSessions.set(started.jobId, {
            sessionId: record.session,
            serverId,
            label: record.label ?? record.job_id,
            command: record.command ?? "",
            startedAt: Date.parse(record.created ?? "") || Date.now(),
            taskIds: record.task_ids,
            batchId: record.batch_id ?? null,
            mode: "detach"
          });
        }
      }
      for (const sessionId of touchedSessions) {
        const agent = agents?.get?.(sessionId);
        if (agent === undefined) continue;
        try {
          deliverPendingJobNotices({
            state: remoteApi.state,
            sessionId,
            agent,
            log: ctx.logger
          });
        } catch (error) {
          ctx.logger.warn(`ssh: submission notice failed: ${error?.message ?? error}`);
        }
      }
    })().catch((error) => {
      ctx.logger.warn(`ssh: submission reconcile failed: ${error?.message ?? error}`);
    }).finally(() => {
      reconcilingSubmissions = undefined;
    });
    return reconcilingSubmissions;
  };

  /**
   * @param {object} [options]
   * @param {boolean} [options.force] bypass the 5s coalescing window. Session
   *   adoption uses this: a session opened within 5s of the startup pass must
   *   still re-attach its own running jobs instead of silently waiting for an
   *   unrelated later trigger.
   */
  const reconcileJobs = (options = {}) => {
    if (reconciling !== undefined) return reconciling;
    // Agent creation is a frequent event (subagents included); one pass per
    // few seconds is enough and keeps SSH chatter bounded. `force` is the
    // explicit exception for a freshly created session that owns records.
    if (options.force !== true && Date.now() - reconciledAt < 5000) return Promise.resolve(undefined);
    reconciledAt = Date.now();
    reconciling = reconcileRemoteJobs({
      state: remoteApi.state,
      runner: remoteApi.runner,
      findServer,
      resolveSecret,
      jobs: typeof ctx.get === "function" ? ctx.get("jobs") : undefined,
      agents: typeof ctx.get === "function" ? ctx.get("agents") : undefined,
      // Release the scheduler reservation when reconcile settles a GPU job, and
      // re-attach it when a running GPU job gets its mirror back.
      gpuRelease: (jobId) => gpuScheduler.noteSettled(jobId)?.usage,
      gpuAttach: (jobId, record, serverId) => {
        if (record?.gpu === undefined) return;
        gpuScheduler.attach(jobId, serverId, {
          mode: record.gpu.mode ?? "shared",
          cards: record.gpu.cards ?? [],
          vram_mb: record.gpu.vram_mb ?? 0,
          label: record.label,
          sessionId: record.session
        });
      },
      rowSessions,
      pollMs: Math.max(1000, Math.min(10000, Number(config.pollIntervalSeconds ?? 15) * 1000)),
      log: ctx.logger
    }).catch((error) => {
      ctx.logger.warn(`ssh: job reconcile failed: ${error?.message ?? error}`);
      return undefined;
    }).then(() => reconcileSubmissionsOnce()).catch((error) => {
      ctx.logger.warn(`ssh: submission reconcile failed: ${error?.message ?? error}`);
      return undefined;
    }).finally(() => {
      reconciling = undefined;
    });
    return reconciling;
  };

  if (typeof ctx.timer?.timeout === "function") {
    ctx.timer.timeout(() => { void reconcileJobs(); }, 800);
  }
  ctx.effect?.(() => {
    let off;
    try {
      off = ctx.on?.("agent/created", (payload) => {
        // A session that opens after the pass which settled its jobs still gets
        // the result: deliver whatever is pending for this exact agent now.
        const agent = payload?.agent
          ?? (typeof payload?.inject === "function" ? payload : undefined);
        if (agent !== undefined) {
          try {
            deliverPendingJobNotices({
              state: remoteApi.state,
              sessionId: agent.id,
              agent,
              log: ctx.logger
            });
          } catch (error) {
            ctx.logger.warn(`ssh: offline notice failed: ${error?.message ?? error}`);
          }
          try {
            announcePendingDrafts({
              state: remoteApi.state,
              sessionId: agent.id,
              agent,
              log: ctx.logger,
              announced: announcedDrafts
            });
          } catch (error) {
            ctx.logger.warn(`ssh: draft reminder failed: ${error?.message ?? error}`);
          }
        }
        // Listeners are awaited by agent creation: only schedule here. Forced:
        // this session just became live and may own running jobs recorded in
        // the ledger (including the window right after startup reconcile).
        ctx.timer?.timeout?.(() => { void reconcileJobs({ force: true }); }, 0);
      });
    } catch { /* no event bus in this composition */ }
    return () => {
      try { off?.(); } catch { /* already disposed */ }
    };
  });

  /* ---------------- tools ------------------------------------------------ */

  ctx.tools.register(defineTool({
    name: "ssh_hosts",
    description: "列出本插件配置的所有 SSH GPU 服务器（id / 名称 / 地址 / 认证方式 / 凭据是否就绪）。不含任何密钥。",
    parameters: {},
    output: { schema: RESULT_SCHEMA, render: renderValue },
    async execute() {
      const all = serversNow();
      const rows = [];
      for (const server of all) {
        let credential;
        if (server.auth === "password" && server.credentialRef.length > 0) {
          try {
            const info = await ctx.credentials.describe(server.credentialRef);
            credential = { ref: server.credentialRef, configured: info?.configured === true, source: info?.source };
          } catch {
            credential = { ref: server.credentialRef, configured: false, source: "unavailable" };
          }
        }
        rows.push({
          id: server.id,
          name: server.name,
          host: server.host,
          port: server.port,
          user: server.user,
          auth: server.auth,
          // The route is part of the identity of the connection: with the
          // default ssh-config the path may still be a relay the profile does
          // not name, which the caller has to be able to see.
          route: server.route,
          ...(routeTarget(server).length === 0 ? {} : { route_target: routeTarget(server) }),
          ...(credential === undefined ? {} : { credential }),
          has_notes: server.notes.trim().length > 0,
          custom_gpu_command: server.gpuCommand.length > 0
        });
      }
      return { ok: true, count: rows.length, servers: rows };
    },
    presentCall: () => presentCall("列出 SSH 服务器", "read")
  }));

  ctx.tools.register(defineTool({
    name: "ssh_gpu",
    description: "查看服务器显卡占用情况：总卡数 / 忙闲 / 显存 / 利用率 / 温度，并列出每张卡上的计算进程（谁的进程、占多少显存）。不传 server 时并发查询全部已配置服务器。默认走内置 nvidia-smi 批量查询，可用服务器的 gpuCommand 覆盖。",
    parameters: {
      server: { type: "string", description: "服务器 id；留空＝查询全部服务器。" },
      fresh: { type: "boolean", description: "true＝绕过缓存立即查询（默认用 30 秒缓存）。" }
    },
    output: { schema: RESULT_SCHEMA, render: renderValue },
    async execute(args) {
      const fresh = args.fresh === true;
      if (args.server === undefined || String(args.server).trim().length === 0) {
        const results = await collectAll({ fresh });
        if (results.length === 0) return serverMiss("");
        return { ok: true, scope: "all", servers: results };
      }
      const server = findServer(args.server);
      if (server === undefined) return serverMiss(args.server);
      const value = await collectGpu(server, { fresh });
      return { ok: true, scope: "one", ...value };
    },
    presentCall: (args) => presentCall("查看显卡占用", "read", args.server ?? "全部服务器")
  }));

  ctx.tools.register(defineTool({
    name: "ssh_check",
    description: "连通性探活：SSH 登录一台服务器并返回主机名、系统、负载、内存、以及 nvidia-smi 是否可用；同时用 ssh -G 报告本次实际生效的路由（是否还有 ~/.ssh/config 里的跳板/代理在中间）。配置完服务器后先用它验证。",
    parameters: { ...SERVER_ID_PARAM },
    output: { schema: RESULT_SCHEMA, render: renderValue },
    async execute(args) {
      const server = findServer(args.server);
      if (server === undefined) return serverMiss(args.server);
      // Read the effective route first: it costs one local `ssh -G` (no dial)
      // and turns "connection closed" into a named path.
      const effective = await effectiveRoute(ctx, server);
      const routing = {
        route: server.route,
        ...(routeTarget(server).length === 0 ? {} : { route_target: routeTarget(server) }),
        ...(effective.ok === true
          ? { effective_proxy_command: effective.proxy_command, effective_proxy_jump: effective.proxy_jump }
          : { effective_error: effective.message })
      };
      const program = [
        "echo \"host=$(hostname 2>/dev/null)\"",
        "echo \"user=$(whoami 2>/dev/null)\"",
        "echo \"uname=$(uname -sr 2>/dev/null)\"",
        "echo \"uptime=$(uptime 2>/dev/null | tr -s ' ')\"",
        "if [ -r /proc/meminfo ]; then echo \"mem=$(awk '/MemTotal|MemAvailable/{printf \\\"%s %s kB; \\\", $1, $2}' /proc/meminfo)\"; fi",
        "if command -v nvidia-smi >/dev/null 2>&1; then echo \"nvidia_smi=$(nvidia-smi --query-gpu=index --format=csv,noheader 2>/dev/null | wc -l) gpus\"; else echo \"nvidia_smi=absent\"; fi",
        "exit 0"
      ].join("\n") + "\n";
      const run = await exec(server, program, { timeoutMs: Math.max(server.timeoutMs, 20000) });
      if (run.ok !== true) {
        return { ok: false, server_id: server.id, host: `${server.user}@${server.host}:${server.port}`, code: run.code, message: run.message, routing };
      }
      const facts = {};
      for (const line of run.stdout.split("\n")) {
        const eq = line.indexOf("=");
        if (eq > 0) facts[line.slice(0, eq)] = line.slice(eq + 1).trim();
      }
      return { ok: true, server_id: server.id, server_name: server.name, reachable: true, routing, facts, duration_ms: run.durationMs };
    },
    presentCall: (args) => presentCall("探活服务器", "read", args.server)
  }));

  ctx.tools.register(defineTool({
    name: "ssh_notes",
    description: "读取某台服务器的使用说明（配置里每台服务器独有的 notes：登录方式、队列/分区约定、数据盘路径、注意事项等）。在操作该服务器前先读它。",
    parameters: { ...SERVER_ID_PARAM },
    output: { schema: RESULT_SCHEMA, render: renderValue },
    async execute(args) {
      const server = findServer(args.server);
      if (server === undefined) return serverMiss(args.server);
      const notes = server.notes.trim();
      return {
        ok: true,
        server_id: server.id,
        server_name: server.name,
        host: `${server.user}@${server.host}:${server.port}`,
        has_notes: notes.length > 0,
        notes: notes.length > 0 ? notes : "（该服务器尚未填写使用说明。请在设置页为它补充：登录方式、分区/队列约定、数据盘路径、注意事项。）"
      };
    },
    presentCall: (args) => presentCall("读取服务器说明", "read", args.server)
  }));

  ctx.tools.register(defineTool({
    name: "ssh_run",
    description: "在一台服务器上执行**短** shell 命令并返回输出（查询、改文件、短命令、几十秒内的快速验证，包括 GPU 短任务）。状态在会话内保持：cd、export、shell 函数、conda 环境都留在同一台持久远程 shell 里。训练/评测/批量推理等长任务请用 ssh_exec_bg（单条）或 ssh_batch（批量）；本工具不做拦截，只按任务长短选择。",
    parameters: {
      ...SERVER_ID_PARAM,
      command: { type: "string", required: true, description: "要执行的 shell 命令（可多行、可用管道/&&/重定向）。" },
      cwd: { type: "string", description: "先切换到该目录再执行（等价于先 cd；切换会保持到后续调用）。" },
      env: { type: "object", additionalProperties: true, description: "可选：本次执行额外导出的环境变量（如 CUDA_VISIBLE_DEVICES）。" },
      conda: { type: "string", description: "可选：先 conda activate 这个环境再执行（远端需已初始化 conda）。" },
      timeout_seconds: { type: "number", description: "超时秒数；默认用插件配置的 commandTimeoutMs。超时会重建 shell（状态丢失）。" },
      fresh: { type: "boolean", description: "true＝一次性执行：开新 shell、跑完丢弃，不保留也不使用已有状态。" }
    },
    output: { schema: RESULT_SCHEMA, render: renderValue },
    async execute(args, exec_) {
      const server = findServer(args.server);
      if (server === undefined) return serverMiss(args.server);
      const command = String(args.command ?? "");
      if (command.trim().length === 0) return err("invalid_rule", "command 不能为空。");
      const timeoutMs = args.timeout_seconds === undefined
        ? server.timeoutMs
        : Math.min(900000, Math.max(1000, Number(args.timeout_seconds) * 1000));
      const sessionId = exec_?.agent?.session?.id;
      const fresh = args.fresh === true || sessionId === undefined;
      // Explicit execution context: environment and conda activation are
      // assembled per call rather than inherited from a previous shell.
      const envPairs = args.env !== undefined && args.env !== null && typeof args.env === "object"
        ? Object.entries(args.env)
        : [];
      for (const [key] of envPairs) {
        if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(key)) return err("invalid_rule", `env 变量名不合法：${key}`);
      }
      const conda = String(args.conda ?? "").trim();
      const prelude = [];
      if (conda.length > 0) prelude.push(`if ! conda activate ${shQuote(conda)} 2>/dev/null; then echo __DSH_CONDA_FAILED__; exit 97; fi`);
      for (const [key, value] of envPairs) prelude.push(`export ${key}=${shQuote(String(value))}`);
      const body = prelude.length === 0 ? command : `${prelude.join("\n")}\n${command}`;
      // A `cwd` is a `cd` that the caller wants to persist: run it in the same
      // shell so the following command (and later calls) see it.
      const program = typeof args.cwd === "string" && args.cwd.trim().length > 0
        ? `cd ${shQuote(args.cwd.trim())} && {\n${body}\n}`
        : body;
      const needsLoginShell = conda.length > 0 || envPairs.length > 0;

      if (fresh === true) {
        // One-shot: stateless by design (a check with side effects, a clean
        // environment, or no session identity available). A login shell is
        // required when conda activation is requested: `sh -s` never sources
        // the profile that defines `conda`.
        const run = await exec(server, `${program}\n`, {
          timeoutMs,
          ...(needsLoginShell ? { remoteCommand: "bash -l" } : {})
        });
        if (run.ok !== true) {
          return { ok: false, server_id: server.id, code: run.code, message: run.message, stdout: run.stdout, stderr: run.stderr };
        }
        if (run.stdout.includes("__DSH_CONDA_FAILED__")) {
          return err("conda_failed", `无法激活 conda 环境 ${JSON.stringify(conda)}：远端 conda 未初始化或环境不存在。`);
        }
        return {
          ok: true,
          server_id: server.id,
          server_name: server.name,
          persistent: false,
          exit_code: run.exitCode,
          stdout: run.stdout,
          stderr: run.stderr,
          duration_ms: run.durationMs,
          truncated: run.truncated
        };
      }

      try {
        const run = await shells.run(sessionId, server, program, { timeoutMs });
        if ((run.output ?? "").includes("__DSH_CONDA_FAILED__")) {
          return err("conda_failed", `无法激活 conda 环境 ${JSON.stringify(conda)}：远端 conda 未初始化或环境不存在。`);
        }
        const cap = server.maxOutputBytes;
        const raw = run.output ?? "";
        return {
          ok: true,
          server_id: server.id,
          server_name: server.name,
          persistent: true,
          ...(run.exitCode === undefined ? {} : { exit_code: run.exitCode }),
          // One stream, in the order a terminal would show it. `stderr` is
          // therefore absent here rather than empty: it is not swallowed, it
          // is interleaved into `stdout`.
          streams_merged: true,
          stdout: raw.length > cap ? raw.slice(0, cap) : raw,
          truncated: raw.length > cap,
          ...(run.cwd === undefined ? {} : { cwd: run.cwd }),
          duration_ms: run.durationMs,
          shell: run.shell,
          ...(run.startup_output === undefined ? {} : { startup_output: run.startup_output })
        };
      } catch (error) {
        const code = error?.code ?? "shell_error";
        return {
          ok: false,
          server_id: server.id,
          code,
          message: String(error?.message ?? error),
          ...(code === "timeout" || code === "shell_died"
            ? { hint: "shell 已被重建；下一次调用是干净的 shell（cd/export 状态丢失）。" }
            : {})
        };
      }
    },
    presentCall: (args) => presentCall("在服务器执行命令", "other", args.command)
  }));

  ctx.tools.register(defineTool({
    name: "ssh_session",
    description: "查看或重置远程持久 shell：action=status 显示每个 (会话, 服务器) 的 shell 是否存活、当前状态与闲置时长；action=reset 关闭 shell（下一次 ssh_run 会新建，cd/export 状态清空）。不传 server 时针对全部服务器。",
    parameters: {
      server: { type: "string", description: "服务器 id；留空＝全部服务器。" },
      action: { type: "string", description: "status（默认）或 reset。" }
    },
    output: { schema: RESULT_SCHEMA, render: renderValue },
    async execute(args, exec_) {
      const sessionId = exec_?.agent?.session?.id;
      const action = String(args.action ?? "status").trim().toLowerCase();
      if (action !== "status" && action !== "reset") return err("invalid_rule", "action 只能是 status 或 reset。");
      const all = serversNow();
      if (all.length === 0) return serverMiss("");
      const targets = args.server === undefined || String(args.server).trim().length === 0
        ? all
        : [findServer(args.server)].filter((s) => s !== undefined);
      if (targets.length === 0) return serverMiss(args.server);
      const rows = [];
      for (const server of targets) {
        if (action === "reset") {
          const closed = await shells.close(sessionId, server.id);
          rows.push({ server_id: server.id, closed, note: closed ? "已关闭；下一次 ssh_run 新建。" : "本来就没有活的 shell。" });
        } else {
          rows.push(await shells.status(sessionId, server.id));
        }
      }
      return { ok: true, action, session_scoped: sessionId !== undefined, live_shells: shells.size, shells: rows };
    },
    presentCall: (args) => presentCall("远程 shell 状态", "read", args.server ?? "全部")
  }));

  ctx.tools.register(defineTool({
    name: "ssh_file_read",
    description: "读取服务器上的文本文件（按行分页，返回带行号的内容，与本地读文件一致的用法）。文件很大时用 offset/limit 分页。",
    parameters: {
      ...SERVER_ID_PARAM,
      path: { type: "string", required: true, description: "服务器上的绝对或相对路径。" },
      offset: { type: "number", description: "起始行号（从 1 开始），默认 1。" },
      limit: { type: "number", description: "最多读取多少行，默认 500。" }
    },
    output: { schema: RESULT_SCHEMA, render: renderValue },
    async execute(args, exec_) {
      const server = findServer(args.server);
      if (server === undefined) return serverMiss(args.server);
      const path = String(args.path ?? "").trim();
      if (path.length === 0) return err("invalid_rule", "path 不能为空。");
      const offset = Math.max(1, Math.floor(Number(args.offset ?? 1)) || 1);
      const limit = Math.min(5000, Math.max(1, Math.floor(Number(args.limit ?? 500)) || 500));
      const p = shQuote(path);
      const command = [
        `if [ ! -e ${p} ]; then echo __DSH_MISSING__; elif [ -d ${p} ]; then echo __DSH_ISDIR__; else`,
        `  echo "__DSH_TOTAL__$(wc -l < ${p} | tr -d ' ')"`,
        `  echo "__DSH_BYTES__$(wc -c < ${p} | tr -d ' ')"`,
        `  sed -n '${offset},${offset + limit - 1}p' ${p} | cat -n`,
        `fi`
      ].join("\n");
      const sessionId = exec_?.agent?.session?.id;
      let output;
      try {
        output = sessionId === undefined
          ? (await exec(server, `${command}\n`, { timeoutMs: server.timeoutMs })).stdout
          : (await shells.run(sessionId, server, command, { timeoutMs: server.timeoutMs })).output;
      } catch (error) {
        return { ok: false, server_id: server.id, code: error?.code ?? "read_failed", message: String(error?.message ?? error) };
      }
      if (output.includes("__DSH_MISSING__")) return err("not_found", `文件不存在：${path}`);
      if (output.includes("__DSH_ISDIR__")) return err("is_directory", `${path} 是目录，用 ssh_run "ls -la ${path}" 或 find。`);
      const total = Number(/__DSH_TOTAL__(\d+)/.exec(output)?.[1] ?? NaN);
      const bytes = Number(/__DSH_BYTES__(\d+)/.exec(output)?.[1] ?? NaN);
      // Strip the two header probe lines; keep the numbered body.
      const body = output.split("\n").filter((line) => !line.startsWith("__DSH_TOTAL__") && !line.startsWith("__DSH_BYTES__")).join("\n");
      // `cat -n` numbers from 1 per page; rebase to the real line numbers.
      const renumbered = body.replace(/^(\s*)(\d+)\t/gm, (_, pad, n) => `${pad}${Number(n) + offset - 1}\t`);
      return {
        ok: true,
        server_id: server.id,
        path,
        content: renumbered.replace(/\n+$/, ""),
        offset,
        limit,
        ...(Number.isFinite(total) ? { total_lines: total } : {}),
        ...(Number.isFinite(bytes) ? { bytes } : {})
      };
    },
    presentCall: (args) => presentCall("读取服务器文件", "read", args.path)
  }));

  ctx.tools.register(defineTool({
    name: "ssh_file_write",
    description: "把内容写到服务器上的文件（覆盖或追加）。内容经 base64 传输，因此不需要任何转义，也不会出现在远程 argv 里。写完会回读字节数确认。",
    parameters: {
      ...SERVER_ID_PARAM,
      path: { type: "string", required: true, description: "服务器上的目标路径。" },
      content: { type: "string", required: true, description: "要写入的完整文本。" },
      append: { type: "boolean", description: "true＝追加到文件末尾；默认覆盖。" }
    },
    output: { schema: RESULT_SCHEMA, render: renderValue },
    async execute(args, exec_) {
      const server = findServer(args.server);
      if (server === undefined) return serverMiss(args.server);
      const path = String(args.path ?? "").trim();
      if (path.length === 0) return err("invalid_rule", "path 不能为空。");
      const content = String(args.content ?? "");
      const bytes = Buffer.byteLength(content, "utf8");
      const hardCap = 8 * 1024 * 1024;
      if (bytes > hardCap) return err("too_large", `内容 ${bytes} 字节，超过单次写入上限 ${hardCap}。请分块写入。`);
      const b64 = Buffer.from(content, "utf8").toString("base64");
      const p = shQuote(path);
      const redirect = args.append === true ? ">>" : ">";
      const command = [
        `if [ -d ${p} ]; then echo __DSH_ISDIR__; else`,
        `  printf '%s' ${shQuote(b64)} | base64 -d ${redirect} ${p}`,
        `  echo "__DSH_BYTES__$(wc -c < ${p} | tr -d ' ')"`,
        `fi`
      ].join("\n");
      const sessionId = exec_?.agent?.session?.id;
      let output;
      try {
        output = sessionId === undefined
          ? (await exec(server, `${command}\n`, { timeoutMs: server.timeoutMs })).stdout
          : (await shells.run(sessionId, server, command, { timeoutMs: server.timeoutMs })).output;
      } catch (error) {
        return { ok: false, server_id: server.id, code: error?.code ?? "write_failed", message: String(error?.message ?? error) };
      }
      if (output.includes("__DSH_ISDIR__")) return err("is_directory", `${path} 是目录，不能写。`);
      const written = Number(/__DSH_BYTES__(\d+)/.exec(output)?.[1] ?? NaN);
      return {
        ok: true,
        server_id: server.id,
        path,
        append: args.append === true,
        bytes_sent: bytes,
        ...(Number.isFinite(written) ? { bytes_on_server: written } : {})
      };
    },
    presentCall: (args) => presentCall("写入服务器文件", "other", args.path)
  }));

  ctx.tools.register(defineTool({
    name: "ssh_exec_bg",
    description: "向服务器提交一条长任务（训练/评测）并立即返回：**提交后结束本回合**，完成时由原生后台任务通知唤醒。GPU 任务按「是否允许共享显卡 + 卡数上限 + 排除卡」排队与分配；**gpu 省略即非 GPU 长任务：直接启动、不占 GPU、不排队**。返回 job_id（协调任务）、task_id 与 phase。输出用 ssh_job_log 读，状态用 ssh_job_status，取消用 ssh_job_kill。",
    parameters: {
      ...SERVER_ID_PARAM,
      command: { type: "string", required: true, description: "要执行的远程命令。" },
      label: { type: "string", description: "可读标签，显示在任务管理面板里。" },
      mode: { type: "string", description: "detach（默认，会话结束/DSH 退出都不杀远端任务）或 attach（会话结束时尽力取消远端任务）。" },
      cwd: { type: "string", description: "作业工作目录；缺省用已绑定工作区根，否则远端 home。" },
      env: { type: "object", additionalProperties: true, description: "可选：作业环境变量。" },
      conda: { type: "string", description: "可选：作业前 conda activate 的环境名。" },
      provenance: { type: "boolean", description: "默认 true：在绑定工作区内捕获 git HEAD/脏树哈希/checkpoint/config 哈希并写进作业记录。" },
      seed: { type: "number", description: "可选：随机种子，写进作业 provenance。" },
      config_path: { type: "string", description: "可选：配置文件路径（工作区内），捕获 sha256。" },
      gpu: {
        type: "object",
        additionalProperties: false,
        description: "可选：GPU 请求。shared 表示可与他人的进程共卡（必须给 vram_mb）；exclusive 表示整卡空出才启动。count 是卡数。不传 cards 即自动分配；传 cards 是硬限定（只在这些卡里放，放不下就排队或失败，不会自动回退到其他卡）。",
        properties: {
          mode: { type: "string", description: "shared 或 exclusive。" },
          count: { type: "number", description: "卡数，默认 1。" },
          vram_mb: { type: "number", description: "预计显存（MB）；shared 必填。" },
          cards: { type: "array", items: { type: "number" }, description: "可选：硬限定的卡 index 列表。不传则由服务器按策略自动分配；传了但卡不可用会排队或 fatal，不会换卡。" },
          placement: { type: "string", description: "可选：只对本任务覆盖【无可用空卡时】的共享选卡策略（空卡永远第一优先级且受 maxGpus 上限）：own_first（先复用本机已持有的卡，受每卡共享上限约束）/ busy_first（优先占他人程序已在使用的卡）/ spread（尽量分散到负载最低的卡）。缺省用服务器策略。" }
        }
      }
    },
    output: { schema: RESULT_SCHEMA, render: renderValue },
    async execute(args, exec_) {
      const server = findServer(args.server);
      if (server === undefined) return serverMiss(args.server);
      const command = String(args.command ?? "").trim();
      if (command.length === 0) return err("invalid_rule", "command 不能为空。");
      const agent = exec_?.agent;
      if (agent === undefined) return err("no_session", "ssh_exec_bg 需要发起会话。");

      const gpu = gpuFromTool(args.gpu);
      if (gpu?.error !== undefined) return err("invalid_rule", gpu.error);

      const sessionId = agent.session.id;
      const maxJobs = config.maxBackgroundJobsPerSession ?? 8;
      if (countLiveRemoteJobs(sessionId) >= maxJobs) {
        return jobLimitError(sessionId, maxJobs);
      }

      const auth = await resolveSecret(server);
      if (auth.error !== undefined) return auth.error;

      const jobs = typeof ctx.get === "function" ? ctx.get("jobs") : undefined;
      if (jobs === undefined || typeof jobs.start !== "function") {
        return err("jobs_unavailable", "本会话没有 job 控制器，无法桥接后台任务：请改用 ssh_run（前台执行，有超时）。");
      }

      const ensuredRunner = await remoteApi.runner.ensure(server, { secret: auth.secret });
      if (ensuredRunner.ok !== true) return err(ensuredRunner.code ?? "runner_unavailable", ensuredRunner.message);
      const ensuredBroker = await broker.ensure(server, { secret: auth.secret });
      if (ensuredBroker.ok !== true) {
        // Degraded path: without a broker there is no queue, but a plain
        // detached task can still run. GPU placement must not be guessed.
        if (gpu !== undefined) {
          return err("broker_unavailable", `服务器队列不可用（${ensuredBroker.message}），无法做 GPU 排队与分配；先修好 broker 或去掉 gpu。`);
        }
        return legacyDetached({ args, server, auth, agent, command });
      }
      await ensureServerPolicy(server);

      const label = String(args.label ?? "").trim() || `${server.id}: ${command.split("\n")[0].slice(0, 60)}`;
      const mode = args.mode === "attach" ? "attach" : "detach";
      const taskId = newOpId("t");
      const wantedCwd = typeof args.cwd === "string" && args.cwd.trim().length > 0 ? args.cwd.trim() : undefined;
      const provenance = await captureProvenance({
        server,
        auth,
        agent,
        cwd: wantedCwd,
        configPath: args.config_path,
        seed: args.seed,
        enabled: args.provenance !== false
      });
      const spec = taskSpec({
        taskId,
        command,
        cwd: wantedCwd,
        env: args.env,
        conda: args.conda,
        label,
        gpu,
        provenance,
        session: sessionId
      });
      const submitted = await broker.call(server, "queue.submit", spec, { secret: auth.secret, timeoutMs: 90000 });
      if (submitted.ok !== true) return err(submitted.code ?? "queue_submit_failed", submitted.message ?? "提交到服务器队列失败。");
      const task = resolveSubmittedTask(taskId, submitted.result);
      const taskIdAuthoritative = task.task_id;

      let coordinatorJobId;
      const started = startCoordinator({
        jobs,
        broker,
        server,
        secret: auth.secret,
        taskIds: [taskIdAuthoritative],
        label,
        owner: sessionId,
        teardown: mode === "attach" ? "cancel" : "detach",
        ownerIsLive: () => (typeof ctx.get === "function" ? ctx.get("agents")?.get?.(sessionId) : undefined) !== undefined,
        onCancelRequested: () => {
          if (coordinatorJobId !== undefined) releaseJobSlot(coordinatorJobId);
        },
        onSettle: ({ status, detail, tasks, teardown }) => {
          try {
            appendJob(remoteApi.state, server.id, {
              job_id: coordinatorJobId ?? taskIdAuthoritative,
              task_ids: [taskIdAuthoritative],
              server_id: server.id,
              label,
              command,
              session: sessionId,
              state: teardown === true ? "detached" : "settled",
              result: teardown === true ? undefined : status,
              detail,
              tasks: tasks ?? [],
              rc: (tasks ?? [])[0]?.rc ?? null,
              notify_pending: teardown === true
                ? false
                : !(typeof ctx.get === "function" && ctx.get("agents")?.get?.(sessionId) !== undefined)
            });
          } catch { /* the ledger is not the settle path */ }
          if (coordinatorJobId !== undefined) rowSessions.delete(coordinatorJobId);
        }
      });
      if (started.ok !== true) {
        // Only cancel a task this call created. A deduped result points at an
        // existing task owned by an earlier submission; killing it here would
        // destroy that work.
        if (task.deduped !== true) {
          void broker.call(server, "queue.cancel", { task_id: taskIdAuthoritative }, { secret: auth.secret, timeoutMs: 20000 }).catch(() => undefined);
        }
        return err(started.code ?? "job_start_failed", started.message);
      }
      coordinatorJobId = started.jobId;
      rowSessions.set(started.jobId, {
        sessionId,
        serverId: server.id,
        label,
        command,
        startedAt: Date.now(),
        taskIds: [taskIdAuthoritative],
        batchId: null,
        mode
      });
      try {
        appendJob(remoteApi.state, server.id, {
          job_id: started.jobId,
          task_ids: [taskIdAuthoritative],
          server_id: server.id,
          label,
          command,
          session: sessionId,
          state: "started",
          created: new Date().toISOString(),
          ...(provenance === undefined ? {} : { provenance })
        });
      } catch { /* the ledger is not the launch path */ }

      return {
        ok: true,
        job_id: started.jobId,
        task_id: taskIdAuthoritative,
        server_id: server.id,
        label,
        mode,
        phase: task.state ?? "queued",
        ...(task.deduped === true ? { deduped: true } : {}),
        ...(task.position === undefined || task.position === null ? {} : { position: task.position }),
        ...(task.reason === undefined || task.reason === null ? {} : { reason: task.reason }),
        ...(task.placement?.cards?.length ? { gpu: task.placement } : {}),
        note: task.deduped === true
          ? "该命令命中服务器去重窗口，已复用原任务的 task_id；若原任务已结束，协调任务会立即结算。"
          : "已提交。现在结束本回合即可：完成时会被原生任务通知唤醒；不要 wait_agent / job_output wait / 轮询。"
      };
    },
    presentCall: (args) => presentCall("提交远程任务", "other", args.label ?? args.command)
  }));

  ctx.tools.register(defineTool({
    name: "ssh_batch",
    description: "批量提交同一台服务器上的多条任务（训练/评测）：每个成员独立排队、按各自的 GPU 请求分配，**全部成员结束后只唤醒一次**。返回 batch_id、job_id（一个协调任务）与每个成员的 task_id。成员字段：command、label、cwd、env、conda、gpu、seed、config_path。on_failure=stop 时某成员失败会取消尚未启动的成员（默认 continue）。",
    parameters: {
      ...SERVER_ID_PARAM,
      label: { type: "string", description: "批次标签（显示在任务面板里）。" },
      mode: { type: "string", description: "detach（默认）或 attach（会话结束时尽力取消尚未结束的成员）。" },
      on_failure: { type: "string", description: "continue（默认）或 stop（有成员失败即取消尚未启动的成员）。" },
      cwd: { type: "string", description: "缺省工作目录，成员可各自覆盖。" },
      env: { type: "object", additionalProperties: true, description: "缺省环境变量，成员可各自覆盖。" },
      conda: { type: "string", description: "缺省 conda 环境，成员可各自覆盖。" },
      provenance: { type: "boolean", description: "默认 true：为批次捕获一次 git/config provenance。" },
      seed: { type: "number", description: "可选：写进批次 provenance。" },
      members: {
        type: "array",
        required: true,
        description: "成员列表（1–32 个）。",
        items: {
          type: "object",
          additionalProperties: false,
          properties: {
            command: { type: "string", required: true, description: "成员命令。" },
            label: { type: "string", description: "成员标签。" },
            cwd: { type: "string", description: "成员工作目录。" },
            env: { type: "object", additionalProperties: true, description: "成员环境变量。" },
            conda: { type: "string", description: "成员 conda 环境。" },
            gpu: {
              type: "object",
              additionalProperties: false,
              properties: {
                mode: { type: "string", description: "shared 或 exclusive。" },
                count: { type: "number", description: "卡数，默认 1。" },
                vram_mb: { type: "number", description: "预计显存（MB）；shared 必填。" },
                cards: { type: "array", items: { type: "number" }, description: "硬限定的卡 index 列表；不传自动分配。" },
                placement: { type: "string", description: "只对本成员覆盖【无可用空卡时】的选卡策略：own_first / busy_first / spread；空卡永远第一优先级。" }
              }
            },
            seed: { type: "number", description: "成员随机种子（写进 provenance）。" },
            config_path: { type: "string", description: "成员配置文件路径。" }
          }
        }
      }
    },
    output: { schema: RESULT_SCHEMA, render: renderValue },
    async execute(args, exec_) {
      const server = findServer(args.server);
      if (server === undefined) return serverMiss(args.server);
      const agent = exec_?.agent;
      if (agent === undefined) return err("no_session", "ssh_batch 需要发起会话。");
      const members = Array.isArray(args.members) ? args.members : [];
      if (members.length === 0) return err("invalid_rule", "members 不能为空。");
      if (members.length > 32) return err("invalid_rule", "一批最多 32 个成员。");

      const sessionId = agent.session.id;
      const maxJobs = config.maxBackgroundJobsPerSession ?? 8;
      if (countLiveRemoteJobs(sessionId) >= maxJobs) {
        return jobLimitError(sessionId, maxJobs);
      }

      const auth = await resolveSecret(server);
      if (auth.error !== undefined) return auth.error;
      const jobs = typeof ctx.get === "function" ? ctx.get("jobs") : undefined;
      if (jobs === undefined || typeof jobs.start !== "function") {
        return err("jobs_unavailable", "本会话没有 job 控制器，无法桥接后台任务。");
      }
      const ensuredRunner = await remoteApi.runner.ensure(server, { secret: auth.secret });
      if (ensuredRunner.ok !== true) return err(ensuredRunner.code ?? "runner_unavailable", ensuredRunner.message);
      const ensuredBroker = await broker.ensure(server, { secret: auth.secret });
      if (ensuredBroker.ok !== true) {
        return err("broker_unavailable", `服务器队列不可用（${ensuredBroker.message}）；批量提交需要排队与分配。`);
      }
      await ensureServerPolicy(server);

      const label = String(args.label ?? "").trim() || `${server.id}: batch`;
      const batchId = newOpId("bt");
      const mode = args.mode === "attach" ? "attach" : "detach";
      const onFailure = args.on_failure === "stop" ? "stop" : "continue";
      const provenance = await captureProvenance({
        server,
        auth,
        agent,
        cwd: typeof args.cwd === "string" ? args.cwd : undefined,
        configPath: undefined,
        seed: args.seed,
        enabled: args.provenance !== false
      });

      const tasks = [];
      for (const [index, member] of members.entries()) {
        const command = String(member?.command ?? "").trim();
        if (command.length === 0) return err("invalid_rule", `members[${index}].command 为空。`);
        const gpu = gpuFromTool(member?.gpu);
        if (gpu?.error !== undefined) return err("invalid_rule", `members[${index}]：${gpu.error}`);
        tasks.push(taskSpec({
          taskId: newOpId("t"),
          command,
          cwd: member?.cwd ?? args.cwd,
          env: member?.env ?? args.env,
          conda: member?.conda ?? args.conda,
          label: String(member?.label ?? "").trim() || `${label} · ${index + 1}`,
          gpu,
          provenance,
          batchId,
          session: sessionId
        }));
      }

      const submitted = await submitTasks({ broker, server, secret: auth.secret, tasks });
      if (submitted.ok !== true) return err(submitted.code ?? "queue_submit_failed", submitted.message);

      let coordinatorJobId;
      const started = startCoordinator({
        jobs,
        broker,
        server,
        secret: auth.secret,
        taskIds: submitted.tasks.map((row) => row.task_id),
        label,
        owner: sessionId,
        batchId,
        teardown: mode === "attach" ? "cancel" : "detach",
        onFailure,
        ownerIsLive: () => (typeof ctx.get === "function" ? ctx.get("agents")?.get?.(sessionId) : undefined) !== undefined,
        onCancelRequested: () => {
          if (coordinatorJobId !== undefined) releaseJobSlot(coordinatorJobId);
        },
        onSettle: ({ status, detail, tasks: settled, teardown }) => {
          try {
            appendJob(remoteApi.state, server.id, {
              job_id: coordinatorJobId ?? batchId,
              task_ids: submitted.tasks.map((row) => row.task_id),
              batch_id: batchId,
              server_id: server.id,
              label,
              session: sessionId,
              state: teardown === true ? "detached" : "settled",
              result: teardown === true ? undefined : status,
              detail,
              tasks: settled ?? [],
              notify_pending: teardown === true
                ? false
                : !(typeof ctx.get === "function" && ctx.get("agents")?.get?.(sessionId) !== undefined)
            });
          } catch { /* the ledger is not the settle path */ }
          if (coordinatorJobId !== undefined) rowSessions.delete(coordinatorJobId);
        }
      });
      if (started.ok !== true) {
        for (const row of submitted.tasks) {
          void broker.call(server, "queue.cancel", { task_id: row.task_id }, { secret: auth.secret, timeoutMs: 20000 }).catch(() => undefined);
        }
        return err(started.code ?? "job_start_failed", started.message);
      }
      coordinatorJobId = started.jobId;
      rowSessions.set(started.jobId, {
        sessionId,
        serverId: server.id,
        label,
        command: `${members.length} 个成员`,
        startedAt: Date.now(),
        taskIds: submitted.tasks.map((row) => row.task_id),
        batchId,
        mode
      });
      try {
        appendJob(remoteApi.state, server.id, {
          job_id: started.jobId,
          task_ids: submitted.tasks.map((row) => row.task_id),
          batch_id: batchId,
          server_id: server.id,
          label,
          session: sessionId,
          state: "started",
          created: new Date().toISOString(),
          ...(provenance === undefined ? {} : { provenance })
        });
      } catch { /* the ledger is not the launch path */ }

      return {
        ok: true,
        job_id: started.jobId,
        batch_id: batchId,
        server_id: server.id,
        label,
        phase: phaseOf(submitted.tasks),
        members: submitted.tasks.map((row, index) => ({
          index,
          task_id: row.task_id,
          label: row.label,
          phase: row.state ?? "queued",
          ...(row.position === undefined || row.position === null ? {} : { position: row.position }),
          ...(row.reason === undefined || row.reason === null ? {} : { reason: row.reason })
        })),
        note: "已提交整批。现在结束本回合即可：全部成员结束后只会唤醒一次；不要 wait_agent / job_output wait / 轮询。"
      };
    },
    presentCall: (args) => presentCall("批量提交远程任务", "other", args.label ?? `${Array.isArray(args.members) ? args.members.length : 0} 个成员`)
  }));

  ctx.tools.register(defineTool({
    name: "ssh_job_status",
    description: "列出本会话提交过的远程任务：协调 job、phase（queued/running/settled）、每个成员的队列位置、状态、rc、分到的卡与日志字节。新任务的状态来自服务器队列，重启前的记录来自本地账本。读日志用 ssh_job_log，取消用 ssh_job_kill。",
    parameters: {},
    output: { schema: RESULT_SCHEMA, render: renderValue },
    async execute(_args, exec_) {
      const sessionId = exec_?.agent?.session?.id;
      const jobs = typeof ctx.get === "function" ? ctx.get("jobs") : undefined;

      // One queue listing per server per call, shared by every row.
      const queueCache = new Map();
      async function queueTasks(serverId) {
        if (queueCache.has(serverId)) return queueCache.get(serverId);
        const map = new Map();
        const server = findServer(serverId);
        if (server !== undefined) {
          const auth = await resolveSecret(server);
          if (auth.error === undefined) {
            const listed = await broker.call(server, "queue.list", { limit: 500 }, {
              secret: auth.secret,
              timeoutMs: 30000
            });
            if (listed.ok === true) {
              for (const row of listed.result?.tasks ?? []) {
                if (typeof row?.task_id === "string") map.set(row.task_id, row);
              }
            }
          }
        }
        queueCache.set(serverId, map);
        return map;
      }

      const publicTask = (row) => {
        const terminal = ["succeeded", "failed", "cancelled"].includes(String(row.state));
        return {
        task_id: row.task_id,
        label: row.label ?? row.task_id,
        state: row.state ?? "unknown",
        ...(row.bucket === undefined ? {} : { bucket: terminal ? "done" : row.bucket }),
        ...(row.rc === undefined || row.rc === null ? {} : { rc: row.rc }),
        ...(row.position === undefined || row.position === null ? {} : { position: row.position }),
        ...(row.log_bytes === undefined ? {} : { log_bytes: row.log_bytes }),
        ...(row.reason === undefined || row.reason === null ? {} : { reason: row.reason }),
        ...(row.placement?.cards?.length ? { cards: row.placement.cards } : {}),
        ...(row.placement?.cards?.length && row.placement?.mode !== undefined && row.placement.mode !== "none"
          ? { gpu_mode: row.placement.mode }
          : {}),
        ...(row.usage === undefined || row.usage === null ? {} : { usage: row.usage })
        };
      };

      const rows = [];
      for (const [jobId, meta] of rowSessions.entries()) {
        if (sessionId !== undefined && meta.sessionId !== sessionId) continue;
        let status = "unknown";
        let detail;
        let progress;
        try {
          const view = jobs?.get?.(jobId, meta.sessionId);
          if (view !== undefined) {
            status = view.status;
            detail = view.detail;
            progress = view.progress;
          }
        } catch { /* unknown or foreign job */ }

        const tasks = [];
        if (Array.isArray(meta.taskIds)) {
          const map = await queueTasks(meta.serverId);
          for (const taskId of meta.taskIds) {
            const found = map.get(taskId);
            if (found !== undefined) tasks.push(publicTask(found));
          }
        }
        const running = status === "running" || status === "stopping";
        rows.push({
          job_id: jobId,
          server_id: meta.serverId,
          label: meta.label,
          mode: meta.mode ?? "detach",
          ...(meta.batchId === undefined || meta.batchId === null ? {} : { batch_id: meta.batchId }),
          phase: tasks.length > 0
            ? phaseOf(tasks)
            : (running ? "running" : "settled"),
          status,
          ...(detail === undefined ? {} : { detail }),
          ...(progress === undefined ? {} : { progress }),
          ...(tasks.length === 0 ? {} : { tasks }),
          ...(running
            // `|| 0` normalizes -0, which is valid JSON but not lossless JSON.
            ? { running_seconds: Math.round((Date.now() - meta.startedAt) / 1000) || 0 }
            : {})
        });
      }

      // Settled submissions from before this process: the registry rows are
      // gone, the ledger is not.
      const known = new Set(rows.map((row) => row.job_id));
      for (const serverId of serversWithJobs(remoteApi.state)) {
        if (rows.length >= 100) break;
        for (const record of readServerJobs(remoteApi.state, serverId)) {
          if (rows.length >= 100) break;
          if (known.has(record.job_id)) continue;
          if (sessionId !== undefined && typeof record.session === "string" && record.session !== sessionId) continue;
          const taskIds = Array.isArray(record.task_ids) ? record.task_ids : [];
          if (taskIds.length === 0) continue; // legacy per-job records are not queue submissions
          const ledgerState = typeof record.state === "string" ? record.state : "started";
          const settled = ledgerState === "settled";
          const tasks = (Array.isArray(record.tasks) ? record.tasks : []).map((task) => publicTask(task));
          rows.push({
            job_id: record.job_id,
            server_id: serverId,
            label: record.label ?? record.job_id,
            mode: "detach",
            ...(record.batch_id === undefined ? {} : { batch_id: record.batch_id }),
            phase: tasks.length > 0 ? phaseOf(tasks) : (settled ? "settled" : "unknown"),
            status: settled
              ? (typeof record.result === "string" ? record.result : "completed")
              : (ledgerState === "started" || ledgerState === "detached" ? "running" : ledgerState),
            recovered: true,
            ledger_state: ledgerState,
            ...(record.detail === undefined ? {} : { detail: record.detail }),
            ...(record.rc === undefined || record.rc === null ? {} : { rc: record.rc }),
            ...(tasks.length === 0 ? {} : { tasks }),
            ...(record.provenance === undefined ? {} : { provenance: record.provenance })
          });
          known.add(record.job_id);
        }
      }

      return {
        ok: true,
        count: rows.length,
        jobs: rows,
        gpu_queue: gpuScheduler.snapshot(),
        note: "读日志用 ssh_job_log(job_id, member?, offset?)；取消用 ssh_job_kill。phase=queued 表示还在服务器队列里。"
      };
    },
    presentCall: () => presentCall("查看远程任务", "read")
  }));

  ctx.tools.register(defineTool({
    name: "ssh_job_kill",
    description: "取消一个远程任务或整批：排队中的从服务器队列移除，运行中的向远端进程组发 SIGTERM 并在时限内确认终态。keep_remote=true 只停止镜像、保留远端任务；member 只取消批量的某一个成员（序号或 task_id）。",
    parameters: {
      job_id: { type: "string", required: true, description: "ssh_exec_bg / ssh_batch 返回的 job_id。" },
      member: { type: "string", description: "可选：批量成员的序号（0 起）或 task_id。" },
      keep_remote: { type: "boolean", description: "true＝只停止本地镜像，远端任务继续运行。" }
    },
    output: { schema: RESULT_SCHEMA, render: renderValue },
    async execute(args, exec_) {
      const jobId = String(args.job_id ?? "").trim();
      if (jobId.length === 0) return err("invalid_rule", "job_id 不能为空。");
      const agent = exec_?.agent;
      // A locally queued GPU request (legacy scheduler, id `gq-…`): remove it
      // from the local queue and settle its placeholder row. Broker-backed
      // tasks never use this branch (their ids are native job ids / task ids).
      const queuedCancel = gpuScheduler.cancelById(jobId);
      if (queuedCancel !== undefined) {
        const owner = queuedCancel.record?.sessionId;
        if (agent !== undefined && typeof owner === "string" && owner !== agent.session.id) {
          return err("foreign_job", "该排队项属于其他会话，无法从本会话取消。");
        }
        queuePlaceholders.cancelled(jobId);
        return {
          ok: true,
          job_id: jobId,
          queued: true,
          server_id: queuedCancel.serverId,
          note: "已从本地 GPU 队列移除，未启动任何远端任务；如有占位行已结算为 killed。"
        };
      }
      const row = rowSessions.get(jobId);
      const record = row === undefined ? findJobRecord(remoteApi.state, jobId) : undefined;
      if (row === undefined && record === undefined) {
        return err("unknown_job", `没有这个 job_id：${jobId}。用 ssh_job_status 查看。`);
      }
      const ownerSession = row?.sessionId ?? record?.session;
      if (agent !== undefined && typeof ownerSession === "string" && ownerSession !== agent.session.id) {
        return err("foreign_job", "该任务属于其他会话，无法从本会话取消。");
      }
      const serverId = row?.serverId ?? record?.server_id ?? record?.server;
      const server = findServer(serverId);
      if (server === undefined) return err("unknown_server", "该任务所属服务器已不在配置里。");
      const auth = await resolveSecret(server);
      if (auth.error !== undefined) return auth.error;
      const jobs = typeof ctx.get === "function" ? ctx.get("jobs") : undefined;

      const taskIds = Array.isArray(row?.taskIds)
        ? row.taskIds
        : Array.isArray(record?.task_ids) ? record.task_ids : [];

      if (taskIds.length === 0) {
        // Legacy row: a single detached/attach job tracked by remote_job_id.
        let remoteCancel;
        const remoteJobId = row?.remoteJobId ?? record?.remote_job_id;
        if (typeof remoteJobId === "string") {
          const cancelled = await remoteApi.runner.callRaw(server, { op: "job.cancel", job_id: remoteJobId }, {
            secret: auth.secret,
            timeoutMs: 20000
          });
          remoteCancel = cancelled.ok === true
            ? { signalled: cancelled.result?.signalled === true, pid: cancelled.result?.pid }
            : { error: cancelled.code, message: cancelled.message };
        }
        let outcome;
        if (row !== undefined && jobs !== undefined && typeof jobs.kill === "function") {
          try {
            outcome = jobs.kill(jobId, row.sessionId, "ssh_job_kill");
            // The user asked to cancel: the session slot is free immediately
            // even while the mirror drains its shutdown in the background.
            releaseJobSlot(jobId);
          } catch (error) {
            return err("kill_failed", String(error?.message ?? error));
          }
        } else if (record !== undefined) {
          appendJob(remoteApi.state, server.id, {
            job_id: jobId,
            remote_job_id: record.remote_job_id ?? null,
            server_id: server.id,
            session: record.session ?? null,
            state: "settled",
            result: "killed",
            detail: "从账本取消（无镜像）",
            recovered: true
          });
        }
        return {
          ok: true,
          job_id: jobId,
          outcome,
          ...(remoteCancel === undefined ? {} : { remote_cancel: remoteCancel }),
          note: "旧式任务：已向远端发送取消并结算镜像。"
        };
      }

      // Modern submission: select members.
      let targetIds = taskIds;
      if (args.member !== undefined && args.member !== null && String(args.member).length > 0) {
        const raw = args.member;
        if (typeof raw === "number" || /^\d+$/.test(String(raw))) {
          const index = Number(raw);
          if (taskIds[index] === undefined) {
            return err("unknown_job", `member ${index} 不存在（0…${taskIds.length - 1}）。`);
          }
          targetIds = [taskIds[index]];
        } else if (taskIds.includes(String(raw))) {
          targetIds = [String(raw)];
        } else {
          return err("unknown_job", `没有这个成员：${raw}。`);
        }
      }

      if (args.keep_remote === true) {
        if (row !== undefined && jobs !== undefined && typeof jobs.kill === "function") {
          try {
            jobs.kill(jobId, row.sessionId, "ssh_job_kill:keep_remote");
            releaseJobSlot(jobId);
          } catch (error) {
            return err("kill_failed", String(error?.message ?? error));
          }
        }
        return {
          ok: true,
          job_id: jobId,
          keep_remote: true,
          task_ids: targetIds,
          note: "只停止本地镜像；远端任务继续运行，之后仍可用 ssh_job_status / ssh_job_log 跟踪（账本记录）。"
        };
      }

      const cancelled = [];
      for (const taskId of targetIds) {
        const response = await broker.call(server, "queue.cancel", { task_id: taskId }, {
          secret: auth.secret,
          timeoutMs: 30000
        });
        cancelled.push({
          task_id: taskId,
          ...(response.ok === true ? response.result : { error: response.message ?? response.code })
        });
      }
      const verified = await broker.call(server, "queue.wait", {
        task_ids: targetIds,
        hold_seconds: 8
      }, { secret: auth.secret, timeoutMs: 30000 });

      let outcome;
      if (row !== undefined && jobs !== undefined && typeof jobs.kill === "function") {
        try {
          outcome = jobs.kill(jobId, row.sessionId, "ssh_job_kill");
          // Cancel requested by the user: free the session concurrency slot
          // now; the coordinator still verifies the remote terminal state.
          releaseJobSlot(jobId);
        } catch (error) {
          return err("kill_failed", String(error?.message ?? error));
        }
      } else if (record !== undefined) {
        appendJob(remoteApi.state, server.id, {
          job_id: jobId,
          task_ids: taskIds,
          batch_id: record.batch_id ?? null,
          server_id: server.id,
          session: record.session ?? null,
          state: "settled",
          result: "killed",
          detail: "从账本取消（无镜像）",
          recovered: true
        });
      }

      return {
        ok: true,
        job_id: jobId,
        ...(targetIds.length === taskIds.length ? {} : { member: targetIds[0] }),
        cancelled,
        verified: verified.ok === true
          ? { terminal: verified.result?.terminal === true, tasks: verified.result?.tasks ?? [] }
          : { error: verified.message ?? verified.code },
        outcome,
        note: verified.ok === true && verified.result?.terminal === true
          ? "已取消并确认终态。"
          : "已发送取消，但在时限内未确认终态；稍后用 ssh_job_status 复核。"
      };
    },
    presentCall: (args) => presentCall("取消远程任务", "other", args.job_id)
  }));

  ctx.tools.register(defineTool({
    name: "ssh_job_log",
    description: "按字节偏移读取远程任务日志（非消费、可反复读、结束后仍可读）。job_id 用协调任务 id；批量用 member 指定成员（序号或 task_id）。返回 text / offset / next_offset / total_bytes / eof / state；tail_bytes 读末尾。",
    parameters: {
      job_id: { type: "string", required: true, description: "ssh_exec_bg / ssh_batch 返回的 job_id。" },
      member: { type: "string", description: "可选：批量成员的序号（0 起）或 task_id。" },
      offset: { type: "number", description: "起始字节偏移，默认 0；用上一次返回的 next_offset 续读。" },
      max_bytes: { type: "number", description: "本次最多读取的字节数，默认 65536，上限 1 MiB。" },
      tail_bytes: { type: "number", description: "改为读取末尾这么多字节（与 offset 二选一）。" }
    },
    output: { schema: RESULT_SCHEMA, render: renderValue },
    async execute(args, exec_) {
      const jobId = String(args.job_id ?? "").trim();
      if (jobId.length === 0) return err("invalid_rule", "job_id 不能为空。");
      const row = rowSessions.get(jobId);
      const record = row === undefined ? findJobRecord(remoteApi.state, jobId) : undefined;
      if (row === undefined && record === undefined) {
        return err("unknown_job", `没有这个 job_id：${jobId}。用 ssh_job_status 查看。`);
      }
      const taskIds = Array.isArray(row?.taskIds)
        ? row.taskIds
        : Array.isArray(record?.task_ids) ? record.task_ids : [];
      if (taskIds.length === 0) {
        return err("log_unavailable", "该任务是旧的单作业镜像，没有服务器队列的 task_id；改用 ssh_job_status 查看状态。");
      }
      let taskId = taskIds[0];
      if (args.member !== undefined && args.member !== null && String(args.member).length > 0) {
        const raw = args.member;
        if (typeof raw === "number" || /^\d+$/.test(String(raw))) {
          const picked = taskIds[Number(raw)];
          if (picked === undefined) return err("unknown_job", `member ${raw} 不存在（0…${taskIds.length - 1}）。`);
          taskId = picked;
        } else if (taskIds.includes(String(raw))) {
          taskId = String(raw);
        } else {
          return err("unknown_job", `没有这个成员：${raw}。`);
        }
      }
      const serverId = row?.serverId ?? record?.server_id ?? record?.server;
      const server = findServer(serverId);
      if (server === undefined) return err("unknown_server", "该任务所属服务器已不在配置里。");
      const auth = await resolveSecret(server);
      if (auth.error !== undefined) return auth.error;

      const maxBytes = Math.max(1024, Math.min(1048576, Math.floor(Number(args.max_bytes ?? 65536) || 65536)));
      let offset = Math.max(0, Math.floor(Number(args.offset ?? 0) || 0));
      if (args.tail_bytes !== undefined && args.tail_bytes !== null) {
        const tail = Math.max(0, Math.floor(Number(args.tail_bytes) || 0));
        const head = await remoteApi.runner.callRaw(server, {
          op: "job.log", job_id: taskId, offset: 0, max_bytes: 1
        }, { secret: auth.secret, timeoutMs: 30000 });
        if (head.ok !== true) return err(head.code ?? "log_failed", head.message ?? "读取日志失败。");
        offset = Math.max(0, Number(head.result?.total_bytes ?? 0) - tail);
      }
      const read = await remoteApi.runner.callRaw(server, {
        op: "job.log",
        job_id: taskId,
        offset,
        max_bytes: maxBytes
      }, { secret: auth.secret, timeoutMs: 30000 });
      if (read.ok !== true) return err(read.code ?? "log_failed", read.message ?? "读取日志失败。");

      return {
        ok: true,
        job_id: jobId,
        task_id: taskId,
        ...(taskIds.length === 1 ? {} : { member: String(args.member ?? taskId) }),
        text: read.result?.text ?? "",
        offset: read.result?.offset ?? offset,
        next_offset: read.result?.next_offset ?? offset,
        total_bytes: read.result?.total_bytes ?? 0,
        eof: read.result?.eof === true,
        state: read.result?.state ?? "unknown",
        source: "remote"
      };
    },
    presentCall: (args) => presentCall("读取远程任务日志", "read", args.job_id)
  }));

  ctx.tools.register(defineTool({
    name: "ssh_queue",
    description: "查看或修改服务器队列策略与负载：op=status（默认）返回策略、排队/运行数量、每张卡的忙闲与当前队列；op=policy 只读策略；op=set_policy 合并保存策略（max_cards、excluded_cards、preferred_cards、share_default、shared_placement、max_shared_per_card、scan_seconds、vram_margin_mb、max_non_gpu、max_queue）。策略只影响之后的放置，不抢占运行中的任务。",
    parameters: {
      ...SERVER_ID_PARAM,
      op: { type: "string", description: "status（默认）| policy | set_policy。" },
      policy: { type: "object", additionalProperties: true, description: "set_policy 时的部分策略；只改给出的字段。" }
    },
    output: { schema: RESULT_SCHEMA, render: renderValue },
    async execute(args) {
      const server = findServer(args.server);
      if (server === undefined) return serverMiss(args.server);
      const auth = await resolveSecret(server);
      if (auth.error !== undefined) return auth.error;
      const ensuredRunner = await remoteApi.runner.ensure(server, { secret: auth.secret });
      if (ensuredRunner.ok !== true) return err(ensuredRunner.code ?? "runner_unavailable", ensuredRunner.message);
      const ensuredBroker = await broker.ensure(server, { secret: auth.secret });
      if (ensuredBroker.ok !== true) return err("broker_unavailable", ensuredBroker.message);

      const op = String(args.op ?? "status").trim() || "status";
      if (op === "set_policy") {
        const response = await broker.call(server, "queue.policy.set", { policy: args.policy ?? {} }, {
          secret: auth.secret,
          timeoutMs: 30000
        });
        if (response.ok !== true) return err(response.code ?? "policy_set_failed", response.message ?? "保存策略失败。");
        return {
          ok: true,
          server_id: server.id,
          policy: response.result?.policy ?? {},
          note: "策略已保存；运行中的任务不受影响，只影响之后的放置。"
        };
      }
      if (op === "policy") {
        const response = await broker.call(server, "queue.policy.get", {}, { secret: auth.secret, timeoutMs: 20000 });
        if (response.ok !== true) return err(response.code ?? "policy_read_failed", response.message ?? "读取策略失败。");
        return { ok: true, server_id: server.id, policy: response.result?.policy ?? {} };
      }
      if (op !== "status") return err("invalid_rule", "op 只能是 status、policy 或 set_policy。");

      const [listed, policy, doctor] = await Promise.all([
        broker.call(server, "queue.list", { limit: 500 }, { secret: auth.secret, timeoutMs: 30000 }),
        broker.call(server, "queue.policy.get", {}, { secret: auth.secret, timeoutMs: 20000 }),
        broker.call(server, "doctor", {}, { secret: auth.secret, timeoutMs: 30000 })
      ]);
      const tasks = listed.ok === true ? listed.result?.tasks ?? [] : [];
      const bucket = (name) => tasks.filter((row) => row.bucket === name);
      const live = tasks.filter((row) => row.bucket !== "done");
      return {
        ok: true,
        server_id: server.id,
        policy: policy.ok === true ? policy.result?.policy ?? {} : undefined,
        queue: {
          pending: bucket("pending").length,
          running: bucket("running").length,
          done: bucket("done").length
        },
        ...(doctor.ok === true ? { gpu: doctor.result?.gpu, disk_free_mb: doctor.result?.disk_free_mb } : {}),
        tasks: live.slice(0, 50).map((row) => ({
          task_id: row.task_id,
          label: row.label,
          state: row.state,
          bucket: row.bucket,
          ...(row.position === undefined ? {} : { position: row.position }),
          ...(row.rc === undefined || row.rc === null ? {} : { rc: row.rc }),
          ...(row.placement?.cards?.length ? { cards: row.placement.cards } : {}),
          ...(row.usage === undefined ? {} : { usage: row.usage }),
          ...(row.reason === undefined || row.reason === null ? {} : { reason: row.reason })
        })),
        note: "排队位置来自服务器队列；策略修改用 op=set_policy。"
      };
    },
    presentCall: (args) => presentCall("查看服务器队列", "read", args.server)
  }));

  ctx.tools.register(defineTool({
    name: "ssh_key_status",
    description: "查看某台服务器密码凭据的配置状态（是否已设置、来源），绝不返回密钥值本身。",
    parameters: { ...SERVER_ID_PARAM },
    output: { schema: RESULT_SCHEMA, render: renderValue },
    async execute(args) {
      const server = findServer(args.server);
      if (server === undefined) return serverMiss(args.server);
      if (server.credentialRef.length === 0) {
        return { ok: true, server_id: server.id, auth: server.auth, credential_ref: "", configured: false, note: "该服务器未配置凭据 ref（auth=agent 时不需要）。" };
      }
      try {
        const info = await ctx.credentials.describe(server.credentialRef);
        return { ok: true, server_id: server.id, auth: server.auth, credential_ref: server.credentialRef, configured: info?.configured === true, source: info?.source };
      } catch (error) {
        return { ok: true, server_id: server.id, auth: server.auth, credential_ref: server.credentialRef, configured: false, source: "unavailable", note: String(error?.message ?? error) };
      }
    },
    presentCall: (args) => presentCall("检查凭据状态", "read", args.server)
  }));

  ctx.tools.register(defineTool({
    name: "ssh_key_set",
    description: "写入/更新某台服务器的 SSH 密码或私钥口令到 DSH 凭据存储（按该服务器配置的 credentialRef 名写入）。密钥只进凭据存储，绝不落项目文件、不回显。auth=agent（密钥/agent 免密）的服务器不需要这一步。",
    parameters: {
      ...SERVER_ID_PARAM,
      secret: { type: "string", required: true, description: "密码或私钥口令本体。" }
    },
    output: { schema: RESULT_SCHEMA, render: renderValue },
    async execute(args) {
      const server = findServer(args.server);
      if (server === undefined) return serverMiss(args.server);
      if (server.credentialRef.length === 0) {
        return err("credential_ref_missing", `服务器 ${server.id} 没有配置 credentialRef。请先在设置页填写凭据 ref 名（并且 auth 设为 password）。`);
      }
      const secret = String(args.secret ?? "");
      if (secret.length === 0) return err("invalid_rule", "secret 不能为空。");
      try {
        await ctx.credentials.set(server.credentialRef, secret);
      } catch (error) {
        return err("credential_write_failed", `写入凭据失败：${error?.message ?? error}`);
      }
      return { ok: true, server_id: server.id, credential_ref: server.credentialRef, note: "已写入凭据存储；下一次 ssh_* 调用即生效。" };
    },
    presentCall: (args) => presentCall("写入 SSH 凭据", "other", args.server)
  }));

  /* ---------------- settings + panel channel (browser RPC) --------------- */

  void import("./channel.js")
    .then(({ registerChannel }) => {
      const maybeEditor = ctx.get?.("configEditor");
      // Panel projection of the remote-workspace state. Read-only and local: it
      // never dials a server, so the panel still explains itself offline.
      // Manual housekeeping from the panel's 清理 button: drop bindings of
      // archived sessions. Best-effort and local; returns what was removed.
      const pruneArchived = () => {
        const removed = remoteApi.registry.purge();
        return { removed: removed.map((binding) => ({ workspace_id: binding.workspace_id, root: binding.root, server: binding.server, session: binding.session ?? null })), count: removed.length };
      };
      const remoteSummary = (sessionId) => {
        const state = remoteApi.state;
        const outbox = new Outbox({ state });
        // Archived sessions are dead work: their bindings stay in the ledger
        // for audit but must not be listed as if they were live workspaces.
        // One workspace = one (server, root) that at least one active session
        // still owns; duplicate rows of the same key collapse into one card.
        const archived = state.archivedSessionIds();
        const allBindings = remoteApi.registry.all();
        let archivedHidden = 0;
        const byKey = new Map();
        const scoped = typeof sessionId === "string" && sessionId.length > 0;
        for (const binding of allBindings) {
          if (typeof binding.session === "string" && archived.has(binding.session)) {
            archivedHidden += 1;
            continue;
          }
          // With a session id the panel answers for THAT session: its own
          // bindings plus the rare unassigned ones. Other live sessions keep
          // their workspaces in their own panel, not as clutter here.
          if (scoped && binding.session !== null && binding.session !== undefined && binding.session !== sessionId) {
            continue;
          }
          const key = `${binding.workspace_id}\u0000${binding.session ?? ""}`;
          if (byKey.has(key)) {
            // Replay already collapses per (session, workspace); this is the
            // belt-and-braces dedupe for legacy multi-row ledgers.
            const prev = byKey.get(key);
            if (String(binding.created ?? "") >= String(prev.created ?? "")) byKey.set(key, binding);
            continue;
          }
          byKey.set(key, binding);
        }
        const live = [...byKey.values()];
        const workspaces = live.map((binding) => {
          let drafts = [];
          try {
            drafts = outbox.pending(binding.server, binding.workspace_id).map((draft) => ({
              id: draft.id,
              paths: Array.isArray(draft.paths) ? draft.paths : [],
              created: draft.created ?? draft.ts ?? null
            }));
          } catch {
            drafts = [];
          }
          return {
            workspace_id: binding.workspace_id,
            server: binding.server,
            server_name: binding.server_name ?? "",
            root: binding.root,
            label: binding.label ?? "",
            session: binding.session ?? null,
            created: binding.created ?? null,
            drafts
          };
        });
        // The ledger holds what the native registry does not (provenance, alert
        // lines); the client joins these onto its live rows by job_id.
        const jobs = [];
        for (const serverId of serversWithJobs(state)) {
          for (const record of readServerJobs(state, serverId)) {
            if (typeof record.job_id !== "string") continue;
            jobs.push({
              job_id: record.job_id,
              server_id: record.server_id ?? serverId,
              label: record.label ?? "",
              ts: record.ts ?? null,
              ...(record.provenance === undefined ? {} : { provenance: record.provenance }),
              ...(record.metrics === undefined ? {} : { metrics: record.metrics }),
              ...(record.gpu === undefined ? {} : { gpu: record.gpu }),
              ...(Array.isArray(record.alerts) && record.alerts.length > 0
                ? { alerts: record.alerts.slice(-5) }
                : {})
            });
          }
        }
        jobs.sort((left, right) => String(right.ts ?? "").localeCompare(String(left.ts ?? "")));
        let recent = [];
        try {
          recent = state.recentOps(12);
        } catch {
          recent = [];
        }
        return {
          workspaces,
          archived_hidden: archivedHidden,
          jobs: jobs.slice(0, 40),
          recent,
          gpu_queue: gpuScheduler.snapshot(),
          at: new Date().toISOString()
        };
      };
      const registered = registerChannel(ctx, {
        packageName: name,
        entryId: "ssh-service",
        readConfig: () => config,
        servers: serversNow,
        describeServers: () => serverProjection(config),
        collectAll,
        collectGpu,
        findServer,
        // Panel rows come from the native registry (the liveness authority),
        // joined with our ownership index for the server/label the registry
        // does not model.
        backgroundJobs: (sessionId) => {
          const jobs = typeof ctx.get === "function" ? ctx.get("jobs") : undefined;
          const rows = [];
          for (const [jobId, meta] of rowSessions.entries()) {
            if (sessionId !== undefined && meta.sessionId !== sessionId) continue;
            let status = "unknown";
            let detail;
            let progress;
            try {
              const view = jobs?.get?.(jobId, meta.sessionId);
              if (view !== undefined) {
                status = view.status;
                detail = view.detail;
                progress = view.progress;
              }
            } catch { /* unknown or foreign job */ }
            rows.push({
              job_id: jobId,
              server_id: meta.serverId,
              label: meta.label,
              status,
              ...(detail === undefined ? {} : { detail }),
              ...(progress === undefined ? {} : { progress }),
              running_seconds: status === "running" || status === "stopping"
                // See the note in ssh_job_status: -0 is not lossless JSON.
                ? (Math.round((Date.now() - meta.startedAt) / 1000) || 0)
                : undefined
            });
          }
          return rows;
        },
        // Per-session concurrency slots (the same accounting `ssh_exec_bg` /
        // `ssh_batch` enforce): the panel shows used/max so a `job_limit`
        // refusal is never a surprise.
        jobSlots: (sessionId) => sessionId === undefined || sessionId === null
          ? undefined
          : ({
              used: countLiveRemoteJobs(sessionId),
              max: config.maxBackgroundJobsPerSession ?? 8
            }),
        // Bounded tail of one mirrored job's native output ring. `jobs.readAt`
        // is owner-fenced by the caller's session id; this endpoint never
        // exposes another session's job and never claims the full remote log
        // (the ring keeps only the newest bytes, older reads are `lossy`).
        jobOutput: async (jobId, sessionId, options = {}) => {
          const jobs = typeof ctx.get === "function" ? ctx.get("jobs") : undefined;
          const meta = rowSessions.get(jobId);
          if (meta !== undefined && sessionId !== undefined && meta.sessionId !== sessionId) {
            throw new Error("该任务属于其他会话。");
          }
          if (jobs === undefined || typeof jobs.readAt !== "function") {
            return { job_id: jobId, text: "", unavailable: true, note: "job 输出环不可用。" };
          }
          const tailBytes = Math.max(1024, Math.min(128 * 1024, Math.floor(Number(options.tailBytes ?? 32 * 1024) || 32 * 1024)));
          // Start from 0 to learn the retained head, then read the tail window.
          const first = jobs.readAt(jobId, 0, sessionId);
          let total = 0;
          for (const chunk of first.chunks ?? []) {
            total = Math.max(total, Number(chunk.at ?? 0) + Buffer.byteLength(String(chunk.text ?? ""), "utf8"));
          }
          const from = Math.max(0, total - tailBytes);
          const read = from === 0 ? first : jobs.readAt(jobId, from, sessionId);
          const text = (read.chunks ?? []).map((chunk) => String(chunk.text ?? "")).join("");
          return {
            job_id: jobId,
            text,
            total_bytes: Math.max(total, Number(read.next ?? 0)),
            from,
            lossy: read.lossy === true,
            eof: true,
            note: read.lossy === true
              ? "仅显示原生输出环保留的最近部分；更早内容或完整日志用 ssh_job_log。"
              : "完整日志以 ssh_job_log 为准。"
          };
        },
        remoteSummary,
        pruneArchived,
        unbindWorkspace: (request) => remoteApi.registry.unbindExact(request),
        // Live server-side queue for the panel: the broker is authoritative for
        // which tasks are running and which are waiting, so the panel queries it
        // instead of the legacy local scheduler snapshot (which is empty under
        // QUEUE-v3). Done tasks are omitted here; only counts are kept.
        queueRead: async () => {
          const servers = serversNow();
          const rows = await Promise.all(servers.map(async (server) => {
            const base = { server_id: server.id, server_name: server.name };
            const auth = await resolveSecret(server);
            if (auth.error !== undefined) {
              return { ...base, ok: false, error: auth.error.code ?? "error", message: auth.error.message, tasks: [] };
            }
            const listed = await broker.call(server, "queue.list", { limit: 500 }, {
              secret: auth.secret,
              timeoutMs: 15000
            });
            if (listed.ok !== true) {
              return { ...base, ok: false, error: listed.code ?? "queue_read_failed", message: listed.message ?? "读取服务器队列失败。", tasks: [] };
            }
            const all = listed.result?.tasks ?? [];
            const counts = { pending: 0, running: 0, done: 0 };
            // queue.list omits pending positions; derive them in the same order
            // the broker's scheduler uses (created, then task_id).
            const pendingRows = all
              .filter((row) => String(row.bucket ?? "") === "pending")
              .sort((left, right) => String(left.created ?? "").localeCompare(String(right.created ?? ""))
                || String(left.task_id ?? "").localeCompare(String(right.task_id ?? "")));
            const positionById = new Map(pendingRows.map((row, index) => [row.task_id, index + 1]));
            const tasks = [];
            for (const row of all) {
              const bucket = String(row.bucket ?? "unknown");
              if (bucket in counts) counts[bucket] += 1;
              if (bucket === "done") continue;
              const position = row.position ?? (bucket === "pending" ? positionById.get(row.task_id) : undefined);
              tasks.push({
                task_id: row.task_id,
                label: row.label ?? row.task_id,
                state: row.state ?? "unknown",
                bucket,
                ...(row.batch_id === undefined || row.batch_id === null ? {} : { batch_id: row.batch_id }),
                ...(position === undefined || position === null ? {} : { position }),
                ...(row.reason === undefined || row.reason === null ? {} : { reason: row.reason }),
                ...(row.placement?.cards?.length
                  ? {
                      cards: row.placement.cards.map((card) => ({ index: card.index })),
                      gpu_mode: row.placement.mode
                    }
                  : {}),
                ...(row.usage?.peak_mb === undefined ? {} : { peak_mb: row.usage.peak_mb, usage_samples: row.usage.samples })
              });
            }
            tasks.sort((left, right) => {
              const lp = Number(left.position ?? Number.MAX_SAFE_INTEGER);
              const rp = Number(right.position ?? Number.MAX_SAFE_INTEGER);
              return lp - rp;
            });
            return { ...base, ok: true, counts, tasks };
          }));
          return { servers: rows, at: new Date().toISOString() };
        },
        ...(maybeEditor === undefined ? {} : { configEditor: maybeEditor })
      });
      if (!registered.ok) {
        ctx.logger.warn(`ssh: settings page unavailable: ${registered.reason}`);
        return;
      }
      ctx.logger.info(`ssh: settings channel mounted at /ssh (configEditor: ${maybeEditor === undefined ? "absent" : "available"})`);
    })
    .catch((error) => {
      ctx.logger.warn(`ssh: settings channel failed to mount: ${error?.message ?? error}`);
    });
}

export { Config, apply, inject, name, serverProjection, EXPERIMENT_GUIDANCE };
