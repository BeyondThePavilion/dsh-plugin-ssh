/**
 * dsh-plugin-ssh — browser channel (host half).
 *
 * A Connection RPC channel at `/ssh`, answering the
 * endpoints the settings page and the sidebar panel need:
 *
 *   settings.read     — the editable config fields + the resolved server list
 *   settings.save     — one validated change written through configEditor
 *   host.add          — append one server profile
 *   host.update       — replace one server profile by index
 *   host.remove       — drop one server profile by index
 *   hosts.gpu         — the cross-server GPU view (cached)
 *   hosts.check       — live SSH probe of one server
 *   credential.status — whether a ref resolves, never the value
 *   credential.set    — write a secret into the DSH credential store
 *   jobs.read         — this session's mirrored remote background tasks
 *   jobs.output       — bounded tail of one mirrored job's output (readAt)
 *   remote.read       — bound remote workspaces, pending drafts, job facts
 *   remote.prune      — drop bindings of archived sessions (local, auditable)
 *   remote.unbind     — drop one named binding (panel button; no remote I/O)
 *   queue.read        — live broker queue (running + pending tasks) per server
 *
 * DSH 0.3.0-rc.3 owns HTTP source checks and browser authentication in the
 * Connection carrier. The handler admits only the owner principal for this
 * high-privilege settings channel. It unloads with the plugin's effect scope,
 * so a remount cannot leave a second channel
 * answering. Secrets only ever travel INTO the host through this channel; no
 * endpoint returns one, and the settings snapshot carries references alone.
 */

export const RPC_CHANNEL = "/ssh";

/** Every endpoint the channel answers; the client is checked against this list. */
export const ENDPOINTS = [
  "settings.read",
  "settings.save",
  "host.add",
  "host.update",
  "host.remove",
  "hosts.gpu",
  "hosts.check",
  "credential.status",
  "credential.set",
  "jobs.read",
  "jobs.output",
  "remote.read",
  "remote.prune",
  "remote.unbind",
  "queue.read"
];

/** Editable scalar fields, in the order the settings page renders them. */
const FIELDS = [
  { key: "enabled", kind: "boolean", label: "启用 SSH GPU 服务器管理", hint: "关闭后所有 ssh_* 工具从下一回合起不可用。" },
  { key: "connectTimeoutMs", kind: "number", min: 1000, max: 120000, label: "SSH 连接超时（毫秒）", hint: "1000 – 120000。连不通的服务器不会拖住面板。" },
  { key: "commandTimeoutMs", kind: "number", min: 1000, max: 900000, label: "单条远程命令默认超时（毫秒）", hint: "1000 – 900000。ssh_run 的默认超时。" },
  { key: "gpuCacheSeconds", kind: "number", min: 0, max: 3600, label: "GPU 视图缓存（秒）", hint: "0 = 不缓存。面板每 30 秒刷新一次，缓存避免反复登录服务器。" },
  { key: "shellCommand", kind: "string", label: "远程持久 shell 启动命令", hint: "默认 bash -l（登录环境：PATH/conda/alias 都在）。换 shell 就改这里，如 zsh -l。" },
  { key: "shellIdleMinutes", kind: "number", min: 1, max: 1440, label: "远程 shell 闲置回收（分钟）", hint: "1 – 1440。闲置超过该时长自动关闭，下次调用重建。" },
  { key: "useControlMaster", kind: "boolean", label: "复用 SSH 连接（ControlMaster）", hint: "开启后首次握手、后续命令走同一条连接，快一个数量级；关闭则每次新建连接。" },
  { key: "maxOutputBytes", kind: "number", min: 4096, max: 8388608, label: "单条命令输出上限（字节）", hint: "4096 – 8388608。超出部分丢弃并在结果里标 truncated。" },
  { key: "pollIntervalSeconds", kind: "number", min: 5, max: 3600, label: "后台任务轮询间隔（秒）", hint: "5 – 3600。输出回传到任务面板的节奏。" },
  { key: "maxBackgroundJobsPerSession", kind: "number", min: 1, max: 64, label: "每会话远程后台任务上限", hint: "1 – 64。" },
  { key: "experimentGuidance", kind: "boolean", label: "注入远程实验工作流建议（系统提示）", hint: "开启后在每次请求的系统提示里附带一段远程实验建议：长期分支+tag、worktree 按需建、大产物出仓库、跨机走 git、归档用 worktree move/remove。默认开启（未写该字段也视为开启）；若填了下面的自定义项目规范则优先使用它。" },
  { key: "projectGuidance", kind: "string", label: "自定义项目规范（Markdown，可选）", hint: "experimentGuidance 开启且本字段非空时，用它代替内置通用建议注入系统提示；可写项目专属的产物根、共享仓库地址、机器角色等。留空则用内置通用建议。", multiline: true, maxLength: 20000 }
];

/** Per-server fields the page edits, with the validation each one needs. */
const SERVER_FIELDS = [
  { key: "name", kind: "string", label: "显示名", hint: "如「实验室 A100」，留空则用 id。", maxLength: 80 },
  { key: "host", kind: "string", label: "主机名 / IP", hint: "必填，例如 gpu.example.edu 或 10.0.0.5。", required: true, maxLength: 255 },
  { key: "user", kind: "string", label: "SSH 用户名", hint: "必填。", required: true, maxLength: 64 },
  { key: "port", kind: "number", min: 1, max: 65535, label: "SSH 端口", hint: "1 – 65535，默认 22。" },
  { key: "route", kind: "string", label: "路由方式", hint: "ssh-config = 沿用 ~/.ssh/config（含其中可能存在的跳板/代理，默认）；direct = 强制直连，忽略 ~/.ssh/config 的 ProxyCommand/ProxyJump；jump = 经下面的跳板机；socks5 = 经下面的 SOCKS5 代理；command = 用下面的自定义 ProxyCommand。", choices: ["ssh-config", "direct", "jump", "socks5", "command"] },
  { key: "jumpHost", kind: "string", label: "跳板机（route=jump）", hint: "可写 ~/.ssh/config 里的别名（如 bastion），或 user@host[:port]。只在路由方式为 jump 时生效。", maxLength: 255, pattern: "^\\S+$", patternHint: "不能含空白字符。" },
  { key: "socks5Proxy", kind: "string", label: "SOCKS5 代理 host:port（route=socks5）", hint: "经 `nc -X 5 -x host:port %h %p` 连接，需本机 nc 支持 SOCKS5（macOS / netcat-openbsd）。只在路由方式为 socks5 时生效。", maxLength: 255, pattern: "^(?:\\[[0-9A-Fa-f:]+\\]|[^\\s:\\[\\]]+):\\d{1,5}$", patternHint: "形如 127.0.0.1:1080 或 [::1]:1080。" },
  { key: "proxyCommand", kind: "string", label: "自定义 ProxyCommand（route=command）", hint: "原样交给 ssh -o ProxyCommand=...；%h/%p 由 ssh 展开。只在路由方式为 command 时生效。", maxLength: 1024, pattern: "^[^\\n\\r]*$", patternHint: "不能含换行。" },
  { key: "auth", kind: "string", label: "认证方式", hint: "agent = 用本机密钥/agent 免密（推荐）；password = 密码或私钥口令，存 DSH 凭据存储。", choices: ["agent", "password"] },
  { key: "credentialRef", kind: "string", label: "凭据 ref 名", hint: "auth=password 时必填。名字进配置，密钥本体进凭据存储（如 SSH_LAB_A100）。", pattern: "^[A-Za-z_][A-Za-z0-9_]*$", patternHint: "字母开头，只含字母数字下划线。", maxLength: 120 },
  { key: "identityFile", kind: "string", label: "私钥路径（可选）", hint: "留空则用 ssh 自身配置与 agent。填了就加 -i 与 IdentitiesOnly=yes。", maxLength: 1024 },
  { key: "acceptNewHostKey", kind: "boolean", label: "首次连接自动接受主机指纹", hint: "开启后使用 StrictHostKeyChecking=accept-new；关闭时未知主机直接失败（更安全）。" },
  { key: "gpuBinary", kind: "string", label: "GPU 查询可执行文件名", hint: "默认 nvidia-smi。amd 机器可填 rocm-smi（需同时自定义查询命令）。", maxLength: 128 },
  { key: "gpuCommand", kind: "string", label: "自定义 GPU 查询命令（可选）", hint: "留空用内置 nvidia-smi 批量查询。填了则按其输出解析 CSV：index,name,util,memUsed,memTotal,temp[,uuid]。", maxLength: 4096 },
  { key: "maxGpus", kind: "number", min: 0, max: 64, label: "并发占用卡数上限", hint: "0=不限。按本机作业实际占用的卡数计，不限定具体卡号：前几张被别人占用时，仍可调度到后面的空卡。" },
  { key: "excludedGpus", kind: "string", label: "排除的卡", hint: "index 或 uuid 前缀，逗号分隔（如 2,GPU-3ab）。这些卡不会被调度器分配。", maxLength: 400 },
  { key: "preferredGpus", kind: "string", label: "优先使用的卡（软偏好）", hint: "index、uuid 或型号名子串（如 4090、RTX 4090、A100），逗号分隔。在空卡/非空卡各自的档内排最前；不改变“空卡第一优先级”与 maxGpus 上限，也不会硬性排除其他卡。", maxLength: 400 },
  { key: "sharedPlacement", kind: "string", label: "无空卡时的共享选卡策略", hint: "空卡永远是第一优先级（且受 maxGpus 上限）。只有没有可用空卡时：own_first＝先复用本机作业已持有的卡（受每卡共享并发上限约束）；busy_first＝优先占他人程序已在使用的卡；spread＝尽量分散到负载最低、进程数最少的卡。", choices: ["own_first", "busy_first", "spread"] },
  { key: "maxSharedPerCard", kind: "number", min: 1, max: 64, label: "每卡共享任务上限", hint: "1–64，默认 2。每个本机共享任务占一个计数；到上限的卡不会再接新的本机共享任务，避免所有共享任务堆到同一张卡。" },
  { key: "notes", kind: "string", label: "使用说明（Markdown）", hint: "该服务器独有的说明：登录方式、队列/分区约定、数据盘路径、注意事项。模型操作该服务器前会用 ssh_notes 读取它。", maxLength: 20000, multiline: true }
];

function ok(value) { return { ok: true, value }; }
function fail(code, message) { return { ok: false, error: { code, message, details: {} } }; }

/** Project the scalar config into editable fields. */
function describeSettings(config) {
  return FIELDS.map((f) => ({
    key: f.key,
    kind: f.kind,
    label: f.label,
    hint: f.hint,
    ...(f.min !== undefined ? { min: f.min, max: f.max } : {}),
    ...(f.maxLength !== undefined ? { maxLength: f.maxLength } : {}),
    ...(f.multiline === true ? { multiline: true } : {}),
    value: config[f.key]
  }));
}

/** The server editor's field table, so the page never hardcodes a form. */
function describeServerFields() {
  return SERVER_FIELDS.map((f) => ({ ...f }));
}

/** Validate one scalar change against the field table. */
export function checkSettingsChange(change) {
  if (change === undefined || change === null || typeof change !== "object" || Array.isArray(change)) {
    return { ok: false, reason: "change 必须是对象。" };
  }
  const keys = Object.keys(change);
  if (keys.length === 0) return { ok: false, reason: "没有可保存的改动。" };
  const clean = {};
  for (const key of keys) {
    const f = FIELDS.find((x) => x.key === key);
    if (f === undefined) return { ok: false, reason: `未知字段：${key}` };
    const raw = change[key];
    if (f.kind === "boolean") {
      if (typeof raw !== "boolean") return { ok: false, reason: `${key} 需要布尔值。` };
      clean[key] = raw;
      continue;
    }
    if (f.kind === "string") {
      if (typeof raw !== "string") return { ok: false, reason: `${key} 需要字符串。` };
      if (f.maxLength !== undefined && raw.length > f.maxLength) return { ok: false, reason: `${key} 过长（上限 ${f.maxLength} 字符）。` };
      clean[key] = raw;
      continue;
    }
    const n = Number(raw);
    if (!Number.isFinite(n) || !Number.isInteger(n)) return { ok: false, reason: `${key} 需要整数。` };
    if (n < f.min || n > f.max) return { ok: false, reason: `${key} 需在 ${f.min} – ${f.max}。` };
    clean[key] = n;
  }
  return { ok: true, value: clean };
}

/**
 * Validate one server profile from the page. Unknown keys are dropped; every
 * refused value names the field so the page can show it next to the input.
 * `requireConnection` is true on add (a profile without host/user is useless),
 * false on update of an existing id.
 */
export function checkServerChange(server) {
  if (server === undefined || server === null || typeof server !== "object" || Array.isArray(server)) {
    return { ok: false, reason: "服务器必须是一个对象。" };
  }
  const clean = {};
  for (const f of SERVER_FIELDS) {
    const raw = server[f.key];
    if (raw === undefined) continue;
    if (f.kind === "boolean") {
      if (typeof raw !== "boolean") return { ok: false, reason: `${f.label} 需要布尔值。` };
      clean[f.key] = raw;
      continue;
    }
    if (f.kind === "number") {
      const n = Number(raw);
      if (!Number.isFinite(n) || !Number.isInteger(n)) return { ok: false, reason: `${f.label} 需要整数。` };
      if (n < f.min || n > f.max) return { ok: false, reason: `${f.label} 需在 ${f.min} – ${f.max}。` };
      clean[f.key] = n;
      continue;
    }
    const s = String(raw ?? "");
    if (f.multiline === true) {
      if (s.length > f.maxLength) return { ok: false, reason: `${f.label} 过长（上限 ${f.maxLength} 字符）。` };
      clean[f.key] = s;
      continue;
    }
    const trimmed = s.trim();
    if (f.required === true && trimmed.length === 0) return { ok: false, reason: `${f.label} 不能为空。` };
    if (trimmed.length > f.maxLength) return { ok: false, reason: `${f.label} 过长（上限 ${f.maxLength} 字符）。` };
    if (f.pattern !== undefined && trimmed.length > 0 && !new RegExp(f.pattern).test(trimmed)) {
      return { ok: false, reason: `${f.label}：${f.patternHint ?? "格式不正确"}` };
    }
    if (f.choices !== undefined && trimmed.length > 0 && !f.choices.includes(trimmed)) {
      return { ok: false, reason: `${f.label} 只能是 ${f.choices.join(" / ")}。` };
    }
    clean[f.key] = trimmed;
  }
  if (clean.host !== undefined && clean.host.length > 0 && /[\s@]/.test(clean.host)) {
    return { ok: false, reason: `${SERVER_FIELDS.find((f) => f.key === "host").label} 不能含空格或 @。` };
  }
  if (clean.user !== undefined && clean.user.length > 0 && /[\s@]/.test(clean.user)) {
    return { ok: false, reason: `${SERVER_FIELDS.find((f) => f.key === "user").label} 不能含空格或 @。` };
  }
  if ((clean.auth ?? "") === "password" && (clean.credentialRef ?? "").length === 0) {
    return { ok: false, reason: "auth=password 时必须填写凭据 ref 名。" };
  }
  return { ok: true, value: clean };
}

/** Index check for host.update / host.remove. */
function serverAt(config, index) {
  const rows = Array.isArray(config.servers) ? config.servers : [];
  const i = Number(index);
  if (!Number.isInteger(i) || i < 0 || i >= rows.length) return undefined;
  return { i, rows, row: rows[i] };
}

/** Snapshot for the page: scalars + field tables + resolved servers (no secrets). */
function readSettings(deps) {
  const config = deps.readConfig();
  const raw = Array.isArray(config.servers) ? config.servers : [];
  // The host half owns id derivation (name → fallback, duplicate suffixes); the
  // page must show the SAME id the tools accept, so it reads the projection
  // rather than re-deriving one from the raw row.
  const projection = typeof deps.describeServers === "function"
    ? deps.describeServers().entries
    : raw.map((_, index) => ({ index, resolved_id: "", complete: false }));
  return {
    package: deps.packageName,
    entry_id: deps.entryId,
    fields: describeSettings(config),
    server_fields: describeServerFields(),
    // `index` points into the raw config array — that is the write coordinate.
    servers: raw.map((row, index) => {
      const entry = projection.find((e) => e.index === index) ?? { resolved_id: "", complete: false };
      return {
        index,
        id: row.id ?? "",
        resolved_id: entry.resolved_id,
        name: row.name ?? "",
        host: row.host ?? "",
        port: row.port ?? 22,
        user: row.user ?? "",
        auth: row.auth ?? "agent",
        credentialRef: row.credentialRef ?? "",
        identityFile: row.identityFile ?? "",
        acceptNewHostKey: row.acceptNewHostKey === true,
        route: row.route ?? "ssh-config",
        jumpHost: row.jumpHost ?? "",
        socks5Proxy: row.socks5Proxy ?? "",
        proxyCommand: row.proxyCommand ?? "",
        gpuBinary: row.gpuBinary ?? "nvidia-smi",
        maxGpus: row.maxGpus ?? 0,
        excludedGpus: row.excludedGpus ?? "",
        preferredGpus: row.preferredGpus ?? "",
        sharedPlacement: row.sharedPlacement ?? "own_first",
        maxSharedPerCard: row.maxSharedPerCard ?? 2,
        gpuCommand: row.gpuCommand ?? "",
        notes: row.notes ?? "",
        complete: entry.complete === true,
        custom_gpu_command: String(row.gpuCommand ?? "").trim().length > 0
      };
    }),
    editor_available: deps.configEditor !== undefined,
    profile_note: "服务器清单写入本插件的 profile 配置；SSH 密钥本体永远不进配置——它只进 DSH 凭据存储。"
  };
}

/** One request. Never throws: every failure comes back as the error envelope. */
export async function dispatch(deps, endpoint, payload) {
  if (!ENDPOINTS.includes(endpoint)) {
    return fail("ssh/unknown-endpoint", `unknown endpoint: ${endpoint}`);
  }
  const p = payload ?? {};

  if (endpoint === "settings.read") return ok(readSettings(deps));

  if (endpoint === "jobs.read") {
    const jobs = typeof deps.backgroundJobs === "function" ? deps.backgroundJobs(p.session_id) : [];
    const slots = typeof deps.jobSlots === "function" ? deps.jobSlots(p.session_id) : undefined;
    return ok({ jobs, ...(slots === undefined ? {} : { slots }) });
  }

  if (endpoint === "jobs.output") {
    const jobId = String(p.job_id ?? "").trim();
    if (jobId.length === 0) return fail("ssh/invalid-job", "job_id 不能为空。");
    if (typeof deps.jobOutput !== "function") {
      return ok({ job_id: jobId, text: "", unavailable: true, note: "job 输出服务不可用。" });
    }
    try {
      const result = await deps.jobOutput(jobId, p.session_id, {
        ...(Number.isFinite(Number(p.tail_bytes)) ? { tailBytes: Number(p.tail_bytes) } : {})
      });
      return ok(result);
    } catch (error) {
      return fail("ssh/job-output-failed", `读取任务输出失败：${error?.message ?? error}`);
    }
  }

  if (endpoint === "remote.read") {
    // Panel-only projection of local state: bindings, drafts and the facts the
    // native job registry does not keep (provenance, alert lines). It never
    // dials a server, so a dead network cannot blank the panel.
    if (typeof deps.remoteSummary !== "function") {
      return ok({ workspaces: [], jobs: [], at: new Date().toISOString(), unavailable: true });
    }
    try {
      return ok(deps.remoteSummary(typeof p.session_id === "string" && p.session_id.length > 0 ? p.session_id : undefined));
    } catch (error) {
      return fail("ssh/remote-summary-failed", `读取远程工作区状态失败：${error?.message ?? error}`);
    }
  }

  if (endpoint === "remote.prune") {
    if (typeof deps.pruneArchived !== "function") {
      return ok({ removed: [], count: 0, unavailable: true });
    }
    try {
      return ok(deps.pruneArchived());
    } catch (error) {
      return fail("ssh/remote-prune-failed", `清理归档会话的工作区绑定失败：${error?.message ?? error}`);
    }
  }

  if (endpoint === "remote.unbind") {
    const workspaceId = String(p.workspace ?? "").trim();
    if (workspaceId.length === 0) return fail("ssh/invalid-workspace", "workspace 不能为空。");
    if (typeof deps.unbindWorkspace !== "function") {
      return fail("ssh/unavailable", "remote.unbind 不可用。");
    }
    try {
      const removed = deps.unbindWorkspace({ workspaceId, session: "session" in p ? p.session : undefined });
      if (removed.ok !== true) return fail(removed.code ?? "ssh/unbind-failed", removed.message ?? "解绑失败。");
      return ok({ removed: { workspace_id: removed.binding.workspace_id, root: removed.binding.root, server: removed.binding.server, session: removed.binding.session ?? null } });
    } catch (error) {
      return fail("ssh/unbind-failed", `解绑失败：${error?.message ?? error}`);
    }
  }

  if (endpoint === "queue.read") {
    // Server-side broker queue (QUEUE-v3): the authoritative place for
    // pending/running tasks. Unlike remote.read this dials servers, so a dead
    // host reports its own per-server error without blanking the rest.
    if (typeof deps.queueRead !== "function") {
      return ok({ servers: [], at: new Date().toISOString(), unavailable: true });
    }
    try {
      return ok(await deps.queueRead());
    } catch (error) {
      return fail("ssh/queue-read-failed", `读取服务器队列失败：${error?.message ?? error}`);
    }
  }

  if (endpoint === "hosts.gpu") {
    try {
      const fresh = p.fresh === true;
      if (p.server !== undefined && String(p.server).trim().length > 0) {
        const server = deps.findServer(p.server);
        if (server === undefined) return fail("ssh/unknown-server", `没有匹配的服务器 ${JSON.stringify(p.server)}。`);
        const one = await deps.collectGpu(server, { fresh });
        return ok({ servers: [one], at: new Date().toISOString() });
      }
      // One unconfigured plugin is a valid state, not an error.
      const servers = await deps.collectAll({ fresh });
      return ok({ servers, at: new Date().toISOString() });
    } catch (error) {
      return fail("ssh/gpu-failed", `采集显卡状态失败：${error?.message ?? error}`);
    }
  }

  if (endpoint === "hosts.check") {
    const server = deps.findServer(p.server);
    if (server === undefined) return fail("ssh/unknown-server", `没有匹配的服务器 ${JSON.stringify(p.server)}。`);
    // The channel has no subprocess/tool context, so a full probe reuses the
    // GPU collection: a successful collection proves the credentials, the
    // network path and the driver all work.
    try {
      const result = await deps.collectGpu(server, { fresh: true });
      return ok({
        ok: result.connected === true,
        server_id: result.server_id,
        host: result.host,
        message: result.connected === true
          ? `连通：识别到 ${result.summary?.gpu_total ?? 0} 张卡（空闲 ${result.summary?.gpu_idle ?? 0}）。`
          : `连接失败（${result.error?.code}）：${result.error?.message ?? ""}`,
        summary: result.summary,
        error: result.error
      });
    } catch (error) {
      return fail("ssh/check-failed", `探活异常：${error?.message ?? error}`);
    }
  }

  if (endpoint === "credential.status") {
    const ref = String(p.ref ?? "").trim();
    if (ref.length === 0) return fail("ssh/invalid-ref", "ref 不能为空。");
    try {
      const info = await deps.credentialDescribe(ref);
      return ok({ ref, configured: info?.configured === true, source: info?.source });
    } catch (error) {
      return ok({ ref, configured: false, source: "unavailable", note: String(error?.message ?? error) });
    }
  }

  if (endpoint === "credential.set") {
    const ref = String(p.ref ?? "").trim();
    const secret = String(p.secret ?? "");
    if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(ref)) {
      return fail("ssh/invalid-ref", "凭据名需以字母或下划线开头，只含字母数字与下划线。");
    }
    if (secret.length === 0) return fail("ssh/empty-secret", "密钥不能为空。");
    try {
      await deps.credentialSet(ref, secret);
    } catch (error) {
      return fail("ssh/credential-write-failed", `写入凭据失败：${error?.message ?? error}`);
    }
    // The value is never echoed back — only the fact that the ref now resolves.
    return ok({ ref, written: true, message: `已写入凭据 ${ref}；下一次调用即生效。密钥不会被回显。` });
  }

  // ---- writes go through the config editor ---------------------------------
  if (deps.configEditor === undefined) {
    return fail("ssh/editor-unavailable", "应用未提供 configEditor，无法从设置页写入；请改用 profile 配置文件或对话里的工具。");
  }
  const entry = deps.findEntry();
  if (entry === undefined) {
    return fail("ssh/entry-not-found", `找不到本插件的 loader 条目（期望 ${deps.entryId} 或 ${deps.packageName}）。`);
  }

  if (endpoint === "settings.save") {
    const checked = checkSettingsChange(p.change);
    if (!checked.ok) return fail("ssh/invalid-change", checked.reason);
    try {
      await deps.configEditor.edit(entry, (current) => ({ ...current, ...checked.value }));
    } catch (error) {
      return fail("ssh/save-failed", `写入失败：${error instanceof Error ? error.message : String(error)}`);
    }
    return ok({ message: `已保存 ${Object.keys(checked.value).join(", ")}；下一次调用即生效。`, read: readSettings(deps) });
  }

  if (endpoint === "host.add") {
    const checked = checkServerChange(p.server);
    if (!checked.ok) return fail("ssh/invalid-server", checked.reason);
    if ((checked.value.host ?? "").length === 0) return fail("ssh/invalid-server", "主机名 / IP 不能为空。");
    if ((checked.value.user ?? "").length === 0) return fail("ssh/invalid-server", "SSH 用户名不能为空。");
    // Ids are derived by the host half; persist the explicit one so the id
    // stays stable across edits.
    const id = String(p.id ?? "").trim();
    const row = { ...checked.value, ...(id.length > 0 ? { id } : {}) };
    try {
      await deps.configEditor.edit(entry, (current) => {
        const rows = Array.isArray(current.servers) ? current.servers : [];
        return { ...current, servers: [...rows, row] };
      });
    } catch (error) {
      return fail("ssh/save-failed", `新增失败：${error instanceof Error ? error.message : String(error)}`);
    }
    return ok({ message: `已新增服务器 ${row.name || row.host}。`, read: readSettings(deps) });
  }

  if (endpoint === "host.update") {
    const at = serverAt(deps.readConfig(), p.index);
    if (at === undefined) return fail("ssh/invalid-index", `没有第 ${p.index} 台服务器。`);
    const checked = checkServerChange(p.server);
    if (!checked.ok) return fail("ssh/invalid-server", checked.reason);
    try {
      await deps.configEditor.edit(entry, (current) => {
        const rows = Array.isArray(current.servers) ? current.servers : [];
        const next = rows.slice();
        next[at.i] = { ...rows[at.i], ...checked.value };
        return { ...current, servers: next };
      });
    } catch (error) {
      return fail("ssh/save-failed", `保存失败：${error instanceof Error ? error.message : String(error)}`);
    }
    return ok({ message: "已保存该服务器的改动。", read: readSettings(deps) });
  }

  if (endpoint === "host.remove") {
    const at = serverAt(deps.readConfig(), p.index);
    if (at === undefined) return fail("ssh/invalid-index", `没有第 ${p.index} 台服务器。`);
    // Echo the target back so a stale page cannot delete the wrong row.
    const expected = String(p.expect_host ?? "").trim();
    if (expected.length > 0 && String(at.row.host ?? "").trim() !== expected) {
      return fail("ssh/stale-index", `第 ${p.index} 台服务器现在是 ${at.row.host}，与预期 ${expected} 不符；页面里的清单已过期，请刷新。`);
    }
    try {
      await deps.configEditor.edit(entry, (current) => {
        const rows = Array.isArray(current.servers) ? current.servers : [];
        return { ...current, servers: rows.filter((_, i) => i !== at.i) };
      });
    } catch (error) {
      return fail("ssh/save-failed", `删除失败：${error instanceof Error ? error.message : String(error)}`);
    }
    return ok({ message: `已删除 ${at.row.name || at.row.host}。`, read: readSettings(deps) });
  }

  return fail("ssh/unknown-endpoint", `unhandled endpoint: ${endpoint}`);
}

/** Register the channel; returns {ok} or {ok:false, reason}. */
export function registerChannel(ctx, deps) {
  const connection = ctx.connection;
  if (connection === undefined || typeof connection.rpc?.handle !== "function") {
    return { ok: false, reason: "the DSH connection RPC service is unavailable, so the settings channel cannot be mounted safely" };
  }
  const fullDeps = {
    ...deps,
    credentialDescribe: (ref) => ctx.credentials.describe(ref),
    credentialSet: (ref, secret) => ctx.credentials.set(ref, secret),
    findEntry: () => {
      const editor = ctx.get?.("configEditor");
      if (editor === undefined || typeof editor.entries !== "function") return undefined;
      return editor.entries().find((entry) => {
        const options = entry.options ?? {};
        return String(entry.patchId ?? "") === deps.entryId
          || String(options.id ?? "") === deps.entryId
          || String(options.name ?? "") === deps.packageName;
      });
    }
  };
  const handler = async (endpoint, payload, _signal, peer) => {
    if (peer?.principal?.kind !== "owner") {
      return fail("ssh/forbidden", "SSH settings are available only to the owner principal.");
    }
    return dispatch(fullDeps, endpoint, payload);
  };
  // Connection owns the authenticated route, transport envelope validation,
  // cancellation and disposal. The browser client keeps its /ssh endpoints.
  connection.rpc.handle(RPC_CHANNEL, handler);
  return { ok: true };
}
