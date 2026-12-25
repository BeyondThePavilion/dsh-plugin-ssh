/**
 * Plugin-level smoke: run `apply()` with fake DSH services and call the tools
 * that used to be untestable in isolation (job status/kill, workspace status).
 * Catches registration-time schema errors and the closure mistakes that a
 * single live call exposed (a shadowed runtime name in ssh_job_status).
 */

import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { apply, EXPERIMENT_GUIDANCE } from "../lib/index.js";

let passed = 0;
let failed = 0;
const failures = [];

function check(name, condition, detail) {
  if (condition) {
    passed += 1;
    return;
  }
  failed += 1;
  failures.push(`${name}${detail === undefined ? "" : ` :: ${JSON.stringify(detail).slice(0, 700)}`}`);
  console.error(`✗ ${name}`, detail === undefined ? "" : detail);
}

function createFakeCtx() {
  const tools = new Map();
  const jobs = {
    started: [],
    start(spec) {
      const id = `fake-${jobs.started.length + 1}`;
      jobs.started.push({ id, spec });
      return id;
    },
    get() {
      return undefined;
    },
    kill() {
      return "requested";
    }
  };
  const timers = [];
  const promptSections = [];
  const ctx = {
    tools: {
      register(tool) {
        if (typeof tool?.name === "string") tools.set(tool.name, tool);
      }
    },
    timer: {
      timeout: (callback, ms) => {
        const handle = setTimeout(callback, ms);
        timers.push(handle);
        return () => clearTimeout(handle);
      },
      interval: () => () => {}
    },
    credentials: {
      describe: async () => ({ configured: false }),
      resolve: async () => undefined,
      set: async () => {}
    },
    webServer: {},
    connection: {},
    effect: (fn) => {
      try {
        const disposer = fn?.();
        return () => {
          try {
            disposer?.();
          } catch { /* already disposed */ }
        };
      } catch {
        return () => {};
      }
    },
    on: () => () => {},
    get: (name) => {
      if (name === "jobs") return jobs;
      if (name === "agents") return { get: () => undefined, list: () => [] };
      if (name === "subprocess") return undefined;
      if (name === "systemPrompt") {
        return {
          section(entry) { promptSections.push(entry); },
          getSectionOrder: () => 100
        };
      }
      return undefined;
    },
    logger: { info() {}, warn() {}, error() {} }
  };
  return { ctx, tools, jobs, timers, promptSections };
}

async function main() {
  const home = mkdtempSync(join(tmpdir(), "dsh-plugin-apply-"));
  const previousHome = process.env.DSH_HOME;
  process.env.DSH_HOME = home;
  const { ctx, tools, timers, promptSections } = createFakeCtx();
  const server = {
    id: "s1",
    name: "S1",
    host: "example.test",
    user: "u",
    port: 22,
    auth: "agent",
    credentialRef: "",
    route: "direct",
    gpuCommand: "",
    gpuBinary: "nvidia-smi",
    notes: ""
  };
  try {
    apply(ctx, {
      enabled: true,
      servers: [server],
      connectTimeoutMs: 5000,
      commandTimeoutMs: 15000,
      gpuCacheSeconds: 0,
      shellCommand: "bash -l",
      shellIdleMinutes: 30,
      useControlMaster: false,
      maxOutputBytes: 65536,
      pollIntervalSeconds: 2,
      maxBackgroundJobsPerSession: 4,
      remoteCacheMaxMb: 8
    });

    check("apply registers ssh tools", tools.has("ssh_run") && tools.has("ssh_exec_bg") && tools.has("ssh_hosts"), [...tools.keys()]);
    for (const name of ["ssh_batch", "ssh_job_log", "ssh_queue"]) {
      check(`apply registers ${name}`, tools.has(name), [...tools.keys()]);
    }
    for (const name of [
      "remote_workspace", "remote_read", "remote_write", "remote_edit", "remote_patch",
      "remote_grep", "remote_glob", "remote_list", "remote_fs", "remote_resource"
    ]) {
      check(`apply registers ${name}`, tools.has(name), [...tools.keys()]);
    }

    // Prompt sections: the long-task rule is always on; the optional
    // experiment-workflow guidance stays off unless config opts in.
    const baseConfig = {
      enabled: true,
      servers: [server],
      connectTimeoutMs: 5000,
      commandTimeoutMs: 15000,
      gpuCacheSeconds: 0,
      shellCommand: "bash -l",
      shellIdleMinutes: 30,
      useControlMaster: false,
      maxOutputBytes: 65536,
      pollIntervalSeconds: 2,
      maxBackgroundJobsPerSession: 4,
      remoteCacheMaxMb: 8
    };
    check("long-task prompt section is always registered",
      promptSections.some((s) => s.name === "ssh-remote-long-tasks"), promptSections.map((s) => s.name));
    check("experiment guidance is on by default (schema default)",
      EXPERIMENT_GUIDANCE.length > 200, EXPERIMENT_GUIDANCE.length);
    // Turning the switch off removes the guidance section.
    const off = createFakeCtx();
    apply(off.ctx, { ...baseConfig, experimentGuidance: false });
    check("experimentGuidance=false suppresses the guidance section",
      !off.promptSections.some((s) => s.name === "ssh-experiment-guidance")
      && off.promptSections.some((s) => s.name === "ssh-remote-long-tasks"), off.promptSections.map((s) => s.name));
    for (const timer of off.timers) clearTimeout(timer);
    check("guidance constant is project-agnostic", !/\/Users\/|\/home\d*\/|\b(?:\d{1,3}\.){3}\d{1,3}\b/.test(EXPERIMENT_GUIDANCE)
      && /worktree/.test(EXPERIMENT_GUIDANCE) && /tag/.test(EXPERIMENT_GUIDANCE), EXPERIMENT_GUIDANCE.slice(0, 120));

    // Applying the config as Config() would parse it (no explicit key) uses the default: on.
    const defaultCtx = createFakeCtx();
    apply(defaultCtx.ctx, baseConfig);
    check("apply() without experimentGuidance key still injects guidance (default true)",
      defaultCtx.promptSections.some((s) => s.name === "ssh-experiment-guidance" && s.text === EXPERIMENT_GUIDANCE), defaultCtx.promptSections.map((s) => s.name));
    for (const timer of defaultCtx.timers) clearTimeout(timer);

    // Opting in registers the guidance section with the generic text.
    const second = createFakeCtx();
    apply(second.ctx, { ...baseConfig, experimentGuidance: true });
    const guidance = second.promptSections.find((s) => s.name === "ssh-experiment-guidance");
    check("experimentGuidance=true injects the guidance section",
      guidance !== undefined && guidance.text === EXPERIMENT_GUIDANCE && promptSections.some((s) => s.name === "ssh-remote-long-tasks"), second.promptSections.map((s) => s.name));
    for (const timer of second.timers) clearTimeout(timer);

    // Custom project guidance replaces the generic text when both are set.
    const third = createFakeCtx();
    apply(third.ctx, { ...baseConfig, experimentGuidance: true, projectGuidance: "## 自定义项目规范\n- 产物根 /x/artifacts" });
    const custom = third.promptSections.find((s) => s.name === "ssh-experiment-guidance");
    check("projectGuidance overrides the built-in text", custom !== undefined && custom.text === "## 自定义项目规范\n- 产物根 /x/artifacts", custom?.text);
    for (const timer of third.timers) clearTimeout(timer);

    // Whitespace-only projectGuidance falls back to the built-in text.
    const fourth = createFakeCtx();
    apply(fourth.ctx, { ...baseConfig, experimentGuidance: true, projectGuidance: "   " });
    const fallback = fourth.promptSections.find((s) => s.name === "ssh-experiment-guidance");
    check("blank projectGuidance falls back to built-in guidance", fallback?.text === EXPERIMENT_GUIDANCE, fallback?.text);
    for (const timer of fourth.timers) clearTimeout(timer);

    const exec_ = { agent: { session: { id: "sess-test" } } };

    const status = await tools.get("remote_workspace").execute({ op: "status" }, exec_);
    check("workspace status without binding is honest", status.ok === true && status.bound === false, status);

    const jobsStatus = await tools.get("ssh_job_status").execute({}, exec_);
    check("ssh_job_status returns a result", jobsStatus.ok === true && Array.isArray(jobsStatus.jobs), jobsStatus);

    const kill = await tools.get("ssh_job_kill").execute({ job_id: "nope" }, exec_);
    check("ssh_job_kill unknown job is typed", kill.ok === false && kill.code === "unknown_job", kill);

    const batch = await tools.get("ssh_batch").execute({ server: "s1", members: [] }, exec_);
    check("ssh_batch refuses an empty member list", batch.ok === false && batch.code === "invalid_rule", batch);

    const log = await tools.get("ssh_job_log").execute({ job_id: "nope" }, exec_);
    check("ssh_job_log unknown job is typed", log.ok === false && log.code === "unknown_job", log);

    const execBg = await tools.get("ssh_exec_bg").execute({ server: "s1", command: "echo hi", mode: "attach" }, exec_);
    check("ssh_exec_bg attach path still fails honestly without subprocess", execBg.ok === false, execBg);
  } finally {
    for (const timer of timers) clearTimeout(timer);
    if (previousHome === undefined) delete process.env.DSH_HOME;
    else process.env.DSH_HOME = previousHome;
    rmSync(home, { recursive: true, force: true });
  }

  console.log(`\nplugin apply: ${passed} passed, ${failed} failed`);
  if (failed > 0) {
    console.error(failures.join("\n"));
    process.exitCode = 1;
  }
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
