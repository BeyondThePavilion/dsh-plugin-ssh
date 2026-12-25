/**
 * Panel layout contract: render the client half once, offline.
 *
 * The right-sidebar seat wraps a tab body in `height:100%; overflow:hidden`
 * (ui-sidebar-right `.tabBody`) and adds no padding, so a body that only stacks
 * rows is clipped with no scrollbar. This suite pins the fix: the root fills the
 * seat and clips, the head row owns the edge padding, and the body is the one
 * scroll container with a styled scrollbar. It also renders the remote-workspace
 * view with drafts, provenance and an alert so the new code path is exercised,
 * not just parsed.
 *
 * No browser and no DSH runtime: the bundle's own `window.__ModuleLoader__`
 * entry is executed in a vm context with a tiny React that records the tree.
 */

import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import vm from "node:vm";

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

/* ---------------- minimal React, enough for one render ---------------- */

const Fragment = Symbol("Fragment");
let hookIndex = 0;
const forced = new Map();
const effects = [];

function createElement(type, props, ...children) {
  return {
    type,
    props: props ?? {},
    children: children.flat(Infinity).filter((child) => child !== null && child !== undefined && child !== false),
  };
}

const React = {
  Fragment,
  createElement,
  useState(initial) {
    const index = hookIndex;
    hookIndex += 1;
    const value = forced.has(index) ? forced.get(index) : initial;
    return [value, () => {}];
  },
  useEffect(effect) {
    effects.push(effect);
  },
};

/* ---------------- load the bundle the way the page does ---------------- */

const source = readFileSync(fileURLToPath(new URL("../lib/client.js", import.meta.url)), "utf8");
const registrations = [];

const clientCtx = {
  slots: {
    inject: (_key, factory) => factory(),
    register: (options, component) => {
      registrations.push({ options, component });
      return () => {};
    },
  },
  sidebarRightTabs: { register: () => () => {} },
  sidebarRight: {},
};

const sandbox = {
  window: {
    __ModuleLoader__: {
      load(spec) {
        const api = spec.factory((name) => {
          if (name === "react") return React;
          throw new Error(`unexpected require(${name})`);
        });
        api.apply(clientCtx);
      },
    },
  },
  document: { baseURI: "http://127.0.0.1:1/" },
  // The loader effect fires a fetch we never resolve: this suite inspects the
  // first paint, and a pending request must not throw.
  fetch: () => new Promise(() => {}),
  setTimeout,
  clearInterval,
  console,
  URL,
};
sandbox.globalThis = sandbox;

try {
  vm.runInContext(source, vm.createContext(sandbox), { filename: "client.js" });
  check("bundle loads and applies", registrations.length > 0, registrations.length);
} catch (error) {
  check("bundle loads and applies", false, String(error?.stack ?? error));
}

const panelReg = registrations.find((entry) => entry.options?.name === "sidebar.right.pane.tab");
check("panel body is registered for the right sidebar", panelReg !== undefined, registrations.map((r) => r.options?.name));

function render(force) {
  forced.clear();
  for (const [key, value] of force ?? []) forced.set(key, value);
  hookIndex = 0;
  effects.length = 0;
  return panelReg.component();
}

/** Expand function components so their output can be inspected (none use hooks). */
function flatten(node) {
  if (node === null || node === undefined || node === false) return [];
  if (Array.isArray(node)) return node.flatMap(flatten);
  if (typeof node !== "object") return [node];
  if (typeof node.type === "function") return flatten(node.type(node.props));
  return [node, ...(node.children ?? []).flatMap(flatten)];
}

function collect(tree, predicate) {
  return flatten(tree).filter((node) => node !== null && typeof node === "object" && predicate(node));
}

function text(tree) {
  return flatten(tree).filter((node) => typeof node === "string").join(" ");
}

/* ---------------- first paint: the layout contract ---------------- */

console.log("-- panel layout --");
const tree = render();
check("panel renders", tree !== null && typeof tree === "object", String(tree));
const root = tree;
check("root fills the seat", root.props?.style?.height === "100%" && root.props?.style?.minHeight === 0, root.props?.style);
check("root clips instead of overflowing", root.props?.style?.overflow === "hidden", root.props?.style?.overflow);
check("root is border-box", root.props?.style?.boxSizing === "border-box");

const styleElements = collect(tree, (node) => node.type === "style");
const css = styleElements.map((node) => node.children.join("")).join("\n");
check("scrollbar css is rendered with the panel", css.includes(".ssh-panel-scroll") && css.includes("::-webkit-scrollbar-thumb"), css.slice(0, 200));

const heads = collect(tree, (node) => node.props?.style?.padding === "12px 14px 10px");
check("head row keeps the panel off the edges", heads.length === 1, heads.length);
check("head row does not scroll with the content", heads[0]?.props?.style?.flex === "0 0 auto", heads[0]?.props?.style);

const body = collect(tree, (node) => node.props?.className === "ssh-panel-scroll");
check("body is the one scroll container", body.length === 1, body.length);
check("body scrolls vertically", body[0]?.props?.style?.overflowY === "auto", body[0]?.props?.style);
check("body is padded", body[0]?.props?.style?.padding === "12px 14px 16px", body[0]?.props?.style?.padding);
check("body can shrink below its content", body[0]?.props?.style?.minHeight === 0 && body[0]?.props?.style?.flex === "1 1 auto", body[0]?.props?.style);

const labels = text(heads[0] ?? tree);
check("three views are reachable", ["显卡占用", "远程工作区", "使用说明"].every((label) => labels.includes(label)), labels);

console.log("-- gpu view --");
const gpuTree = render([[1, {
  servers: [{
    server_id: "s1",
    server_name: "gpu-demo",
    host: "gpu.example.org",
    connected: true,
    summary: { gpu_total: 1, gpu_idle: 1, gpu_busy: 0, utilization_avg: 0 },
    gpus: [{ index: 0, name: "RTX 4090", utilization_gpu: 0, memory_used_mb: 0, memory_total_mb: 24576, temperature_c: 30 }],
  }],
}]]);
const hscroll = collect(gpuTree, (node) => node.props?.className === "ssh-panel-hscroll");
check("a narrow pane scrolls the table instead of clipping it", hscroll.length === 1, hscroll.length);
check("the table is inside its scroll container", collect(hscroll[0], (node) => node.type === "table").length === 1);
check("gpu rows still render", text(gpuTree).includes("RTX 4090") && text(gpuTree).includes("gpu-demo"), text(gpuTree).slice(0, 200));

/* ---------------- workspace view with real-shaped data ---------------- */

console.log("-- workspace view --");
// Hook order in GpuPanel: tick, data, error, busy, view, servers, jobs,
// remote, queue, remoteError, auto, lastAt.
const workspaceTree = render([
  [4, "workspace"],
  [8, {
    servers: [{
      server_id: "s1",
      server_name: "gpu-demo",
      ok: true,
      counts: { pending: 1, running: 1, done: 5 },
      tasks: [
        { task_id: "t-run", label: "train-run", state: "running", bucket: "running", cards: [{ index: 2 }], gpu_mode: "exclusive", peak_mb: 7100 },
        { task_id: "t-wait", label: "queue-wait", state: "queued", bucket: "pending", position: 1, reason: "独占需要 1 张完全空闲的卡", gpu_mode: "exclusive" },
      ],
    }],
    at: "2026-12-12T03:02:00.000Z",
  }],
  [6, [{
    job_id: "j1",
    label: "train.py",
    status: "running",
    server_id: "s1",
    running_seconds: 12,
    metrics: { step: 1200, values: { loss: 0.4237, lr: 0.0001 } },
  }]],
  [7, {
    workspaces: [{
      workspace_id: "ws-abcdef1234",
      server: "s1",
      server_name: "gpu-demo",
      root: "/home/demo/proj",
      label: "gpu-demo:/home/demo/proj",
      session: "abc123def456ghi789",
      created: "2026-12-12T03:00:00.000Z",
      drafts: [{ id: "ob-01M9K9G26RKCQ59E3D926M1HVY", paths: ["src/a.txt"], created: "2026-12-12T03:01:00.000Z" }],
    }],
    archived_hidden: 3,
    jobs: [{
      job_id: "j1",
      server_id: "s1",
      provenance: { head: "abcdef1234567890", dirty: { staged: 1, unstaged: 0, untracked: 2 } },
      alerts: [{ kind: "loss-nan", line: "loss nan at step 12", count: 2 }],
    }],
    gpu_queue: [
      { kind: "queued", id: "gq-01TESTQUEUE", server_id: "s1", label: "queued-run", mode: "exclusive", vram_mb: 0, count: 1, position: 2, reason: "独占需要 1 张完全空闲的卡" },
      { kind: "running", job_id: "ssh-test", server_id: "s1", label: "running-run", mode: "shared", vram_mb: 8000, cards: [{ index: 3 }], usage: { peak_mb: 7100, samples: 4, shared: true } },
    ],
    recent: [{
      op_id: "op-1",
      kind: "fs.write",
      path: "src/a.txt",
      state: "applied",
      server_id: "s1",
      ts: "2026-12-12T03:01:30.000Z",
      duration_ms: 42,
    }],
    at: "2026-12-12T03:02:00.000Z",
  }],
  [12, { used: 2, max: 8 }],
]);
const workspaceText = text(workspaceTree);
check("workspace view names the server and root", workspaceText.includes("gpu-demo") && workspaceText.includes("/home/demo/proj"), workspaceText.slice(0, 300));
check("pending drafts are listed with their apply hint", workspaceText.includes("ob-01M9K9G26RKCQ59E3D926M1HVY") && workspaceText.includes("remote_patch outbox_id="), workspaceText.slice(0, 500));
check("job provenance is shown", workspaceText.includes("HEAD abcdef12") && workspaceText.includes("3 个改动文件"), workspaceText);
check("alerts are surfaced once per kind with a count", workspaceText.includes("loss-nan") && workspaceText.includes("×2"), workspaceText);
check("running job keeps its live row", workspaceText.includes("train.py") && workspaceText.includes("12s"), workspaceText);
check("a running job shows its newest step and loss", workspaceText.includes("step 1200")
  && workspaceText.includes("loss=0.4237"), workspaceText);
check("a bound workspace can be re-checked in place", workspaceText.includes("重连"), workspaceText);
const unbindButtons = collect(workspaceTree, (node) => node.type === "button" && flatten(node).includes("解绑"));
check("a bound workspace can be unbound from the panel", unbindButtons.length === 1 && unbindButtons[0].props?.title === "只删除这条绑定记录，不删远端文件", unbindButtons.map((node) => node.props));
check("archived-session bindings are hidden with a one-click prune", workspaceText.includes("已归档会话") && workspaceText.includes("清理归档绑定") && workspaceText.includes("3 条"), workspaceText.slice(0, 800));
check("recent operations are listed with their outcome", workspaceText.includes("最近操作")
  && workspaceText.includes("fs.write") && workspaceText.includes("applied"), workspaceText);
check("the GPU queue is shown with position, reason and how to cancel", workspaceText.includes("GPU 队列")
  && workspaceText.includes("gq-01TESTQUEUE") && workspaceText.includes("ssh_job_kill")
  && workspaceText.includes("第 2 位") && workspaceText.includes("等待：独占需要"), workspaceText);
check("a running GPU job shows its card and sampled peak", workspaceText.includes("running-run")
  && workspaceText.includes("#3") && workspaceText.includes("峰值 7100MB"), workspaceText);
check("the server broker queue splits running and pending tasks",
  workspaceText.includes("服务器队列（执行中 / 排队中）")
    && workspaceText.includes("执行中 1 · 排队中 1")
    && workspaceText.includes("train-run") && workspaceText.includes("queue-wait"), workspaceText);
check("a pending server task shows position and wait reason",
  workspaceText.includes("第 1 位") && workspaceText.includes("等待：独占需要 1 张完全空闲的卡"), workspaceText);
check("a running server task shows its card, mode and peak memory",
  workspaceText.includes("#2") && workspaceText.includes("独占") && workspaceText.includes("峰值 7100MB"), workspaceText);

/* ---------------- session slots and per-job output affordance ----------- */
check("the workspace panel shows the session concurrency slot usage",
  workspaceText.includes("会话名额 2/8"), workspaceText);
const outputButtons = collect(workspaceTree, (node) => node.type === "button" && typeof node.children?.[0] === "string" && node.children[0].includes("输出"));
check("each mirrored job row offers an output viewer toggle", outputButtons.length >= 1, outputButtons.map((b) => b.children?.[0]));
check("the hints point at ssh_job_log for the full log", workspaceText.includes("ssh_job_log"), workspaceText);

console.log(`\n${passed} passed, ${failed} failed`);
if (failed > 0) {
  for (const line of failures) console.error(`- ${line}`);
  process.exit(1);
}
