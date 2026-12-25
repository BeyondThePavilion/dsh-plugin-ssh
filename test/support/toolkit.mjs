/**
 * Test-only host harness: a tiny `ctx.subprocess` replacement and a tool
 * capture registry, so `remote_*` tools can be driven without the DSH host.
 */

import { spawn } from "node:child_process";

/**
 * The subset of the DSH subprocess service `runRemote` depends on, backed by a
 * local child process. `argv` is already complete (the system ssh client), so
 * this is a faithful transport for live tests too.
 */
export function createLocalSubprocess() {
  return {
    spawn({ argv, cwd, stdio = {}, env, signal }) {
      const child = spawn(argv[0], argv.slice(1), {
        cwd,
        env: env ?? process.env,
        stdio: ["pipe", "pipe", "pipe"]
      });
      const outMax = Math.max(4096, Number(stdio.stdout?.maxBytes ?? 262144));
      const errMax = Math.max(4096, Number(stdio.stderr?.maxBytes ?? 65536));
      let stdout = "";
      let stderr = "";
      let outLossy = false;
      let errLossy = false;
      child.stdout.on("data", (chunk) => {
        const text = Buffer.from(chunk).toString("utf8");
        if (Buffer.byteLength(stdout, "utf8") + Buffer.byteLength(text, "utf8") <= outMax) stdout += text;
        else outLossy = true;
      });
      child.stderr.on("data", (chunk) => {
        const text = Buffer.from(chunk).toString("utf8");
        if (Buffer.byteLength(stderr, "utf8") + Buffer.byteLength(text, "utf8") <= errMax) stderr += text;
        else errLossy = true;
      });
      if (stdio.stdin?.data !== undefined) child.stdin.end(stdio.stdin.data);
      else child.stdin.end();
      if (signal !== undefined) {
        if (signal.aborted) child.kill("SIGTERM");
        else signal.addEventListener("abort", () => {
          try {
            child.kill("SIGTERM");
          } catch { /* already gone */ }
        }, { once: true });
      }
      const done = new Promise((resolve) => {
        child.on("close", (code, sig) => resolve({ exitCode: code, signal: sig }));
      });
      return {
        done,
        collected: {
          stdout: { readFrom: () => ({ text: stdout, lossy: outLossy }) },
          stderr: { readFrom: () => ({ text: stderr, lossy: errLossy }) }
        },
        stdout: child.stdout,
        stderr: child.stderr,
        terminate: () => {
          try {
            child.kill("SIGTERM");
          } catch { /* already gone */ }
        }
      };
    }
  };
}

/** A fake context that captures registered tools. */
export function createToolkit({ subprocess } = {}) {
  const tools = new Map();
  const ctx = {
    tools: {
      register(tool) {
        if (typeof tool?.name === "string") tools.set(tool.name, tool);
      }
    },
    get(name) {
      if (name === "subprocess") return subprocess;
      return undefined;
    },
    logger: {
      info() {},
      warn() {},
      error() {}
    }
  };
  return {
    ctx,
    tools,
    async callTool(name, args, exec_ = { agent: { session: { id: "test-session" } } }) {
      const tool = tools.get(name);
      if (tool === undefined) throw new Error(`tool not registered: ${name}`);
      return await tool.execute(args, exec_);
    }
  };
}
