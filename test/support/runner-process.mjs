/**
 * Spawn the runner the way the host does (one JSON line in, one JSON line out)
 * for offline tests. HOME is redirected so state never touches the real ~/.dsh.
 */

import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";

export const RUNNER_PATH = fileURLToPath(new URL("../../runner/runner.py", import.meta.url));

export function request(home, workspace, payload, { timeoutMs = 20000, runner = RUNNER_PATH, env = {}, cwd } = {}) {
  return new Promise((resolve, reject) => {
    const child = spawn("python3", [runner, "request"], {
      cwd: cwd ?? home,
      env: { ...process.env, HOME: home, ...env },
      stdio: ["pipe", "pipe", "pipe"]
    });
    let stdout = "";
    let stderr = "";
    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      reject(new Error(`runner timeout: ${JSON.stringify(payload).slice(0, 200)}`));
    }, timeoutMs);
    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    child.stdout.on("data", (chunk) => { stdout += chunk; });
    child.stderr.on("data", (chunk) => { stderr += chunk; });
    child.on("error", (error) => {
      clearTimeout(timer);
      reject(error);
    });
    child.on("close", (code) => {
      clearTimeout(timer);
      const line = stdout.trim().split("\n").filter(Boolean).pop();
      if (line === undefined) {
        reject(new Error(`no response (exit ${code}): ${stderr}`));
        return;
      }
      try {
        resolve(JSON.parse(line));
      } catch {
        reject(new Error(`bad JSON (exit ${code}): ${line.slice(0, 300)} ${stderr}`));
      }
    });
    child.stdin.end(JSON.stringify({
      protocol: 1,
      workspace: "ws_chaos",
      roots: [workspace],
      writable_roots: [workspace],
      ...payload
    }) + "\n");
  });
}

export function opId(prefix) {
  return `${prefix}-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 10)}`;
}
