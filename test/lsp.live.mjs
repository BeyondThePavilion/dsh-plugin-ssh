/**
 * Live language-server smoke against a real server.
 *
 * To avoid requiring pyright, clangd or gopls, this suite runs a controlled
 * fake server **on the remote host** and drives the real `remote_lsp` tool
 * through SSH: the part that is actually ours (spawn, framing, initialize,
 * didOpen, one request, shutdown) is verified end to end. It also records what
 * the host really has in `capabilities`.
 *
 *   DSH_SSH_LIVE=1 DSH_SSH_LIVE_SERVERS='[...]' node test/lsp.live.mjs
 */

import { registerRemoteTools } from "../lib/remote/tools.js";
import { runRemote } from "../lib/ssh.js";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createLocalSubprocess, createToolkit } from "./support/toolkit.mjs";

import { servers } from "./support/live-servers.mjs";

const liveHome = mkdtempSync(join(tmpdir(), "dsh-live-lsp-"));
process.env.DSH_HOME = liveHome;
const subprocess = createLocalSubprocess();
const { ctx, callTool } = createToolkit({ subprocess });
registerRemoteTools({
  ctx,
  config: { servers, useControlMaster: false, commandTimeoutMs: 60000 },
  findServer: (key) => servers.find((server) => server.id === key || server.name === key),
  resolveSecret: async () => ({ secret: undefined }),
  serversNow: () => servers,
  log: ctx.logger
});
const exec_ = { agent: { session: { id: "live-lsp" } } };
let passed = 0;
let failed = 0;

function check(name, condition, detail) {
  if (condition) {
    passed += 1;
    console.log(`  ✓ ${name}`);
    return;
  }
  failed += 1;
  console.error(`  ✗ ${name}`, detail === undefined ? "" : JSON.stringify(detail).slice(0, 900));
}

const sh = (server, program) => runRemote(ctx, server, `${program}\n`, { timeoutMs: 60000, master: false });

const FAKE_SERVER = String.raw`import json, sys

def read():
    length = None
    while True:
        line = sys.stdin.buffer.readline()
        if not line:
            return None
        if line in (b"\r\n", b"\n"):
            break
        if line.lower().startswith(b"content-length:"):
            length = int(line.split(b":", 1)[1].strip())
    return json.loads(sys.stdin.buffer.read(length).decode("utf-8"))

def write(message):
    body = json.dumps(message).encode("utf-8")
    sys.stdout.buffer.write(b"Content-Length: %d\r\n\r\n" % len(body) + body)
    sys.stdout.buffer.flush()

uri = None
while True:
    message = read()
    if message is None:
        break
    method = message.get("method")
    if method == "initialize":
        write({"jsonrpc": "2.0", "id": message["id"], "result": {"capabilities": {"hoverProvider": True}}})
    elif method == "textDocument/didOpen":
        uri = message["params"]["textDocument"]["uri"]
    elif method == "textDocument/hover":
        write({"jsonrpc": "2.0", "id": message["id"], "result": {"contents": {"kind": "markdown", "value": "hover: def add(a, b) -> int"}}})
    elif method == "textDocument/definition":
        write({"jsonrpc": "2.0", "id": message["id"], "result": [{"uri": uri, "range": {"start": {"line": 0, "character": 4}, "end": {"line": 0, "character": 7}}}]})
    elif method == "shutdown":
        write({"jsonrpc": "2.0", "id": message["id"], "result": None})
    elif method == "exit":
        break
    elif "id" in message:
        write({"jsonrpc": "2.0", "id": message["id"], "result": None})
`;

for (const server of servers) {
  console.log(`\n=== ${server.id} (${server.user}@${server.host}) ===`);
  const probe = await sh(server, 'printf "HOME=%s\\n" "$HOME"\nmkdir -p "$HOME/dsh-remote-smoke" && echo READY');
  if (probe.ok !== true) {
    check("ssh reachable", false, probe);
    continue;
  }
  const home = /HOME=(.+)/.exec(probe.stdout)?.[1]?.trim();
  const root = `${home}/dsh-remote-smoke`;
  const stamp = Date.now();

  const bound = await callTool("remote_workspace", { op: "bind", server: server.id, root, label: `lsp live ${server.id}` }, exec_);
  check("bind", bound.ok === true, bound);
  if (bound.ok !== true) continue;

  const fakeName = `fake-lsp-${stamp}.py`;
  const modName = `lsp-mod-${stamp}.py`;
  const fakeAbsolute = `${root}/${fakeName}`;
  const fakeWrite = await callTool("remote_write", { path: fakeName, content: FAKE_SERVER }, exec_);
  check("fake server written remotely", fakeWrite.ok === true, fakeWrite);
  const modWrite = await callTool("remote_write", {
    path: modName,
    content: "def add(a, b):\n    return a + b\n\n\nvalue = add(1, 2)\n"
  }, exec_);
  check("python file written remotely", modWrite.ok === true, modWrite);

  const hover = await callTool("remote_lsp", {
    op: "hover", path: modName, line: 1, character: 5, server: `python3 ${fakeAbsolute}`
  }, exec_);
  check("hover crosses the SSH boundary", hover.ok === true
    && String(hover.hover ?? "").includes("def add"), hover);
  check("hover reports the spawn command", Array.isArray(hover.server) && hover.server[0] === "python3", hover.server);

  const definition = await callTool("remote_lsp", {
    op: "definition", path: modName, line: 5, character: 9, server: `python3 ${fakeAbsolute}`
  }, exec_);
  const target = definition.locations?.[0];
  check("definition returns a location", definition.ok === true && definition.count === 1, definition);
  check("definition is a workspace path with a preview",
    String(target?.path ?? "").endsWith(`/${modName}`) && target?.line === 1
      && String(target?.preview ?? "").includes("def add"), target);

  const missing = await callTool("remote_lsp", {
    op: "hover", path: modName, line: 1, character: 1, server: "definitely-not-a-language-server"
  }, exec_);
  check("a missing server is a typed error", missing.ok === false && missing.code === "REMOTE_UNSUPPORTED", missing);

  const capabilities = await callTool("remote_lsp", { op: "capabilities" }, exec_);
  check("capabilities probe answers", capabilities.ok === true
    && Array.isArray(capabilities.servers) && capabilities.servers.length > 0, capabilities);
  const installed = (capabilities.servers ?? []).filter((row) => row.installed).map((row) => row.server);
  console.log(`  installed servers: ${installed.length === 0 ? "(none)" : installed.join(", ")}`);

  const cleanup = await callTool("remote_fs", {
    op: "delete", path: fakeName, expected_version: fakeWrite.version
  }, exec_);
  const cleanupMod = await callTool("remote_fs", {
    op: "delete", path: modName, expected_version: modWrite.version
  }, exec_);
  check("cleanup", cleanup.ok === true && cleanupMod.ok === true, { cleanup, cleanupMod });
}

console.log(`\nlsp live: ${passed} passed, ${failed} failed`);
process.exitCode = failed > 0 ? 1 : 0;
rmSync(liveHome, { recursive: true, force: true });
