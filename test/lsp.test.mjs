/**
 * Remote language-server bridge: framing, one request, one exit.
 *
 * The real servers (pyright, clangd, gopls) are not installed on the lab hosts,
 * so the protocol is pinned against a controlled fake server that speaks the
 * same JSON-RPC framing. That checks exactly the part this plugin owns: spawn,
 * Content-Length headers, initialize/initialized/didOpen, one request, a clean
 * shutdown — plus the honest failures when a server is missing.
 */

import { mkdirSync, mkdtempSync, writeFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { request } from "./support/runner-process.mjs";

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

const FAKE_SERVER = String.raw`#!/usr/bin/env python3
import json, sys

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

def main():
    uri = None
    while True:
        message = read()
        if message is None:
            return
        method = message.get("method")
        if method == "initialize":
            write({"jsonrpc": "2.0", "id": message["id"], "result": {"capabilities": {"hoverProvider": True}}})
        elif method == "textDocument/didOpen":
            uri = message["params"]["textDocument"]["uri"]
        elif method == "textDocument/hover":
            write({"jsonrpc": "2.0", "id": message["id"], "result": {"contents": {"kind": "markdown", "value": "hover: def add(a, b) -> int"}}})
        elif method == "textDocument/definition":
            write({"jsonrpc": "2.0", "id": message["id"], "result": [{"uri": uri, "range": {"start": {"line": 0, "character": 4}, "end": {"line": 0, "character": 7}}}]})
        elif method == "textDocument/references":
            write({"jsonrpc": "2.0", "id": message["id"], "result": [
                {"uri": uri, "range": {"start": {"line": 0, "character": 0}, "end": {"line": 0, "character": 3}}},
                {"uri": uri, "range": {"start": {"line": 4, "character": 2}, "end": {"line": 4, "character": 5}}},
            ]})
        elif method == "shutdown":
            write({"jsonrpc": "2.0", "id": message["id"], "result": None})
        elif method == "exit":
            return
        elif "id" in message:
            write({"jsonrpc": "2.0", "id": message["id"], "result": None})

main()
`;

async function main() {
  const home = mkdtempSync(join(tmpdir(), "dsh-lsp-"));
  const workspace = join(home, "ws");
  mkdirSync(workspace, { recursive: true });
  try {
    const source = "def add(a, b):\n    return a + b\n\n\nvalue = add(1, 2)\n";
    writeFileSync(join(workspace, "mod.py"), source);
    const fake = join(workspace, "fake_lsp.py");
    writeFileSync(fake, FAKE_SERVER);
    const server = `python3 ${fake}`;

    const hover = await request(home, workspace, { op: "lsp", action: "hover", path: "mod.py", line: 1, character: 5, server });
    check("hover reaches the server", hover.ok === true && String(hover.result?.hover ?? "").includes("def add"), hover);
    check("hover reports the spawn command", Array.isArray(hover.result?.server) && hover.result.server[0] === "python3", hover.result?.server);

    const definition = await request(home, workspace, { op: "lsp", action: "definition", path: "mod.py", line: 5, character: 9, server });
    const target = definition.result?.locations?.[0];
    check("definition returns a location", definition.ok === true && definition.result?.count === 1, definition);
    check("definition is converted to a path and 1-based line",
      String(target?.path ?? "").endsWith("/mod.py") && target?.line === 1 && target?.character === 5, target);
    check("definition carries a preview line", String(target?.preview ?? "").includes("def add"), target);

    const references = await request(home, workspace, { op: "lsp", action: "references", path: "mod.py", line: 1, character: 5, server });
    check("references returns every location", references.ok === true && references.result?.count === 2, references);
    check("references keep their own lines",
      references.result?.locations?.[0]?.line === 1 && references.result?.locations?.[1]?.line === 5, references.result?.locations);

    const capabilities = await request(home, workspace, { op: "lsp", action: "capabilities" });
    check("capabilities lists known servers",
      capabilities.ok === true && (capabilities.result?.servers ?? []).some((row) => row.server === "pyright-langserver"), capabilities);
    check("capabilities says whether each server is installed",
      (capabilities.result?.servers ?? []).every((row) => typeof row.installed === "boolean"), capabilities.result?.servers);

    const missing = await request(home, workspace, { op: "lsp", action: "hover", path: "mod.py", line: 1, character: 1, server: "definitely-not-a-language-server" });
    check("a missing server is a typed unsupported error",
      missing.ok === false && missing.code === "REMOTE_UNSUPPORTED", missing);

    const unknown = await request(home, workspace, { op: "lsp", action: "rename", path: "mod.py" });
    check("an unknown action is rejected", unknown.ok === false && unknown.code === "REMOTE_INVALID_ARGUMENT", unknown);

    const outside = await request(home, workspace, { op: "lsp", action: "hover", path: "../../etc/passwd", server });
    check("a path outside the root is refused", outside.ok === false && outside.code === "REMOTE_SCOPE_DENIED", outside);

    const gone = await request(home, workspace, { op: "lsp", action: "hover", path: "missing.py", server });
    check("a missing file is a typed not-found", gone.ok === false && gone.code === "REMOTE_NOT_FOUND", gone);
  } finally {
    rmSync(home, { recursive: true, force: true });
  }

  console.log(`\nlsp: ${passed} passed, ${failed} failed`);
  if (failed > 0) {
    console.error(failures.join("\n"));
    process.exitCode = 1;
  }
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
