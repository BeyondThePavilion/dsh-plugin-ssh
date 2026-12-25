/**
 * Live transfer smoke: upload/download a real file through `remote_transfer`,
 * with checksum verification on both directions.
 *
 *   DSH_SSH_LIVE=1 DSH_SSH_LIVE_SERVERS='[...]' node test/transfer.live.mjs
 */

import { createHash, randomBytes } from "node:crypto";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { registerRemoteTools } from "../lib/remote/tools.js";
import { runRemote } from "../lib/ssh.js";
import { createLocalSubprocess, createToolkit } from "./support/toolkit.mjs";

import { servers } from "./support/live-servers.mjs";

const liveHome = mkdtempSync(join(tmpdir(), "dsh-transfer-live-"));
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
const exec_ = { agent: { session: { id: "live-transfer" } } };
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

const sha = (buffer) => createHash("sha256").update(buffer).digest("hex");
const sh = (server, program) => runRemote(ctx, server, `${program}\n`, { timeoutMs: 60000, master: false });

for (const server of servers) {
  console.log(`\n=== ${server.id} ===`);
  const probe = await sh(server, 'printf "HOME=%s\\n" "$HOME"\nmkdir -p "$HOME/dsh-remote-smoke" && echo READY');
  if (probe.ok !== true) {
    check("ssh reachable", false, probe);
    continue;
  }
  const home = /HOME=(.+)/.exec(probe.stdout)?.[1]?.trim();
  const root = `${home}/dsh-remote-smoke`;
  const bind = await callTool("remote_workspace", { op: "bind", server: server.id, root, label: `transfer live ${server.id}` }, exec_);
  check("bind", bind.ok === true, bind);

  const payload = randomBytes(3 * 1024 * 1024 + 777);
  const local = join(liveHome, `upload-${server.id}.bin`);
  writeFileSync(local, payload);
  const expected = sha(payload);
  const remote = `transfer-${server.id}.bin`;

  const upload = await callTool("remote_transfer", {
    op: "upload", local_path: local, remote_path: remote, overwrite: true
  }, exec_);
  check("upload", upload.ok === true && upload.verified === true && upload.sha256 === expected, upload);
  check("upload version", upload.version === `sha256:${expected}`, upload.version);

  const again = await callTool("remote_transfer", {
    op: "upload", local_path: local, remote_path: remote
  }, exec_);
  check("overwrite without version refused", again.ok === false && again.code === "REMOTE_VERSION_REQUIRED", again);

  const status = await callTool("remote_transfer", { op: "status", transfer_id: upload.transfer_id }, exec_);
  check("status", status.ok === true && status.state === "done", status);

  const downloadPath = join(liveHome, `download-${server.id}.bin`);
  const download = await callTool("remote_transfer", {
    op: "download", remote_path: remote, local_path: downloadPath
  }, exec_);
  check("download", download.ok === true && download.verified === true, download);
  check("download content", existsSync(downloadPath) && sha(readFileSync(downloadPath)) === expected, { path: downloadPath });

  const stat = await callTool("remote_fs", { op: "stat", path: remote }, exec_);
  check("remote stat matches", stat.ok === true && stat.entries?.[0]?.version === `sha256:${expected}`, stat);
  await callTool("remote_fs", { op: "delete", path: remote, expected_version: stat.entries?.[0]?.version }, exec_);
  rmSync(local, { force: true });
  rmSync(downloadPath, { force: true });
}

console.log(`\ntransfer live: ${passed} passed, ${failed} failed`);
process.exitCode = failed > 0 ? 1 : 0;
rmSync(liveHome, { recursive: true, force: true });
