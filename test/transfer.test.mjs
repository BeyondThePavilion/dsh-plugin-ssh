/**
 * Offline transfer contract: chunked upload/download, resume, checksum, cancel.
 * The runner is exercised over its JSON protocol; no SSH.
 */

import { createHash, randomBytes } from "node:crypto";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { opId, request } from "./support/runner-process.mjs";

let passed = 0;
let failed = 0;
const failures = [];
const CHUNK = 1024 * 1024;

function check(name, condition, detail) {
  if (condition) {
    passed += 1;
    return;
  }
  failed += 1;
  failures.push(`${name}${detail === undefined ? "" : ` :: ${JSON.stringify(detail).slice(0, 700)}`}`);
  console.error(`✗ ${name}`, detail === undefined ? "" : detail);
}

function sha(buffer) {
  return createHash("sha256").update(buffer).digest("hex");
}

async function upload(home, ws, id, local, remotePath, extra = {}) {
  const data = readFileSync(local);
  const begin = await request(home, ws, {
    op: "transfer", sub: "begin", id, direction: "upload", path: remotePath, size: data.length, sha256: sha(data), ...extra
  });
  if (begin.ok !== true) return begin;
  let offset = begin.result?.offset ?? 0;
  while (offset < data.length) {
    const chunk = data.subarray(offset, offset + CHUNK);
    const write = await request(home, ws, {
      op: "transfer", sub: "write", id, offset, data: chunk.toString("base64")
    });
    if (write.ok !== true) return write;
    offset = write.result?.offset ?? offset + chunk.length;
  }
  return await request(home, ws, { op: "transfer", sub: "finish", id, sha256: sha(data) });
}

async function main() {
  const home = mkdtempSync(join(tmpdir(), "dsh-transfer-"));
  const ws = join(home, "ws");
  rmSync(ws, { recursive: true, force: true });
  const { mkdirSync, realpathSync } = await import("node:fs");
  mkdirSync(ws, { recursive: true });
  const root = realpathSync(ws);
  try {
    const source = join(home, "source.bin");
    const payload = randomBytes(2 * CHUNK + 12345);
    writeFileSync(source, payload);
    const sourceSha = sha(payload);

    const id = opId("tx");
    const finish = await upload(home, root, id, source, "target.bin");
    check("upload finish", finish.ok === true && finish.result?.sha256 === sourceSha, finish);
    check("upload version", finish.result?.version === `sha256:${sourceSha}`, finish.result?.version);
    check("target content", sha(readFileSync(join(root, "target.bin"))) === sourceSha);

    /* resume mid-way -------------------------------------------------- */
    const resumeId = opId("txr");
    const begin = await request(home, root, {
      op: "transfer", sub: "begin", id: resumeId, direction: "upload", path: "resume.bin", size: payload.length, sha256: sourceSha
    });
    check("resume begin", begin.ok === true, begin);
    const first = payload.subarray(0, CHUNK);
    const w1 = await request(home, root, { op: "transfer", sub: "write", id: resumeId, offset: 0, data: first.toString("base64") });
    check("resume first chunk", w1.ok === true && w1.result?.offset === CHUNK, w1);
    const again = await request(home, root, {
      op: "transfer", sub: "begin", id: resumeId, direction: "upload", path: "resume.bin", size: payload.length, sha256: sourceSha
    });
    check("resume reports offset", again.ok === true && again.result?.offset === CHUNK && again.result?.resumed === true, again);
    let offset = again.result.offset;
    while (offset < payload.length) {
      const chunk = payload.subarray(offset, offset + CHUNK);
      const written = await request(home, root, { op: "transfer", sub: "write", id: resumeId, offset, data: chunk.toString("base64") });
      if (written.ok !== true) break;
      offset = written.result.offset;
    }
    const resumed = await request(home, root, { op: "transfer", sub: "finish", id: resumeId, sha256: sourceSha });
    check("resumed finish", resumed.ok === true && sha(readFileSync(join(root, "resume.bin"))) === sourceSha, resumed);

    /* overwrite rules ------------------------------------------------- */
    const noVersion = await request(home, root, {
      op: "transfer", sub: "begin", id: opId("txo"), direction: "upload", path: "target.bin", size: 10, sha256: sha(Buffer.alloc(10))
    });
    check("upload requires version", noVersion.ok === false && noVersion.code === "REMOTE_VERSION_REQUIRED", noVersion);
    const overwrite = await upload(home, root, opId("txo2"), source, "target.bin", { overwrite: true });
    check("upload overwrite", overwrite.ok === true && overwrite.result?.replaced === true, overwrite);

    /* checksum mismatch ---------------------------------------------- */
    const badId = opId("txb");
    const badBegin = await request(home, root, { op: "transfer", sub: "begin", id: badId, direction: "upload", path: "bad.bin", size: 3, sha256: sha(Buffer.from("abc")) });
    await request(home, root, { op: "transfer", sub: "write", id: badId, offset: 0, data: Buffer.from("xyz").toString("base64") });
    const badFinish = await request(home, root, { op: "transfer", sub: "finish", id: badId, sha256: sha(Buffer.from("abc")) });
    check("checksum mismatch refused", badFinish.ok === false && badFinish.code === "REMOTE_CHECKSUM_MISMATCH", badFinish);
    check("bad target not created", existsSync(join(root, "bad.bin")) === false, "created");

    /* download ------------------------------------------------------- */
    const dlId = opId("txd");
    const dlBegin = await request(home, root, { op: "transfer", sub: "begin", id: dlId, direction: "download", path: "target.bin" });
    check("download begin", dlBegin.ok === true && dlBegin.result?.size === payload.length && dlBegin.result?.sha256 === sourceSha, dlBegin);
    const pieces = [];
    let readOffset = 0;
    while (readOffset < payload.length) {
      const chunk = await request(home, root, { op: "transfer", sub: "read", id: dlId, offset: readOffset, max_bytes: CHUNK });
      if (chunk.ok !== true) break;
      pieces.push(Buffer.from(chunk.result.data, "base64"));
      readOffset = chunk.result.next_offset;
      if (chunk.result.eof) break;
    }
    const assembled = Buffer.concat(pieces);
    check("download content", assembled.length === payload.length && sha(assembled) === sourceSha, { bytes: assembled.length });

    /* close after download ------------------------------------------- */
    const closed = await request(home, root, { op: "transfer", sub: "close", id: dlId });
    check("download close", closed.ok === true && closed.result?.closed === true, closed);
    const closedStatus = await request(home, root, { op: "transfer", sub: "status", id: dlId });
    check("closed transfer removed", closedStatus.ok === false && closedStatus.code === "REMOTE_NOT_FOUND", closedStatus);

    /* cancel --------------------------------------------------------- */
    const cancelId = opId("txc");
    await request(home, root, { op: "transfer", sub: "begin", id: cancelId, direction: "upload", path: "cancel.bin", size: 100, sha256: sha(Buffer.alloc(100)) });
    await request(home, root, { op: "transfer", sub: "write", id: cancelId, offset: 0, data: Buffer.alloc(50).toString("base64") });
    const cancelled = await request(home, root, { op: "transfer", sub: "cancel", id: cancelId });
    check("cancel", cancelled.ok === true && cancelled.result?.cancelled === true, cancelled);
    const statusAfter = await request(home, root, { op: "transfer", sub: "status", id: cancelId });
    check("cancelled status gone", statusAfter.ok === false && statusAfter.code === "REMOTE_NOT_FOUND", statusAfter);

    /* large upload uses a full hash ---------------------------------- */
    {
      const big = Buffer.alloc(65 * 1024 * 1024, 7);
      const bigPath = join(home, "big.bin");
      writeFileSync(bigPath, big);
      const bigId = opId("txbig");
      const bigFinish = await upload(home, root, bigId, bigPath, "big.bin");
      check("large upload finish", bigFinish.ok === true && bigFinish.result?.sha256 === sha(big), {
        ok: bigFinish.ok,
        code: bigFinish.code,
        message: bigFinish.message
      });
    }

    /* status --------------------------------------------------------- */
    const status = await request(home, root, { op: "transfer", sub: "status", id: id });
    check("status done", status.ok === true && status.result?.state === "done" && status.result?.offset === payload.length, status);
  } finally {
    rmSync(home, { recursive: true, force: true });
  }

  console.log(`\ntransfer: ${passed} passed, ${failed} failed`);
  if (failed > 0) {
    console.error(failures.join("\n"));
    process.exitCode = 1;
  }
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
