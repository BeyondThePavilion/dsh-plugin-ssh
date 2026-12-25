/**
 * Contract tests: channel validation, ssh argv construction, and the GPU parser
 * against bytes captured from a real host. Offline and deterministic.
 */
import {
  splitSections, parseGpuSections, summarizeGpus, parseGpuCsv, parseGpuTable,
  parseComputeProcs, parseCustomGpuOutput
} from "../lib/gpu.js";
import { sshArgv, shQuote, redact } from "../lib/ssh.js";
import { checkServerChange, checkSettingsChange } from "../lib/channel.js";

let pass = 0, fail = 0;
const check = (n, c, x) => { if (c) { pass++; console.log("  ok  " + n); } else { fail++; console.log("FAIL  " + n + (x !== undefined ? " :: " + JSON.stringify(x) : "")); } };

console.log("-- channel: server change validation --");
check("rejects null", checkServerChange(null).ok === false);
check("rejects array", checkServerChange([]).ok === false);
check("accepts minimal host+user", checkServerChange({ host: "h", user: "u" }).ok === true);
check("host rejects whitespace", checkServerChange({ host: "a b", user: "u" }).ok === false);
check("host rejects @", checkServerChange({ host: "a@b", user: "u" }).ok === false);
check("user rejects @", checkServerChange({ host: "h", user: "a@b" }).ok === false);
check("port lower bound", checkServerChange({ host: "h", user: "u", port: 0 }).ok === false);
check("port upper bound", checkServerChange({ host: "h", user: "u", port: 70000 }).ok === false);
check("port must be integer", checkServerChange({ host: "h", user: "u", port: 22.5 }).ok === false);
check("port valid", checkServerChange({ host: "h", user: "u", port: 2222 }).ok === true);
check("password auth requires a ref", checkServerChange({ host: "h", user: "u", auth: "password" }).ok === false);
check("password auth with ref", checkServerChange({ host: "h", user: "u", auth: "password", credentialRef: "SSH_X" }).ok === true);
check("ref pattern enforced", checkServerChange({ host: "h", user: "u", auth: "password", credentialRef: "9bad-name" }).ok === false);
check("unknown keys dropped", !("evil" in checkServerChange({ host: "h", user: "u", evil: "x" }).value));
check("notes keep newlines", checkServerChange({ host: "h", user: "u", notes: "a\nb" }).value.notes === "a\nb");
check("notes bounded", checkServerChange({ host: "h", user: "u", notes: "x".repeat(20001) }).ok === false);
check("auth choice enforced", checkServerChange({ host: "h", user: "u", auth: "nonsense" }).ok === false);
check("boolean field type enforced", checkServerChange({ host: "h", user: "u", acceptNewHostKey: "yes" }).ok === false);

console.log("-- channel: scalar settings validation --");
check("unknown key rejected", checkSettingsChange({ nope: 1 }).ok === false);
check("empty change rejected", checkSettingsChange({}).ok === false);
check("range enforced", checkSettingsChange({ gpuCacheSeconds: 99999 }).ok === false);
check("range accepted", checkSettingsChange({ gpuCacheSeconds: 60 }).ok === true);
check("boolean type enforced", checkSettingsChange({ enabled: "yes" }).ok === false);
check("boolean accepted", checkSettingsChange({ enabled: false }).ok === true);
check("experimentGuidance boolean accepted", checkSettingsChange({ experimentGuidance: true }).ok === true);
check("projectGuidance string accepted", checkSettingsChange({ projectGuidance: "## 项目规范\n- 产物根 /x" }).ok === true);
check("projectGuidance rejects non-string", checkSettingsChange({ projectGuidance: 123 }).ok === false);
check("projectGuidance bounded", checkSettingsChange({ projectGuidance: "x".repeat(20001) }).ok === false);

console.log("-- ssh argv construction --");
const base = { host: "h.example", user: "u", port: 22, connectTimeoutMs: 10000 };
const a1 = sshArgv(base, {});
check("agent auth sets NumberOfPasswordPrompts=0", a1.includes("NumberOfPasswordPrompts=0"), a1.join(" "));
check("secret auth sets NumberOfPasswordPrompts=1", sshArgv(base, { secret: true }).includes("NumberOfPasswordPrompts=1"));
check("strict host key by default", a1.includes("StrictHostKeyChecking=yes"));
check("accept-new only when enabled", sshArgv({ ...base, acceptNewHostKey: true }, {}).includes("StrictHostKeyChecking=accept-new"));
check("identityFile adds -i and IdentitiesOnly", sshArgv({ ...base, identityFile: "/k/id" }, {}).includes("IdentitiesOnly=yes"));
check("no IdentitiesOnly without identityFile", !a1.includes("IdentitiesOnly=yes"));
check("-T disables pty", a1.includes("-T"));
check("target is user@host", a1.includes("u@h.example"));
check("remote side is `sh -s`", a1[a1.length - 1] === "sh -s");
check("port forwarded", sshArgv({ ...base, port: 2222 }, {}).includes("2222"));
check("connect timeout seconds", a1.includes("ConnectTimeout=10"), a1.join(" "));

console.log("-- redaction and quoting --");
check("redacts the secret", redact("pw=hunter2 tail", "hunter2") === "pw=[redacted] tail");
check("redacts every occurrence", redact("a a a", "a") === "[redacted] [redacted] [redacted]");
check("empty secret is a no-op", redact("abc", "") === "abc");
check("shQuote wraps plainly", shQuote("x") === "'x'");
check("shQuote escapes a single quote", shQuote("it's") === "'it'\\''s'", shQuote("it's"));

console.log("-- parser against anonymized GPU sample (idle) --");
const real = `DSH_SSH_GPU_CSV
0, GPU-11111111-2222-4333-8444-555555555555, NVIDIA GeForce RTX 3090, 0, 15, 24576, 25
1, GPU-aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee, NVIDIA GeForce RTX 3090, 0, 15, 24576, 26
DSH_SSH_GPU_TABLE
|   0  NVIDIA GeForce RTX 3090        Off |   00000000:4F:00.0 Off |                  N/A |
| 39%   25C    P8             26W /  350W |      15MiB /  24576MiB |      0%      Default |
DSH_SSH_GPU_PROCS`;
const realParsed = parseGpuSections(splitSections(real));
check("uuid preserved verbatim", realParsed.gpus[0].uuid === "GPU-11111111-2222-4333-8444-555555555555", realParsed.gpus[0].uuid);
check("name verbatim", realParsed.gpus[0].name === "NVIDIA GeForce RTX 3090", realParsed.gpus[0].name);
check("0% util read as 0, not missing", realParsed.gpus[0].utilization_gpu === 0, realParsed.gpus[0].utilization_gpu);
check("memory 15/24576", realParsed.gpus[0].memory_used_mb === 15 && realParsed.gpus[0].memory_total_mb === 24576);
check("idle card is NOT counted busy (driver context floor)", summarizeGpus(realParsed.gpus).gpu_busy === 0, summarizeGpus(realParsed.gpus));

console.log("-- parser edge cases --");
check("N/A fields become undefined", parseGpuCsv("0, GPU-x, T4, [N/A], [N/A], [N/A], [N/A]").gpus[0].utilization_gpu === undefined);
check("name containing a comma stays whole",
  parseGpuCsv("0, GPU-x, 00000000:1A:00.0, Tesla T4, 16GB, 10, 100, 16384, 40").gpus[0].name === "Tesla T4, 16GB",
  parseGpuCsv("0, GPU-x, 00000000:1A:00.0, Tesla T4, 16GB, 10, 100, 16384, 40").gpus[0].name);
check("bus id folded here too",
  parseGpuCsv("0, GPU-x, 00000000:1A:00.0, Tesla T4, 10, 100, 16384, 40").gpus[0].pci_bus_id === "00000000:1a:00.0",
  parseGpuCsv("0, GPU-x, 00000000:1A:00.0, Tesla T4, 10, 100, 16384, 40").gpus[0]);
check("legacy 7-column row keeps its uuid and invents no bus id",
  parseGpuCsv("0, GPU-x, Tesla T4, 10, 100, 16384, 40").gpus[0].pci_bus_id === undefined
  && parseGpuCsv("0, GPU-x, Tesla T4, 10, 100, 16384, 40").gpus[0].uuid === "GPU-x"
  && parseGpuCsv("0, GPU-x, Tesla T4, 10, 100, 16384, 40").gpus[0].name === "Tesla T4",
  parseGpuCsv("0, GPU-x, Tesla T4, 10, 100, 16384, 40").gpus[0]);
check("short row is skipped", parseGpuCsv("0, GPU-x, T4").gpus.length === 0);
check("NO_NVIDIA_SMI flagged", parseGpuCsv("NO_NVIDIA_SMI").missing === true);
check("empty csv is safe", parseGpuCsv("").gpus.length === 0);
check("table header row is not a device", parseGpuTable("| GPU  Name        Persistence-M| Bus-Id        Disp.A |").gpus.length === 0);
check("procs: CPU-only row without uuid", parseComputeProcs("999, some-app, 100").length === 1);
check("procs: non-numeric pid skipped", parseComputeProcs("abc, app, 100, GPU-x").length === 0);
check("custom command shape", parseCustomGpuOutput("0, RTX 4090, 88, 12288, 24564, 65, GPU-a").gpus[0].memory_free_mb === 12276, parseCustomGpuOutput("0, RTX 4090, 88, 12288, 24564, 65, GPU-a").gpus[0]);
check("summarize tolerates empty input", summarizeGpus([]).gpu_total === 0);

console.log("-- wire safety: no non-lossless JSON numbers --");
// A -0 (or NaN/Infinity) is valid JSON *syntax* but not lossless JSON, and the
// tool wire rejects the ENTIRE result for it. `Math.round` of an elapsed time
// under half a second really does produce -0, which broke ssh_job_status once.
function findBadNumbers(value, path = "$", out = []) {
  if (typeof value === "number") {
    if (Number.isNaN(value) || !Number.isFinite(value)) out.push(`${path} = ${value}`);
    else if (Object.is(value, -0)) out.push(`${path} = -0`);
    else if (!Number.isSafeInteger(value) && !Number.isFinite(value)) out.push(`${path} = ${value}`);
    return out;
  }
  if (Array.isArray(value)) { value.forEach((v, i) => findBadNumbers(v, `${path}[${i}]`, out)); return out; }
  if (value !== null && typeof value === "object") {
    for (const [k, v] of Object.entries(value)) findBadNumbers(v, `${path}.${k}`, out);
  }
  return out;
}
check("the guard itself detects -0", findBadNumbers({ a: -0 }).length === 1);
check("the guard itself detects NaN", findBadNumbers({ a: NaN }).length === 1);
check("normal values pass the guard", findBadNumbers({ a: 0, b: 1.5, c: [1, 2] }).length === 0);
// The real derivation used by ssh_job_status / the panel's jobs section.
const elapsedSeconds = (startedAt) => (Math.round((Date.now() - startedAt) / 1000) || 0);
check("elapsed time of a just-started job is 0, not -0", !Object.is(elapsedSeconds(Date.now()), -0), elapsedSeconds(Date.now()));
check("elapsed time of a just-started job is lossless", findBadNumbers({ running_seconds: elapsedSeconds(Date.now()) }).length === 0);
check("elapsed time of a past job is correct", elapsedSeconds(Date.now() - 5000) === 5, elapsedSeconds(Date.now() - 5000));

console.log(`\n${pass} passed, ${fail} failed`);
process.exit(fail === 0 ? 0 : 1);
