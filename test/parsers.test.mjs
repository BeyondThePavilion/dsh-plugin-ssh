import { splitSections, parseGpuSections, summarizeGpus, defaultGpuProgram, parseCustomGpuOutput } from "../lib/gpu.js";
import { readRing, pushChunk } from "../lib/job-runner.js";

let pass = 0, fail = 0;
const check = (name, cond, extra) => { if (cond) { pass++; console.log("  ok  " + name); } else { fail++; console.log("FAIL  " + name + (extra ? " :: " + JSON.stringify(extra) : "")); } };

// --- realistic batch output (A100 8-card node, two processes) --------------
const stdout = [
  "DSH_SSH_GPU_CSV",
  "0, GPU-aaaa1111, 00000000:07:00.0, NVIDIA A100-SXM4-40GB, 45, 1024, 40960, 58",
  "1, GPU-bbbb2222, 00000000:0B:00.0, NVIDIA A100-SXM4-40GB, 0, 0, 40960, 31",
  "2, GPU-cccc3333, [N/A], NVIDIA A100-SXM4-40GB, 97, 39000, 40960, 72",
  "3, GPU-dddd4444, 00000000:1a:00.0, NVIDIA A100-SXM4-40GB, 0, 12, 40960, 30",
  "DSH_SSH_GPU_TABLE",
  "Mon Nov 16 21:50:00 2026",
  "+-----------------------------------------------------------------------------+",
  "| NVIDIA-SMI 550.54.14   Driver Version: 550.54.14   CUDA Version: 12.4        |",
  "|-------------------------------+----------------------+----------------------+",
  "| GPU  Name        Persistence-M| Bus-Id        Disp.A | Volatile Uncorr. ECC |",
  "| Fan  Temp  Perf  Pwr:Usage/Cap|         Memory-Usage | GPU-Util  Compute M. |",
  "|===============================+======================+======================|",
  "|   0  NVIDIA A100-SXM4-40GB   On | 00000000:07:00.0 Off |                    0 |",
  "| N/A   58C    P0            62W / 250W |   1024MiB / 40960MiB |     45%      Default |",
  "+-------------------------------+----------------------+----------------------+",
  "|   1  NVIDIA A100-SXM4-40GB   On | 00000000:0B:00.0 Off |                    0 |",
  "| N/A   31C    P0            30W / 250W |      0MiB / 40960MiB |      0%      Default |",
  "+-------------------------------+----------------------+----------------------+",
  "DSH_SSH_GPU_PROCS",
  "12345, python3, 1024, GPU-aaaa1111",
  "23456, python3, 39000, GPU-cccc3333",
  "DSH_SSH_GPU_PROCS_END"
].join("\n");

console.log("== sections ==");
const sections = splitSections(stdout);
check("csv has 4 lines", sections.csv.length === 4, sections.csv);
check("table captured", sections.table.length > 5, sections.table.length);
check("procs captured", sections.procs.length === 3, sections.procs);

console.log("== merge ==");
const parsed = parseGpuSections(sections);
check("4 gpus", parsed.gpus.length === 4, parsed.gpus.length);
check("gpu0 name from csv", parsed.gpus[0].name === "NVIDIA A100-SXM4-40GB", parsed.gpus[0].name);
check("gpu0 util", parsed.gpus[0].utilization_gpu === 45, parsed.gpus[0].utilization_gpu);
check("gpu0 temp from csv", parsed.gpus[0].temperature_c === 58, parsed.gpus[0].temperature_c);
check("gpu0 bus id", parsed.gpus[0].pci_bus_id === "00000000:07:00.0", parsed.gpus[0].pci_bus_id);
check("gpu1 bus id folded to lower case", parsed.gpus[1].pci_bus_id === "00000000:0b:00.0", parsed.gpus[1].pci_bus_id);
check("gpu2 bus id [N/A] is absent, never a string", parsed.gpus[2].pci_bus_id === undefined, parsed.gpus[2].pci_bus_id);
check("gpu3 bus id already lower case passes through", parsed.gpus[3].pci_bus_id === "00000000:1a:00.0", parsed.gpus[3].pci_bus_id);
check("gpu0 free mem", parsed.gpus[0].memory_free_mb === 39936, parsed.gpus[0].memory_free_mb);
check("gpu0 proc attached", parsed.gpus[0].processes.length === 1 && parsed.gpus[0].processes[0].pid === 12345, parsed.gpus[0].processes);
check("gpu2 proc attached", parsed.gpus[2].processes[0].pid === 23456, parsed.gpus[2].processes);
check("gpu1 no procs", parsed.gpus[1].processes.length === 0, parsed.gpus[1].processes);
check("processes_visible", parsed.processes_visible === true);
check("no unattributed", parsed.unattributed_processes.length === 0, parsed.unattributed_processes);

console.log("== summary ==");
const summary = summarizeGpus(parsed.gpus);
check("total 4", summary.gpu_total === 4, summary);
check("busy 2", summary.gpu_busy === 2, summary);
check("idle 2", summary.gpu_idle === 2, summary);
check("processes 2", summary.processes === 2, summary);
check("avg util = 36 (45+0+97+0)/4 rounded", summary.utilization_avg === 36, summary.utilization_avg);

console.log("== table-only host (no --query-gpu) ==");
const tableOnly = [
  "DSH_SSH_GPU_CSV", "NO_NVIDIA_SMI", "DSH_SSH_GPU_TABLE",
  "|   0  NVIDIA RTX 3090        Off | 00000000:01:00.0 Off |                  N/A |",
  "| 30%   45C    P2   180W / 350W |   8192MiB / 24576MiB |     63%      Default |",
  "|   1  NVIDIA RTX 3090        Off | 00000000:02:00.0 Off |                  N/A |",
  "| 30%   40C    P8    20W / 350W |      0MiB / 24576MiB |      0%      Default |",
  "DSH_SSH_GPU_PROCS"
].join("\n");
const t = parseGpuSections(splitSections(tableOnly));
check("missing_driver flagged", t.missing_driver === true);
check("2 gpus from table", t.gpus.length === 2, t.gpus.length);
check("table name", t.gpus[0].name === "NVIDIA RTX 3090", t.gpus[0].name);
check("table util", t.gpus[0].utilization_gpu === 63, t.gpus[0].utilization_gpu);
check("table mem", t.gpus[0].memory_used_mb === 8192, t.gpus[0].memory_used_mb);
check("table temp", t.gpus[0].temperature_c === 45, t.gpus[0].temperature_c);
check("table bus id captured", t.gpus[0].pci_bus_id === "00000000:01:00.0", t.gpus[0].pci_bus_id);
check("table bus id row 2", t.gpus[1].pci_bus_id === "00000000:02:00.0", t.gpus[1].pci_bus_id);
check("table free", t.gpus[0].memory_free_mb === 16384, t.gpus[0].memory_free_mb);

console.log("== a comma inside the name does not shift the bus-id column ==");
const commaName = [
  "DSH_SSH_GPU_CSV",
  "0, GPU-eeee5555, 00000000:3D:00.0, NVIDIA A100-SXM4-40GB, Inc, 12, 100, 40960, 40",
  "DSH_SSH_GPU_TABLE",
  "DSH_SSH_GPU_PROCS"
].join("\n");
const c = parseGpuSections(splitSections(commaName));
check("name keeps its comma", c.gpus[0].name === "NVIDIA A100-SXM4-40GB, Inc", c.gpus[0].name);
check("util still parses", c.gpus[0].utilization_gpu === 12, c.gpus[0].utilization_gpu);
check("bus id still parses", c.gpus[0].pci_bus_id === "00000000:3d:00.0", c.gpus[0].pci_bus_id);

console.log("== custom gpuCommand CSV (uuid / bus id optional) ==");
const custom = parseCustomGpuOutput(
  "0, NVIDIA A100, 45, 1024, 40960, 58, GPU-ffff6666, 00000000:B2:00.0\n1, NVIDIA A100, 0, 0, 40960, 31"
);
check("row with all columns", custom.gpus[0].uuid === "GPU-ffff6666" && custom.gpus[0].pci_bus_id === "00000000:b2:00.0", custom.gpus[0]);
check("bare 6-column row still parses", custom.gpus[1].index === 1 && custom.gpus[1].uuid === undefined && custom.gpus[1].pci_bus_id === undefined, custom.gpus[1]);

console.log("== ring (byte-exact, lossy) ==");
const row = { chunks: [], bytesTotal: 0, bytesStart: 0 };
pushChunk(row, "hello ");
pushChunk(row, "world");
let r = readRing(row, 0);
check("read all", r.text === "hello world", r);
check("nextOffset = 11", r.nextOffset === 11, r.nextOffset);
check("not lossy", r.lossy === false);
const r2 = readRing(row, 6);
check("partial read from 6", r2.text === "world", r2.text);
// UTF-8: a 3-byte CJK char must not split
pushChunk(row, "\n中文\n");
const r3 = readRing(row, 11);
check("cjk full", r3.text === "\n中文\n", r3.text);
check("cjk byte len 11+8=19", r3.nextOffset === 19, r3.nextOffset);
// lossy: force a drop past the cap
for (let i = 0; i < 200; i++) pushChunk(row, "x".repeat(8192));
const r4 = readRing(row, 0);
check("old offset is lossy", r4.lossy === true, r4.lossy);
check("tail still readable", r4.text.length > 0 && r4.nextOffset === row.bytesTotal, { len: r4.text.length, next: r4.nextOffset, total: row.bytesTotal });
check("ring bounded", row.bytesTotal - row.bytesStart <= 512 * 1024 + 8192, row.bytesTotal - row.bytesStart);

console.log("== default program shape ==");
const prog = defaultGpuProgram("nvidia-smi");
check("has all sentinels", prog.includes("DSH_SSH_GPU_CSV") && prog.includes("DSH_SSH_GPU_TABLE") && prog.includes("DSH_SSH_GPU_PROCS"));
check("always exits 0", prog.trim().endsWith("exit 0"));
check("queries the 8 fields", prog.includes("index,uuid,pci.bus_id,name,utilization.gpu,memory.used,memory.total,temperature.gpu"), prog.split("\n")[2]);

console.log(`\n${pass} passed, ${fail} failed`);
process.exit(fail === 0 ? 0 : 1);
