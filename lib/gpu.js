/**
 * dsh-plugin-ssh — nvidia-smi parsing and the cross-server GPU view.
 *
 * The plugin ships ONE default batch that answers the whole question in a
 * single SSH round trip: a CSV GPU list, the older `nvidia-smi` table, and the
 * compute-process list, each between unique sentinels. A per-server
 * `gpuCommand` overrides the batch entirely for hosts whose GPU tooling differs
 * (rocm-smi, a wrapper script, a scheduler query).
 *
 * Everything here is pure: parsing takes a string and returns data, so the
 * panel, the tools and the tests all share one code path.
 */

/** Unique sentinels: the batch in ssh.js is built from these same names. */
export const SENTINEL = {
  csv: "DSH_SSH_GPU_CSV",
  table: "DSH_SSH_GPU_TABLE",
  procs: "DSH_SSH_GPU_PROCS"
};

/**
 * The GPU fields requested from nvidia-smi, in order.
 *
 *  - `index` is what a human types (`nvidia-smi -i 3`,
 *    `CUDA_VISIBLE_DEVICES=3`), but it is per-host and every allocation may
 *    remap it.
 *  - `uuid` is what a run is bound by (`gpu_admission`: one card, one run,
 *    bound by GPU UUID), and it survives a reboot; a host may still hide it.
 *  - `pci.bus_id` is the only identifier pinned to the physical slot, which is
 *    what a dropped-off card or a reseat has to be matched against.
 *
 * All three cost nothing: one `--query-gpu` round trip returns the list.
 */
export const GPU_QUERY_FIELDS = [
  "index",
  "uuid",
  "pci.bus_id",
  "name",
  "utilization.gpu",
  "memory.used",
  "memory.total",
  "temperature.gpu"
];

/**
 * The default remote program. It always exits 0 — a missing nvidia-smi is
 * reported through the sentinels, not through a failed SSH call, so partial
 * hosts still contribute whatever they do have.
 */
export function defaultGpuProgram(binary = "nvidia-smi") {
  const fields = GPU_QUERY_FIELDS.join(",");
  return [
    `__b=${binary}`,
    `if command -v "$__b" >/dev/null 2>&1; then`,
    `  echo ${SENTINEL.csv}`,
    `  "$__b" --query-gpu=${fields} --format=csv,noheader,nounits 2>&1 | head -256`,
    `  echo ${SENTINEL.table}`,
    `  "$__b" 2>&1 | head -256`,
    `  echo ${SENTINEL.procs}`,
    `  "$__b" --query-compute-apps=pid,process_name,used_memory,gpu_uuid --format=csv,noheader,nounits 2>&1 | head -512`,
    `else`,
    `  echo ${SENTINEL.csv}`,
    `  echo "NO_NVIDIA_SMI"`,
    `  echo ${SENTINEL.table}`,
    `  echo ${SENTINEL.procs}`,
    `fi`,
    `exit 0`
  ].join("\n") + "\n";
}

/** Split a batch's stdout into its three sentinel-delimited sections. */
export function splitSections(stdout) {
  const lines = String(stdout ?? "").replace(/\r/g, "").split("\n");
  const sections = { csv: [], table: [], procs: [] };
  let current;
  for (const line of lines) {
    if (line === SENTINEL.csv) { current = "csv"; continue; }
    if (line === SENTINEL.table) { current = "table"; continue; }
    if (line === SENTINEL.procs) { current = "procs"; continue; }
    if (current === undefined) continue;
    sections[current].push(line);
  }
  return sections;
}

/** nvidia-smi prints `[N/A]`/`[Not Supported]` for unavailable fields. */
function num(raw) {
  const s = String(raw ?? "").trim();
  if (s.length === 0 || s.startsWith("[")) return undefined;
  const n = Number(s);
  return Number.isFinite(n) ? n : undefined;
}

function text(raw) {
  const s = String(raw ?? "").trim();
  if (s.length === 0 || s.startsWith("[")) return undefined;
  return s;
}

/**
 * One PCI bus id, in ONE case.
 *
 * The driver's own case is not evidence: nvidia-smi prints uppercase hex
 * letters (`00000000:1A:00.0`, measured on both lab hosts) while lspci and most
 * logs print lowercase, so the same card compares unequal as a bare string.
 * Only the case is folded — the domain prefix stays, so comparing against
 * `lspci` means dropping `00000000:` yourself.
 */
const BUS_ID_RE = /^((?:[0-9A-Fa-f]{2,8}:)?[0-9A-Fa-f]{2}:[0-9A-Fa-f]{2}\.[0-7])$/;

function busId(raw) {
  const s = text(raw);
  if (s === undefined) return undefined;
  const matched = BUS_ID_RE.exec(s);
  return matched === null ? undefined : matched[1].toLowerCase();
}

/** Percent coercion for the table form (`45 %` and `45%` both appear). */
function pct(raw) {
  const s = String(raw ?? "").replace("%", "").trim();
  if (s.length === 0 || s.startsWith("[")) return undefined;
  const n = Number(s);
  return Number.isFinite(n) ? n : undefined;
}

/**
 * Parse the `--query-gpu` CSV.
 *
 * Field order matters: the identifiers come first and `name` sits between them
 * and the four trailing metrics, so the split is bounded from both ends — a GPU
 * name containing a comma (rare, but real on OEM boards) stays intact instead
 * of shifting every later column.
 */
export function parseGpuCsv(csvText) {
  const gpus = [];
  for (const rawLine of String(csvText ?? "").replace(/\r/g, "").split("\n")) {
    const line = rawLine.trim();
    if (line.length === 0) continue;
    if (line === "NO_NVIDIA_SMI") return { gpus: [], missing: true };
    const parts = line.split(",").map((p) => p.trim());
    // A row carries at least index/uuid plus the four trailing metrics. The
    // bus-id column is present exactly when the row is as long as the query
    // asked for: the query grew from 7 to 8 fields, and a shorter row is a
    // capture from before that, parsed with the older boundary instead of being
    // dropped — dropping it would cost the uuid, and every process is
    // attributed to its card by uuid.
    if (parts.length < 6) continue;
    const hasBus = parts.length >= GPU_QUERY_FIELDS.length;
    const [index, uuid] = parts;
    const bus = hasBus ? parts[2] : undefined;
    // `name` is the last NON-numeric column: the trailing four are
    // util/used/total/temp, the leading two (three with the bus id) are
    // identifiers, so the name is whatever lies between — and it is taken as a
    // slice, because a GPU name may itself contain a comma.
    const tail = parts.slice(parts.length - 4);
    const [util, used, total, temp] = tail;
    const name = parts.slice(hasBus ? 3 : 2, parts.length - 4).join(", ").trim();
    gpus.push({
      index: num(index),
      uuid: text(uuid),
      pci_bus_id: busId(bus),
      name: name.length > 0 ? name : undefined,
      utilization_gpu: num(util),
      memory_used_mb: num(used),
      memory_total_mb: num(total),
      temperature_c: num(temp)
    });
  }
  return { gpus };
}

/**
 * Fallback: parse the human `nvidia-smi` table, which is the only GPU signal on
 * hosts whose driver rejects `--query-gpu`. Layout (unchanged for a decade):
 *
 *   |   0  NVIDIA A100-SXM4-40GB   Off | 00000000:07:00.0 Off |                    0 |
 *   | N/A  58C    P0             62W / 250W |   1024MiB / 40960MiB |     45%      Default |
 *
 * The name row's own pipe-delimited segment is the second one, so the parse
 * does not depend on the name's inner spacing.
 */
export function parseGpuTable(tableText) {
  const lines = String(tableText ?? "").replace(/\r/g, "").split("\n");
  const gpus = [];
  const indexAt = new Map();
  for (let i = 0; i < lines.length; i += 1) {
    if (!/^\|\s+\d+\s/.test(lines[i])) continue;
    const segments = lines[i].split("|");
    if (segments.length < 4) continue;
    const head = /^\s*(\d+)\s+(.*?)\s*$/.exec(segments[1] ?? "");
    if (head === null) continue;
    const index = Number(head[1]);
    // Strip the persistence-mode word that trails the device name; the header
    // row ("GPU  Name  Persistence-M") has no leading integer and never lands here.
    const deviceName = head[2].replace(/\s+(On|Off)\s*$/, "").trim();
    const row = { index, name: deviceName.length > 0 ? deviceName : undefined };
    // The device row's own pipe segments are:
    //   [0] "" [1] " 0  NVIDIA A100-SXM4-40GB  On " [2] " 00000000:07:00.0 Off " [3] " 0 "
    // so the bus id is the leading token of segment 2. The human table carries
    // no uuid, which makes this the only stable identifier on a host whose
    // driver rejects --query-gpu (the case that needs the table at all).
    const busToken = /^\s*(\S+)/.exec(segments[2] ?? "");
    const rowBus = busToken === null ? undefined : busId(busToken[1]);
    if (rowBus !== undefined) row.pci_bus_id = rowBus;
    const next = lines[i + 1] ?? "";
    const tempFan = /([0-9]+)C\s+P\d+\s+([0-9.]+)W\s*\/\s*([0-9.]+)W/.exec(next);
    if (tempFan !== null) row.temperature_c = Number(tempFan[1]);
    const mem = /([0-9]+)MiB\s*\/\s*([0-9]+)MiB/.exec(next);
    if (mem !== null) {
      row.memory_used_mb = Number(mem[1]);
      row.memory_total_mb = Number(mem[2]);
    }
    // Pipe segments of the memory row are:
    //   [0] "" [1] " N/A 58C  P0  62W/250W " [2] " 1024MiB / 40960MiB " [3] " 45%  Default " [4] ""
    // so the utilization is the leading percentage of segment 3, never segment
    // 2 (which is memory) and never the row's last word (which is the mode).
    const utilSegment = next.split("|")[3] ?? "";
    const util = /([0-9]+)\s*%/.exec(utilSegment);
    if (util !== null) row.utilization_gpu = Number(util[1]);
    indexAt.set(index, gpus.length);
    gpus.push(row);
  }
  return { gpus, indexAt };
}

/**
 * Parse the compute-process CSV. The process list is what turns a memory number
 * into an answerable question ("whose job is on card 3?"), so each row is
 * attached to its GPU by uuid when the driver reports one, else left unattached.
 */
export function parseComputeProcs(procsText) {
  const procs = [];
  for (const rawLine of String(procsText ?? "").replace(/\r/g, "").split("\n")) {
    const line = rawLine.trim();
    if (line.length === 0) continue;
    const parts = line.split(",").map((p) => p.trim());
    if (parts.length < 3) continue;
    const pid = num(parts[0]);
    if (pid === undefined) continue;
    // CPU-only rows print `[N/A]`/`[Insufficient Permissions]` for the GPU uuid.
    const uuid = text(parts[3]);
    const procName = parts.slice(1, parts.length - (uuid === undefined ? 1 : 2)).join(", ").trim();
    procs.push({
      pid,
      process_name: procName.length > 0 ? procName : undefined,
      used_memory_mb: num(parts[parts.length - 2]),
      gpu_uuid: uuid
    });
  }
  return procs;
}

/**
 * Merge both GPU forms and the process list into one ordered, attributable view.
 * The CSV form wins on conflict; the table form fills gaps and supplies the
 * numeric index whenever the CSV's uuid did not resolve.
 */
export function parseGpuSections(sections) {
  const csv = parseGpuCsv(sections.csv.join("\n"));
  const table = parseGpuTable(sections.table.join("\n"));
  const procs = parseComputeProcs(sections.procs.join("\n"));

  const byIndex = new Map(table.gpus.map((g) => [g.index, g]));
  const merged = [];
  const seenIndex = new Set();
  const seenUuid = new Set();

  for (const gpu of csv.gpus) {
    // Prefer the table row at the same ordinal: the CSV has no explicit slot
    // when a host hides uuids, and nvidia-smi lists both in index order.
    const ordinal = merged.length;
    const fallback = table.gpus[ordinal];
    const index = gpu.index ?? fallback?.index;
    const row = {
      index,
      uuid: gpu.uuid ?? fallback?.uuid,
      pci_bus_id: gpu.pci_bus_id ?? fallback?.pci_bus_id,
      name: gpu.name ?? byIndex.get(fallback?.index)?.name,
      utilization_gpu: gpu.utilization_gpu ?? fallback?.utilization_gpu,
      memory_used_mb: gpu.memory_used_mb ?? fallback?.memory_used_mb,
      memory_total_mb: gpu.memory_total_mb ?? fallback?.memory_total_mb,
      temperature_c: gpu.temperature_c ?? fallback?.temperature_c
    };
    if (row.index !== undefined) seenIndex.add(row.index);
    if (row.uuid !== undefined) seenUuid.add(row.uuid);
    merged.push(row);
  }
  // Hosts where --query-gpu is unsupported: the table is the only source.
  for (const gpu of table.gpus) {
    if (gpu.index !== undefined && seenIndex.has(gpu.index)) continue;
    merged.push(gpu);
    if (gpu.uuid !== undefined) seenUuid.add(gpu.uuid);
  }

  const gpus = merged.map((gpu) => {
    const mine = procs.filter((p) =>
      (gpu.uuid !== undefined && p.gpu_uuid !== undefined && p.gpu_uuid === gpu.uuid)
      || (gpu.index !== undefined && p.gpu_index === gpu.index));
    return {
      ...gpu,
      memory_free_mb: gpu.memory_total_mb !== undefined && gpu.memory_used_mb !== undefined
        ? Math.max(0, gpu.memory_total_mb - gpu.memory_used_mb)
        : undefined,
      processes: mine.map((p) => ({ pid: p.pid, process_name: p.process_name, used_memory_mb: p.used_memory_mb }))
    };
  });

  return {
    gpus,
    unattributed_processes: procs.filter((p) => p.gpu_uuid !== undefined && !seenUuid.has(p.gpu_uuid)),
    processes_visible: procs.length > 0,
    missing_driver: csv.missing === true
  };
}

/** Roll a server's GPUs into the summary the panel header shows. */
export function summarizeGpus(gpus) {
  const total = gpus.length;
  const usedMem = gpus.reduce((sum, g) => sum + (g.memory_used_mb ?? 0), 0);
  const totalMem = gpus.reduce((sum, g) => sum + (g.memory_total_mb ?? 0), 0);
  // "Busy" must mean someone is working on the card. A bare memory-used check
  // counts the driver's own few-MiB context footprint of an otherwise idle GPU
  // as work, which would report a free card as taken — so a small floor is
  // applied, and a live compute process always counts.
  const BUSY_MEMORY_FLOOR_MB = 256;
  const busy = gpus.filter((g) =>
    (g.utilization_gpu ?? 0) >= 10
    || (g.memory_used_mb ?? 0) > BUSY_MEMORY_FLOOR_MB
    || (g.processes?.length ?? 0) > 0).length;
  const utilValues = gpus.map((g) => g.utilization_gpu).filter((v) => v !== undefined);
  return {
    gpu_total: total,
    gpu_busy: busy,
    gpu_idle: Math.max(0, total - busy),
    memory_used_mb: usedMem > 0 ? usedMem : undefined,
    memory_total_mb: totalMem > 0 ? totalMem : undefined,
    utilization_avg: utilValues.length === 0
      ? undefined
      : Math.round(utilValues.reduce((a, b) => a + b, 0) / utilValues.length),
    processes: gpus.reduce((sum, g) => sum + (g.processes?.length ?? 0), 0)
  };
}

/**
 * Parse one CSV line list from a per-server custom gpuCommand.
 *
 * Contract: `index,name,util,memUsed,memTotal,temp[,uuid[,busId]]` — the two
 * trailing identifiers are optional so an existing custom command keeps
 * working; when a host's own tooling reports them, they join the same fields
 * the built-in query fills.
 */
export function parseCustomGpuOutput(stdout, { delimiter = "," } = {}) {
  const lines = String(stdout ?? "").replace(/\r/g, "").split("\n").map((l) => l.trim()).filter((l) => l.length > 0);
  const gpus = [];
  for (const line of lines) {
    const parts = line.split(delimiter).map((p) => p.trim());
    if (parts.length < 4) continue;
    gpus.push({
      index: num(parts[0]),
      name: text(parts[1]),
      utilization_gpu: num(parts[2]),
      memory_used_mb: num(parts[3]),
      memory_total_mb: num(parts[4]),
      temperature_c: num(parts[5]),
      uuid: text(parts[6]),
      pci_bus_id: busId(parts[7])
    });
  }
  const gpusWithFree = gpus.map((gpu) => ({
    ...gpu,
    memory_free_mb: gpu.memory_total_mb !== undefined && gpu.memory_used_mb !== undefined
      ? Math.max(0, gpu.memory_total_mb - gpu.memory_used_mb)
      : undefined,
    processes: []
  }));
  return { gpus: gpusWithFree, unattributed_processes: [], processes_visible: false, missing_driver: false };
}
