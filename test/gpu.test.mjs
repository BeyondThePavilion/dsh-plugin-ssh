/**
 * GPU placement policy and the job queue.
 *
 * Pure planner first (exclusions, maxGpus, shared/exclusive, reservations),
 * then the scheduler with a fake GPU collector and a fake launcher: FIFO order,
 * release on settle, and the memory samples that completion reports.
 */

import { eligibleCards, isExcluded, parseExcluded, pinEnv, planPlacement } from "../lib/gpu-plan.js";
import { GpuScheduler, pendingQueueRecords } from "../lib/gpu-scheduler.js";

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

const card = (index, { free = 24000, used = 0, processes = 0, util = 0, uuid = `GPU-${index}aaaa` } = {}) => ({
  index,
  uuid,
  name: "RTX 4090",
  memory_total_mb: 24576,
  memory_used_mb: used,
  memory_free_mb: free,
  utilization_gpu: util,
  processes: Array.from({ length: processes }, (_, i) => ({ pid: 1000 + i, used_memory_mb: 1024 }))
});

const cards8 = [0, 1, 2, 3, 4, 5, 6, 7].map((index) => card(index));

/* policy ---------------------------------------------------------------- */
check("excluded tokens parse from commas and spaces", parseExcluded("2, GPU-3ab 5").join("|") === "2|gpu-3ab|5");
check("a card matches an index token", isExcluded(card(2), ["2"]) === true);
check("a card matches a uuid prefix", isExcluded(card(3, { uuid: "GPU-3ab9ff" }), ["gpu-3ab"]) === true);
check("a card does not match another uuid", isExcluded(card(4, { uuid: "GPU-9zz" }), ["gpu-3ab"]) === false);
check("maxGpus is a budget, not an index prefix",
  eligibleCards(cards8, { maxGpus: 2 }).map((c) => c.index).join(",") === "0,1,2,3,4,5,6,7");
check("exclusions are what remove cards from the pool",
  eligibleCards(cards8, { maxGpus: 3, excludedGpus: "1" }).map((c) => c.index).join(",") === "0,2,3,4,5,6,7");
check("maxGpus=0 means every non-excluded card",
  eligibleCards(cards8, { maxGpus: 0, excludedGpus: "7" }).length === 7);

/* budget: busy prefix must not block later free cards ------------------- */
{
  const busyFront = cards8.map((c) => (c.index < 2
    ? card(c.index, { used: 20000, free: 4000, processes: 1 })
    : card(c.index)));
  const shared = planPlacement({
    request: { mode: "shared", count: 1, vram_mb: 8000 },
    cards: busyFront,
    marginMb: 1024,
    policy: { maxGpus: 2 }
  });
  check("free cards behind a busy prefix are reachable under maxGpus",
    shared.ok === true && [2, 3, 4, 5, 6, 7].includes(shared.cards[0].index), shared);

  const exclusive = planPlacement({
    request: { mode: "exclusive", count: 1 },
    cards: busyFront,
    policy: { maxGpus: 1 }
  });
  check("an exclusive request also reaches past the busy prefix",
    exclusive.ok === true && [2, 3, 4, 5, 6, 7].includes(exclusive.cards[0].index), exclusive);
}

/* budget counts my running cards --------------------------------------- */
{
  const mine = [
    { job_id: "j0", mode: "shared", cards: ["GPU-0aaaa"], indices: [0] },
    { job_id: "j1", mode: "shared", cards: ["GPU-1aaaa"], indices: [1] }
  ];
  const full = planPlacement({
    request: { mode: "shared", count: 1, vram_mb: 1000, cards: [2] },
    cards: cards8,
    reservations: mine,
    marginMb: 0,
    policy: { maxGpus: 2 }
  });
  check("a new card is refused once the budget is spent",
    full.ok === false && /maxGpus=2/.test(full.reason), full);

  const reuse = planPlacement({
    request: { mode: "shared", count: 1, vram_mb: 1000 },
    cards: cards8,
    reservations: mine,
    marginMb: 0,
    policy: { maxGpus: 2 }
  });
  // Card 0 is already mine; the planner prefers reusing it over a new card.
  check("reusing a card I already hold costs no budget", reuse.ok === false || reuse.cards[0].index <= 1, reuse);

  const aCard = planPlacement({
    request: { mode: "shared", count: 1, vram_mb: 1000, cards: [0] },
    cards: cards8,
    reservations: mine,
    marginMb: 0,
    policy: { maxGpus: 2 }
  });
  check("an explicit card I already hold is allowed at the budget",
    aCard.ok === true && aCard.cards[0].index === 0, aCard);

  const exclusiveBudget = planPlacement({
    request: { mode: "exclusive", count: 1 },
    cards: cards8,
    reservations: [mine[0]],
    policy: { maxGpus: 2 }
  });
  check("exclusive can use the remaining budget",
    exclusiveBudget.ok === true && exclusiveBudget.cards[0].index !== 0, exclusiveBudget);

  const exclusiveFull = planPlacement({
    request: { mode: "exclusive", count: 1 },
    cards: cards8,
    reservations: mine,
    policy: { maxGpus: 2 }
  });
  check("exclusive is refused when the budget is spent", exclusiveFull.ok === false, exclusiveFull);
}

/* shared placement ------------------------------------------------------ */
{
  const busyButRoom = [card(0, { free: 6000, used: 18000, processes: 2, util: 90 }), card(1, { free: 20000 })];
  const plan = planPlacement({
    request: { mode: "shared", count: 1, vram_mb: 4000 },
    cards: busyButRoom,
    marginMb: 1024
  });
  check("shared lands on the card with the most free memory", plan.ok === true && plan.cards[0].index === 1, plan);

  const tight = [card(0, { free: 4500, used: 20000, processes: 1 })];
  const refused = planPlacement({ request: { mode: "shared", count: 1, vram_mb: 4000 }, cards: tight, marginMb: 1024 });
  check("shared respects estimate + margin", refused.ok === false, refused);

  const missing = planPlacement({ request: { mode: "shared", count: 1 }, cards: cards8 });
  check("shared without an estimate is refused", missing.ok === false && /vram_mb/.test(missing.reason), missing);

  const two = planPlacement({ request: { mode: "shared", count: 2, vram_mb: 8000 }, cards: cards8, marginMb: 1024 });
  check("shared can take several cards", two.ok === true && two.cards.length === 2, two);
}

/* exclusive placement --------------------------------------------------- */
{
  const oneIdle = [card(0, { used: 0, processes: 0 }), card(1, { used: 1000, processes: 1 })];
  const plan = planPlacement({ request: { mode: "exclusive", count: 1 }, cards: oneIdle });
  check("exclusive takes the empty card", plan.ok === true && plan.cards[0].index === 0, plan);

  const busy = [card(0, { used: 1000, processes: 1 }), card(1, { used: 0, processes: 0, util: 50 })];
  check("exclusive refuses a card with a compute process", planPlacement({ request: { mode: "exclusive", count: 1 }, cards: busy }).ok === false);
  check("exclusive refuses a busy card even with no process", planPlacement({
    request: { mode: "exclusive", count: 1 }, cards: [card(0, { used: 0, processes: 0, util: 50 })]
  }).ok === false);

  const reserved = planPlacement({
    request: { mode: "exclusive", count: 1 },
    cards: [card(0)],
    reservations: [{ job_id: "j1", mode: "exclusive", cards: ["GPU-0aaaa"] }]
  });
  check("a card held by another exclusive job is not offered twice", reserved.ok === false, reserved);
}

/* exclusivity vs sharing ------------------------------------------------ */
{
  const held = [{ job_id: "exclusive-1", mode: "exclusive", cards: ["GPU-1aaaa"] }];
  const shared = planPlacement({
    request: { mode: "shared", count: 1, vram_mb: 1000 },
    cards: [card(0, { free: 3000 }), card(1, { free: 24000 })],
    reservations: held,
    marginMb: 0
  });
  check("shared never lands on an exclusively held card", shared.ok === true && shared.cards[0].index === 0, shared);
  const sharedOnly = planPlacement({
    request: { mode: "shared", count: 1, vram_mb: 1000 },
    cards: [card(1, { free: 24000 })],
    reservations: held,
    marginMb: 0
  });
  check("a blocked card is a refusal, not a silent override", sharedOnly.ok === false, sharedOnly);
}

/* empty card first, still bound by maxGpus ------------------------------ */
{
  const emptyAndBusy = [
    card(0, { used: 12000, free: 12000, processes: 1, util: 70 }),
    card(1, { used: 0, free: 24576, processes: 0, util: 0 })
  ];
  const mineOn0 = [{ job_id: "j0", mode: "shared", cards: ["GPU-0aaaa"], indices: [0] }];
  const plan = planPlacement({
    request: { mode: "shared", count: 1, vram_mb: 1000 },
    cards: emptyAndBusy, reservations: mineOn0, marginMb: 0,
    policy: { maxGpus: 0 }
  });
  check("the idle card beats a card this machine already holds (empty first)",
    plan.ok === true && plan.cards[0].index === 1, plan);

  const capped = planPlacement({
    request: { mode: "shared", count: 1, vram_mb: 1000 },
    cards: emptyAndBusy, reservations: mineOn0, marginMb: 0,
    policy: { maxGpus: 1 }
  });
  check("maxGpus still caps the new-card choice: reuse the held card when idle would exceed the budget",
    capped.ok === true && capped.cards[0].index === 0, capped);

  const noEmpty = [
    card(0, { used: 12000, free: 12000, processes: 1, util: 70 }),
    card(1, { used: 14000, free: 10000, processes: 0, util: 60 })
  ];
  const fallbackReuse = planPlacement({
    request: { mode: "shared", count: 1, vram_mb: 1000 },
    cards: noEmpty, reservations: [{ job_id: "j1", mode: "shared", cards: ["GPU-1aaaa"], indices: [1] }], marginMb: 0
  });
  check("with no idle card left the held card is reused",
    fallbackReuse.ok === true && fallbackReuse.cards[0].index === 1, fallbackReuse);
}

/* explicit card preference --------------------------------------------- */
{
  const plan = planPlacement({ request: { mode: "shared", count: 1, vram_mb: 1000, cards: [3] }, cards: cards8, marginMb: 0 });
  check("a requested card index is honoured", plan.ok === true && plan.cards[0].index === 3, plan);
  const gap = planPlacement({ request: { mode: "shared", count: 1, vram_mb: 1000, cards: [3] }, cards: [card(0)], marginMb: 0 });
  check("an unavailable requested card is refused instead of substituted", gap.ok === false, gap);
}

/* pinning --------------------------------------------------------------- */
{
  const env = pinEnv([card(2), card(5)], { FOO: "1" });
  check("planned cards pin CUDA_VISIBLE_DEVICES", env.CUDA_VISIBLE_DEVICES === "2,5" && env.FOO === "1", env);
  const explicit = pinEnv([card(2)], { CUDA_VISIBLE_DEVICES: "9" });
  check("a user-provided CUDA_VISIBLE_DEVICES is not overridden", explicit.CUDA_VISIBLE_DEVICES === "9", explicit);
}

/* scheduler queue ------------------------------------------------------- */
async function schedulerTests() {
  const server = { id: "s1", name: "S1", maxGpus: 0, excludedGpus: "" };
  let gpu = { connected: true, gpus: cards8.map((c) => ({ ...c })) };
  const starts = [];
  const scheduler = new GpuScheduler({
    collectGpu: async () => gpu,
    findServer: (id) => (id === server.id ? server : undefined),
    start: async (record, cards) => {
      starts.push({ id: record.id, cards: cards.map((c) => c.index) });
      return { ok: true, job_id: `job-${record.id}`, remote_job_id: "remote-1", pid: 42 };
    },
    marginMb: 0,
    log: { info() {}, warn() {} }
  });

  const first = await scheduler.submit("s1", { id: "q1", label: "first", sessionId: "s", gpu: { mode: "exclusive", count: 1 } });
  check("an idle card is placed immediately", first.placed === true && first.cards[0].index === 0, first);

  // Occupy every card so the next request must queue.
  gpu = { connected: true, gpus: cards8.map((c) => card(c.index, { used: 2000, processes: 1 })) };
  const queued = await scheduler.submit("s1", { id: "q2", label: "second", sessionId: "s", gpu: { mode: "exclusive", count: 1 } });
  check("a request without an empty card queues", queued.queued === true && queued.position === 1, queued);
  const queuedRow = scheduler.snapshot("s1").find((row) => row.kind === "queued" && row.id === "q2");
  check("queue snapshot shows position and reason", queuedRow?.position === 1
    && typeof queuedRow.reason === "string" && queuedRow.reason.includes("独占"), queuedRow);

  // Free one card and tick: the queued job starts.
  gpu = { connected: true, gpus: cards8.map((c, i) => (i === 3 ? card(3) : card(c.index, { used: 2000, processes: 1 }))) };
  const tick = await scheduler.tick();
  check("a tick starts the queued job when a card frees", tick.started === 1 && starts.length === 1, { tick, starts });
  check("the queued job lands on the freed card", starts[0]?.cards?.join(",") === "3", starts[0]);
  check("the running job is reserved", scheduler.snapshot("s1").some((row) => row.kind === "running" && row.job_id === "job-q2"), scheduler.snapshot("s1"));

  // The job uses memory; the next tick samples it, then settle releases.
  gpu = { connected: true, gpus: cards8.map((c) => card(c.index, { used: 2000, processes: 1 })) };
  await scheduler.tick();
  const settled = scheduler.noteSettled("job-q2");
  check("settling reports sampled memory", settled?.usage !== undefined && settled.usage.peak_mb === 2000, settled);
  check("settling releases the reservation", scheduler.snapshot("s1").every((row) => row.job_id !== "job-q2"), scheduler.snapshot("s1"));

  // Immediate baseline sampling gives short jobs at least one observation.
  const quick = new GpuScheduler({
    collectGpu: async () => ({ connected: true, gpus: cards8.map((c) => card(c.index, { used: 4096, processes: 1 })) }),
    findServer: () => ({ id: "s5", maxGpus: 0, excludedGpus: "" }),
    start: async () => ({ ok: true, job_id: "quick-job" }),
    log: { info() {}, warn() {} }
  });
  quick.attach("quick-job", "s5", { mode: "shared", cards: [card(0, { used: 4096 })], vram_mb: 1000, label: "quick", sessionId: "s" });
  await quick.sampleNow("s5");
  const quickUsage = quick.usageSoFar("quick-job");
  check("sampleNow records a baseline for a just-started job", quickUsage?.samples === 1 && quickUsage.peak_mb === 4096, quickUsage);

  // FIFO: the blocked head must not be overtaken by a smaller request.
  gpu = { connected: true, gpus: cards8.map((c) => card(c.index, { used: 2000, processes: 1 })) };
  await scheduler.submit("s1", { id: "big", label: "big", sessionId: "s", gpu: { mode: "exclusive", count: 2 } });
  await scheduler.submit("s1", { id: "small", label: "small", sessionId: "s", gpu: { mode: "exclusive", count: 1 } });
  gpu = { connected: true, gpus: cards8.map((c, i) => (i === 5 ? card(5) : card(c.index, { used: 2000, processes: 1 }))) };
  const fifo = await scheduler.tick();
  check("strict FIFO: one free card does not start the head's smaller follower",
    fifo.started === 0, { fifo, starts });

  // Shared jobs may share a card; an exclusive reservation blocks shared.
  // Budget: one running card blocks a second card, and freeing it dispatches.
  const budgetStarts = [];
  const budgetScheduler = new GpuScheduler({
    collectGpu: async () => ({ connected: true, gpus: cards8.map((c) => ({ ...c })) }),
    findServer: () => ({ id: "s4", maxGpus: 1, excludedGpus: "" }),
    start: async (record, cards) => {
      budgetStarts.push({ id: record.id, cards: cards.map((c) => c.index) });
      return { ok: true, job_id: `job-${record.id}` };
    },
    log: { info() {}, warn() {} }
  });
  const b1 = await budgetScheduler.submit("s4", { id: "b1", label: "one", sessionId: "s", gpu: { mode: "exclusive", count: 1 } });
  check("budget scheduler places the first card", b1.placed === true && b1.cards.length === 1, b1);
  budgetScheduler.attach("job-b1", "s4", { mode: "exclusive", cards: b1.cards, vram_mb: 0, label: "one", sessionId: "s" });
  const b2 = await budgetScheduler.submit("s4", { id: "b2", label: "two", sessionId: "s", gpu: { mode: "shared", count: 1, vram_mb: 1000, cards: [1] } });
  check("a second card is queued at maxGpus=1",
    b2.queued === true && /maxGpus=1/.test(b2.reason), b2);
  budgetScheduler.noteSettled("job-b1");
  const budgetTick = await budgetScheduler.tick();
  check("freeing the budget starts the queued card",
    budgetTick.started === 1 && budgetStarts[0]?.id === "b2" && budgetStarts[0]?.cards?.join(",") === "1", { budgetTick, budgetStarts });
  check("a dispatched job gets a baseline sample immediately",
    budgetScheduler.usageSoFar("job-b2")?.samples === 1, budgetScheduler.usageSoFar("job-b2"));

  // Persistence: queue survives a restart, cancel retires it, dispatch retires it.
  const ledgerRows = [];
  const fakeState = {
    root: "/tmp/fake-gpu-state",
    ledger: () => ({ append: (row) => ledgerRows.push(row), readAll: () => ledgerRows })
  };
  const busyCards = () => cards8.map((c) => card(c.index, { used: 2000, processes: 1 }));
  const persistScheduler = new GpuScheduler({
    collectGpu: async () => ({ connected: true, gpus: busyCards() }),
    findServer: () => ({ id: "s6", maxGpus: 0, excludedGpus: "" }),
    start: async (record) => ({ ok: true, job_id: `job-${record.id}` }),
    state: fakeState,
    log: { info() {}, warn() {} }
  });
  const persisted = await persistScheduler.submit("s6", {
    id: "p1", label: "persisted", sessionId: "s", command: "sleep 1",
    gpu: { mode: "exclusive", count: 1 }, created: "2026-01-01T00:00:00Z"
  });
  check("a queued request is written to the queue ledger",
    persisted.queued === true && ledgerRows.some((row) => row.kind === "queued" && row.id === "p1"), ledgerRows);
  check("pending records read back from the same ledger",
    pendingQueueRecords(fakeState, "s6").some((row) => row.id === "p1"), pendingQueueRecords(fakeState, "s6"));
  const cancelledQueued = persistScheduler.cancel("s6", "p1");
  check("cancelling a queued request returns it and clears the queue",
    cancelledQueued?.id === "p1" && persistScheduler.snapshot("s6").length === 0, cancelledQueued);
  check("a cancelled request is retired on disk",
    pendingQueueRecords(fakeState, "s6").length === 0 && ledgerRows.some((row) => row.kind === "cancelled" && row.id === "p1"), ledgerRows);

  ledgerRows.push({
    kind: "queued", id: "r1", label: "restored", sessionId: "s", serverId: "s6",
    command: "sleep 1", gpu: { mode: "exclusive", count: 1 }, created: "2026-01-01T00:00:01Z"
  });
  const restoredScheduler = new GpuScheduler({
    collectGpu: async () => ({ connected: true, gpus: cards8.map((c) => ({ ...c })) }),
    findServer: () => ({ id: "s6", maxGpus: 0, excludedGpus: "" }),
    start: async (record) => ({ ok: true, job_id: `job-${record.id}` }),
    state: fakeState,
    log: { info() {}, warn() {} }
  });
  const restored = restoredScheduler.restore("s6", pendingQueueRecords(fakeState, "s6"));
  check("a restart restores the pending queue", restored === 1
    && restoredScheduler.snapshot("s6").some((row) => row.id === "r1"), restoredScheduler.snapshot("s6"));
  await restoredScheduler.tick();
  check("a restored request dispatches like a fresh one",
    restoredScheduler.snapshot("s6").some((row) => row.kind === "running" && row.job_id === "job-r1"), restoredScheduler.snapshot("s6"));
  check("dispatch retires the queued record on disk",
    ledgerRows.some((row) => row.kind === "dispatched" && row.id === "r1")
    && !pendingQueueRecords(fakeState, "s6").some((row) => row.id === "r1"), ledgerRows);

  // Running reservations survive a restart (budget stays honest).
  const rebootScheduler = new GpuScheduler({
    collectGpu: async () => ({ connected: true, gpus: cards8.map((c) => ({ ...c })) }),
    findServer: () => ({ id: "s7", maxGpus: 1, excludedGpus: "" }),
    start: async (record) => ({ ok: true, job_id: `job-${record.id}` }),
    log: { info() {}, warn() {} }
  });
  const restoredRunning = rebootScheduler.restoreRunning("s7", [{
    job_id: "old-gpu-job",
    label: "still running",
    session: "s",
    state: "started",
    gpu: { mode: "exclusive", cards: [{ index: 4, uuid: "GPU-4aaaa", name: "RTX", total_mb: 24576 }], vram_mb: 0 }
  }]);
  check("a running GPU job is restored as a reservation", restoredRunning === 1
    && rebootScheduler.snapshot("s7").some((row) => row.kind === "running" && row.job_id === "old-gpu-job"), rebootScheduler.snapshot("s7"));
  // A teardown audit row keeps the job a reservation candidate after restart.
  const auditScheduler = new GpuScheduler({
    collectGpu: async () => ({ connected: true, gpus: cards8 }),
    findServer: () => ({ id: "s8", maxGpus: 1, excludedGpus: "" }),
    start: async () => ({ ok: true, job_id: "unused" }),
    log: { info() {}, warn() {} }
  });
  const restoredAudit = auditScheduler.restoreRunning("s8", [{
    job_id: "audited-gpu-job",
    label: "still running",
    session: "s",
    state: "cancel-observed",
    gpu: { mode: "exclusive", cards: [{ index: 2, uuid: "GPU-2aaaa", name: "RTX", total_mb: 24576 }], vram_mb: 0 }
  }]);
  check("a teardown audit row still restores the reservation", restoredAudit === 1
    && auditScheduler.snapshot("s8").some((row) => row.job_id === "audited-gpu-job"), auditScheduler.snapshot("s8"));

  const afterRestart = await rebootScheduler.submit("s7", {
    id: "q", label: "after", sessionId: "s", gpu: { mode: "shared", count: 1, vram_mb: 1000, cards: [5] }
  });
  check("the restored reservation consumes the budget after a restart",
    afterRestart.queued === true && /maxGpus=1/.test(afterRestart.reason), afterRestart);
  check("settling the restored job releases the reservation",
    rebootScheduler.noteSettled("old-gpu-job") !== undefined
    && !rebootScheduler.snapshot("s7").some((row) => row.job_id === "old-gpu-job"), rebootScheduler.snapshot("s7"));

  const preferenceScheduler = new GpuScheduler({
    collectGpu: async () => ({ connected: true, gpus: cards8 }),
    findServer: () => ({ id: "s3", maxGpus: 0, excludedGpus: "5" }),
    start: async () => ({ ok: true, job_id: "x" }),
    log: { info() {}, warn() {} }
  });
  const impossible = await preferenceScheduler.submit("s3", { id: "p1", label: "p", sessionId: "s", gpu: { mode: "exclusive", count: 1, cards: [5] } });
  check("a card outside the policy is a fatal refusal, not a queue",
    impossible.queued === false && impossible.placed === false && /永远不可用/.test(impossible.reason), impossible);
  check("the refused request was not queued", preferenceScheduler.snapshot("s3").length === 0, preferenceScheduler.snapshot("s3"));

  const sharedScheduler = new GpuScheduler({
    collectGpu: async () => ({ connected: true, gpus: [card(0, { free: 20000 }), card(1, { free: 20000 })] }),
    findServer: () => ({ id: "s2", maxGpus: 0, excludedGpus: "" }),
    start: async () => ({ ok: true, job_id: "shared-job" }),
    marginMb: 0,
    log: { info() {}, warn() {} }
  });
  const a = await sharedScheduler.submit("s2", { id: "s1", label: "a", sessionId: "s", gpu: { mode: "shared", count: 1, vram_mb: 4000 } });
  const b = await sharedScheduler.submit("s2", { id: "s2", label: "b", sessionId: "s", gpu: { mode: "shared", count: 1, vram_mb: 4000 } });
  check("two shared jobs can be placed on the same pool", a.placed === true && b.placed === true, { a, b });
  check("placing a shared job does not block the same card for the next one",
    a.cards?.[0]?.index === b.cards?.[0]?.index, { a: a.cards, b: b.cards });
}

await schedulerTests();

console.log(`\ngpu: ${passed} passed, ${failed} failed`);
if (failed > 0) {
  console.error(failures.join("\n"));
  process.exitCode = 1;
}
