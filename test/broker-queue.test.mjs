/**
 * Offline tests for the server-side queue.
 *
 * GPU placement is exercised through the pure `queue.plan` op with synthetic
 * cards, because CI and this laptop have no nvidia-smi. Task lifecycle is
 * exercised end to end with non-GPU commands (a real detached job, real rc and
 * log), and a GPU task is used to prove it queues and cancels when no card is
 * visible. HOME is redirected so broker state never touches ~/.dsh.
 */

import { spawn } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { BROKER_PROTOCOL } from "../lib/remote/protocol.js";

const here = fileURLToPath(new URL(".", import.meta.url));
const runnerPath = resolve(here, "..", "runner", "runner.py");
const sleep = (ms) => new Promise((resolvePromise) => setTimeout(resolvePromise, ms));

let passed = 0;
let failed = 0;
const failures = [];

function check(name, condition, detail) {
  if (condition) {
    passed += 1;
    return;
  }
  failed += 1;
  failures.push(`${name}${detail === undefined ? "" : ` :: ${JSON.stringify(detail).slice(0, 800)}`}`);
  console.error(`✗ ${name}`, detail === undefined ? "" : detail);
}

function run(home, subcommand, payload, timeoutMs = 30000) {
  return new Promise((resolvePromise, reject) => {
    const child = spawn("python3", [runnerPath, subcommand], {
      cwd: home,
      env: { ...process.env, HOME: home },
      stdio: ["pipe", "pipe", "pipe"]
    });
    let stdout = "";
    let stderr = "";
    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      reject(new Error(`${subcommand} timeout`));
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
      resolvePromise({ code, stdout, stderr });
    });
    if (payload === undefined) child.stdin.end();
    else child.stdin.end(payload);
  });
}

function lastJson(stdout) {
  const lines = String(stdout ?? "").trim().split("\n").filter(Boolean);
  for (let index = lines.length - 1; index >= 0; index -= 1) {
    const line = lines[index].trim();
    if (!line.startsWith("{")) continue;
    try {
      return JSON.parse(line);
    } catch { /* keep looking upward */ }
  }
  return undefined;
}

function broker(home, request, timeoutMs = 40000) {
  const payload = `${JSON.stringify({ protocol: BROKER_PROTOCOL, ...request })}\n`;
  return run(home, "broker-client", payload, timeoutMs).then((out) => lastJson(out.stdout));
}

function ensure(home) {
  return run(home, "broker-ensure", undefined, 30000).then((out) => lastJson(out.stdout));
}

function readPid(home) {
  try {
    return Number(readFileSync(join(home, ".dsh", "remote", "run", "broker.pid"), "utf8").trim());
  } catch {
    return undefined;
  }
}

function stopBroker(home) {
  const pid = readPid(home);
  if (!Number.isInteger(pid) || pid <= 0) return;
  try {
    process.kill(pid, "SIGTERM");
  } catch { /* already gone */ }
}

function card(index, { uuid, name, total = 80000, used = 0, util = 0, processes = 0 } = {}) {
  return {
    index,
    uuid: uuid ?? `GPU-${index}`,
    name: name ?? `GPU ${index}`,
    total_mb: total,
    used_mb: used,
    free_mb: total - used,
    util,
    processes
  };
}

async function main() {
  const home = mkdtempSync(join(tmpdir(), "dsh-queue-"));
  try {
    const started = await ensure(home);
    check("broker starts", started?.ok === true, started);

    /* policy: defaults, normalization, clamping -------------------------- */
    {
      const got = await broker(home, { op: "queue.policy.get" });
      check("default policy is present",
        got?.ok === true
          && got?.result?.policy?.max_cards === 0
          && got?.result?.policy?.share_default === "deny"
          && got?.result?.policy?.scan_seconds === 10,
        got);

      const set = await broker(home, {
        op: "queue.policy.set",
        policy: {
          max_cards: 999,
          excluded_cards: "3, GPU-abc",
          scan_seconds: 0,
          max_non_gpu: 0,
          dedupe_seconds: 5
        }
      });
      check("policy.set clamps and normalizes",
        set?.ok === true
          && set?.result?.policy?.max_cards === 64
          && set?.result?.policy?.scan_seconds === 2
          && Array.isArray(set?.result?.policy?.excluded_cards)
          && set?.result?.policy?.excluded_cards.join(",") === "3,gpu-abc",
        set);
      // Leave a small, deterministic scan interval for the rest of the suite.
      await broker(home, {
        op: "queue.policy.set",
        policy: { max_cards: 0, excluded_cards: [], scan_seconds: 2, max_non_gpu: 0, dedupe_seconds: 5 }
      });
    }

    /* placement: pure cases ---------------------------------------------- */
    {
      const cards = [
        card(0),
        card(1, { total: 8000 }),
        card(2, { total: 8000, util: 50, processes: 1 }),
        card(3)
      ];
      const plan = (payload) => broker(home, { op: "queue.plan", cards, reservations: {}, ...payload });

      const exclusive = await plan({ request: { mode: "deny", count: 1 }, policy: { excluded_cards: [3] } });
      check("exclusive picks the lowest idle card",
        exclusive?.ok === true && exclusive?.result?.plan?.cards?.[0]?.index === 0, exclusive);

      const two = await plan({ request: { mode: "deny", count: 2 }, policy: { excluded_cards: [3] } });
      check("exclusive takes two idle cards",
        two?.ok === true && two?.result?.plan?.cards?.map((row) => row.index).join(",") === "0,1", two);

      const tooMany = await plan({ request: { mode: "deny", count: 3 }, policy: { excluded_cards: [3] } });
      check("exclusive reports a shortage instead of overcommitting",
        tooMany?.ok === true && tooMany?.result?.plan?.ok === false && /只有 2/.test(tooMany?.result?.plan?.reason),
        tooMany);

      const budget = await plan({ request: { mode: "deny", count: 2 }, policy: { max_cards: 1 } });
      check("max_cards caps the placement",
        budget?.ok === true && budget?.result?.plan?.ok === false && /max_cards=1/.test(budget?.result?.plan?.reason),
        budget);

      const shared = await plan({
        request: { mode: "allow", count: 2, vram_mb: 9000 },
        policy: { vram_margin_mb: 1000, excluded_cards: [3] }
      });
      check("shared rejects when free memory is short",
        shared?.ok === true && shared?.result?.plan?.ok === false && /只有 1/.test(shared?.result?.plan?.reason),
        shared);

      const pinned = await plan({
        request: { mode: "deny", count: 1, preferred: [3] },
        policy: { excluded_cards: [3] }
      });
      check("an excluded pinned card is fatal",
        pinned?.ok === true && pinned?.result?.plan?.fatal === true, pinned);

      const reserved = {
        "t-other": { mode: "exclusive", cards: [{ index: 0, uuid: "GPU-0" }] }
      };
      const avoid = await broker(home, {
        op: "queue.plan",
        cards,
        reservations: reserved,
        request: { mode: "deny", count: 1 }
      });
      check("an exclusive reservation removes the card from candidates",
        avoid?.ok === true && avoid?.result?.plan?.cards?.[0]?.index === 1, avoid);

      // 空卡永远是第一优先级: an idle card (no process, util 0, not held by
      // any reservation of ours) beats a card this machine already holds.
      const reuse = await broker(home, {
        op: "queue.plan",
        cards,
        reservations: { "t-mine": { mode: "shared", cards: [{ index: 1, uuid: "GPU-1" }] } },
        request: { mode: "allow", count: 1, vram_mb: 1000 },
        policy: { vram_margin_mb: 0 }
      });
      check("an empty card beats a card this machine already holds (empty first)",
        reuse?.ok === true && reuse?.result?.plan?.cards?.[0]?.index === 0, reuse);
      check("the placement decision advertises empty_first",
        reuse?.result?.plan?.policy?.empty_first === true, reuse?.result?.plan?.policy);
    }

    /* placement v2: preferred cards, shared strategy, per-card cap ------- */
    {
      const cardsV2 = [
        card(0, { name: "A100" }),
        card(1, { name: "A100" }),
        card(2, { name: "RTX4090", total: 24000 }),
        card(3, { name: "RTX4090", total: 24000 }),
      ];
      const plan2 = (payload) => broker(home, { op: "queue.plan", cards: cardsV2, reservations: {}, ...payload });

      const got = await broker(home, { op: "queue.policy.get" });
      check("policy exposes preferred_cards and the shared placement controls",
        got?.ok === true
          && Array.isArray(got?.result?.policy?.preferred_cards)
          && ["own_first", "busy_first", "spread"].includes(got?.result?.policy?.shared_placement)
          && Number(got?.result?.policy?.max_shared_per_card) >= 1,
        got?.result?.policy);

      const byName = await plan2({
        policy: { preferred_cards: ["a100"], vram_margin_mb: 0 },
        request: { mode: "allow", count: 1, vram_mb: 1000 }
      });
      check("preferred_cards ranks matching model names first",
        byName?.ok === true && byName?.result?.plan?.ok === true && byName?.result?.plan?.cards?.[0]?.name === "A100", byName);

      const namedExclusive = await plan2({
        policy: { preferred_cards: ["rtx4090"] },
        request: { mode: "deny", count: 1 }
      });
      check("preferred_cards is soft: a preferred model card is ranked first for exclusive too",
        namedExclusive?.ok === true && namedExclusive?.result?.plan?.cards?.[0]?.name === "RTX4090",
        namedExclusive);

      const byIndex = await plan2({
        policy: { preferred_cards: ["3"] },
        request: { mode: "allow", count: 1, vram_mb: 1000 }
      });
      check("preferred_cards accepts a card index",
        byIndex?.result?.plan?.cards?.[0]?.index === 3, byIndex);

      // nvidia-smi spells model names with spaces ("RTX 4090"); both the
      // spaced and compact spellings must match, and a spaced policy token
      // must survive comma-only splitting.
      const rtxCards = [
        card(0, { name: "NVIDIA GeForce RTX 3090" }),
        card(1, { name: "NVIDIA GeForce RTX 3090" }),
        card(2, { name: "NVIDIA GeForce RTX 4090" }),
        card(3, { name: "NVIDIA GeForce RTX 4090" })
      ];
      for (const token of ["rtx4090", "RTX 4090", "4090"]) {
        const prefer = await broker(home, {
          op: "queue.plan", cards: rtxCards, reservations: {},
          request: { mode: "allow", count: 1, vram_mb: 1000 },
          policy: { preferred_cards: [token], vram_margin_mb: 0 }
        });
        check(`preferred_cards matches the RTX 4090 model with token ${JSON.stringify(token)}`,
          prefer?.result?.plan?.cards?.[0]?.name?.includes("4090"), { token, prefer });
      }
      const spacedPolicy = await broker(home, {
        op: "queue.plan", cards: rtxCards, reservations: {},
        request: { mode: "deny", count: 1 },
        policy: { preferred_cards: ["RTX 4090"], vram_margin_mb: 0 }
      });
      check("a spaced model-name policy token is kept intact and ranks the 4090 first",
        spacedPolicy?.result?.plan?.cards?.[0]?.name?.includes("4090"), spacedPolicy);
      const spacedPolicyString = await broker(home, {
        op: "queue.policy.set", policy: { preferred_cards: "rtx 4090, 3090" }
      });
      check("policy.set splits preferred_cards on commas only",
        spacedPolicyString?.ok === true
          && spacedPolicyString?.result?.policy?.preferred_cards?.join("|") === "rtx 4090|3090",
        spacedPolicyString?.result?.policy?.preferred_cards);
      await broker(home, { op: "queue.policy.set", policy: { preferred_cards: [] } });

      const fallbackCards = [card(0, { name: "A100", total: 4000 }), card(1, { name: "RTX4090" }), card(2)];
      const fallback = await broker(home, {
        op: "queue.plan",
        cards: fallbackCards,
        reservations: {},
        request: { mode: "allow", count: 1, vram_mb: 6000 },
        policy: { preferred_cards: ["a100"], vram_margin_mb: 0 }
      });
      check("preferred_cards never turns into a hard exclusion",
        fallback?.ok === true && fallback?.result?.plan?.ok === true
          && fallback?.result?.plan?.cards?.[0]?.index !== 0, fallback);

      const capCards = [card(0, { free: 60000 }), card(1, { free: 60000 })];
      const base = { mode: "allow", count: 1, vram_mb: 1000 };
      const planCap = (reservations) => broker(home, {
        op: "queue.plan", cards: capCards, reservations,
        request: base, policy: { max_shared_per_card: 1, vram_margin_mb: 0, shared_placement: "own_first" }
      });
      const p1 = await planCap({});
      const p1Card = p1?.result?.plan?.cards?.[0]?.index;
      const reservationsAfter1 = { "t-1": { mode: "shared", cards: [{ index: p1Card, uuid: `GPU-${p1Card}` }] } };
      const p2 = await planCap(reservationsAfter1);
      check("the second shared job is placed on a different card once cap=1 is reached",
        p2?.result?.plan?.ok === true && p2?.result?.plan?.cards?.[0]?.index !== p1Card, { p1, p2 });
      const p3 = await planCap({
        ...reservationsAfter1,
        "t-2": { mode: "shared", cards: [{ index: p2?.result?.plan?.cards?.[0]?.index, uuid: `GPU-${p2?.result?.plan?.cards?.[0]?.index}` }] }
      });
      check("a shared job is refused when every card is at its per-card cap",
        p3?.result?.plan?.ok === false && /共享并发上限/.test(p3?.result?.plan?.reason), p3);

      // 空卡永远是第一优先级 even for busy_first / own_first: card 0 has an
      // external compute process, card 1 is idle.
      const busy = [
        card(0, { processes: 1, util: 30, total: 40000, used: 30000 }),
        card(1, { processes: 0, util: 0, total: 80000, used: 0 })
      ];
      for (const strategy of ["busy_first", "own_first", "spread"]) {
        const picked = await broker(home, {
          op: "queue.plan", cards: busy, reservations: {},
          request: { mode: "allow", count: 1, vram_mb: 2000 },
          policy: { shared_placement: strategy, vram_margin_mb: 0, max_shared_per_card: 64 }
        });
        check(`empty card is first priority under ${strategy}`,
          picked?.result?.plan?.cards?.[0]?.index === 1, { strategy, picked });
      }

      // Strategy only decides when NO empty card can be used. Here all three
      // cards carry work (non-empty): card 0 has an external process, card 1
      // has utilization without a process, card 2 is held by our shared job.
      const nonEmpty = [
        card(0, { processes: 1, util: 80, total: 20000, used: 10000 }),
        card(1, { processes: 0, util: 60, total: 20000, used: 13000 }),
        card(2, { processes: 0, util: 0, total: 20000, used: 0 })
      ];
      // With no reservation on card 2 it would be empty and would win; attach
      // our own shared reservation to it so every card carries work.
      const allBusy = [nonEmpty[0], nonEmpty[1], card(2, { processes: 1, util: 10, total: 20000, used: 5000 })];
      const heldRes = { "t-own": { mode: "shared", cards: [{ index: 2, uuid: "GPU-2" }] } };
      const planNE = (strategy, reservations = {}) => broker(home, {
        op: "queue.plan", cards: allBusy, reservations,
        request: { mode: "allow", count: 1, vram_mb: 2000 },
        policy: { shared_placement: strategy, vram_margin_mb: 0, max_shared_per_card: 64 }
      });
      const busyFirst = await planNE("busy_first");
      const bfIdx = busyFirst?.result?.plan?.cards?.[0]?.index;
      check("busy_first (with no empty card left) prefers a card another program is already using",
        busyFirst?.result?.plan?.ok === true && [0, 2].includes(bfIdx)
          && (allBusy[bfIdx]?.processes ?? 0) > 0, { busyFirst, bfIdx });
      const spreadFirst = await planNE("spread");
      const spIdx = spreadFirst?.result?.plan?.cards?.[0]?.index;
      check("spread (with no empty card left) prefers the card with no external process and lowest load",
        spreadFirst?.result?.plan?.ok === true && spIdx === 1 && (allBusy[spIdx]?.processes ?? 0) === 0,
        { spreadFirst, spIdx });
      const ownFirst = await planNE("own_first", heldRes);
      check("own_first (with no empty card left) prefers a card this machine's jobs already hold",
        ownFirst?.result?.plan?.cards?.[0]?.index === 2, ownFirst);

      // max_cards is respected: an empty card that would exceed the budget is
      // skipped; a card we already hold costs no budget and is used instead.
      const budgetCards = [
        card(0, { processes: 0, util: 0 }),
        card(1, { processes: 1, util: 40, total: 40000, used: 20000 })
      ];
      const budgetRes = { "t-own": { mode: "shared", cards: [{ index: 1, uuid: "GPU-1" }] } };
      const overBudget = await broker(home, {
        op: "queue.plan", cards: budgetCards, reservations: budgetRes,
        request: { mode: "allow", count: 1, vram_mb: 2000 },
        policy: { shared_placement: "own_first", vram_margin_mb: 0, max_shared_per_card: 64, max_cards: 1 }
      });
      check("an idle card is NOT taken when it would exceed max_cards; own held card is reused",
        overBudget?.result?.plan?.ok === true && overBudget?.result?.plan?.cards?.[0]?.index === 1, overBudget);
      const underBudget = await broker(home, {
        op: "queue.plan", cards: budgetCards, reservations: budgetRes,
        request: { mode: "allow", count: 1, vram_mb: 2000 },
        policy: { shared_placement: "own_first", vram_margin_mb: 0, max_shared_per_card: 64, max_cards: 2 }
      });
      check("under max_cards the idle card wins over the held card",
        underBudget?.result?.plan?.ok === true && underBudget?.result?.plan?.cards?.[0]?.index === 0, underBudget);

      const perRequest = await broker(home, {
        op: "queue.plan", cards: busy, reservations: {},
        request: { mode: "allow", count: 1, vram_mb: 2000, placement: "spread" },
        policy: { shared_placement: "own_first", vram_margin_mb: 0, max_shared_per_card: 64 }
      });
      check("request.placement overrides the policy default",
        perRequest?.result?.plan?.policy?.placement === "spread"
          && perRequest?.result?.plan?.cards?.[0]?.index === 1, perRequest);
    }

    /* non-GPU: submit -> run -> settle -> reap ---------------------------- */
    {
      const submitted = await broker(home, {
        op: "queue.submit",
        task_id: "t-nongpu-1",
        cmd: "echo queue-ok",
        cwd: home,
        label: "nongpu"
      });
      check("a non-GPU task is accepted and started",
        submitted?.ok === true
          && ["running", "succeeded"].includes(submitted?.result?.state)
          && Number.isInteger(submitted?.result?.pid),
        submitted);

      const waited = await broker(home, {
        op: "queue.wait",
        task_ids: ["t-nongpu-1"],
        hold_seconds: 20
      });
      check("the task settles",
        waited?.ok === true && waited?.result?.terminal === true
          && waited?.result?.tasks?.[0]?.state === "succeeded"
          && waited?.result?.tasks?.[0]?.rc === 0,
        waited);

      const log = readFileSync(join(home, ".dsh", "remote", "state", "jobs", "t-nongpu-1", "log"), "utf8");
      check("the detached job wrote its log", log.includes("queue-ok"), log);

      // queue.log: the coordinator's output pump reads the same log bytes
      // (non-consuming, advancing by next_offset, empty for pending tasks).
      const qlog = await broker(home, { op: "queue.log", task_id: "t-nongpu-1", offset: 0, max_bytes: 4096 });
      check("queue.log returns the task's log text and next_offset",
        qlog?.ok === true && /queue-ok/.test(qlog?.result?.text ?? "")
          && Number(qlog?.result?.next_offset) >= 8
          && qlog?.result?.state === "succeeded",
        qlog);
      const emptyTail = await broker(home, { op: "queue.log", task_id: "t-nongpu-1", offset: Number(qlog?.result?.next_offset), max_bytes: 4096 });
      check("queue.log at the end returns an empty text and the same offset",
        emptyTail?.ok === true && emptyTail?.result?.text === ""
          && emptyTail?.result?.next_offset === qlog?.result?.next_offset,
        emptyTail);
      const missingLog = await broker(home, { op: "queue.log", task_id: "t-does-not-exist" });
      check("queue.log on an unknown task is a typed error",
        missingLog?.ok === false && missingLog?.code === "QUEUE_TASK_NOT_FOUND", missingLog);

      await broker(home, { op: "queue.tick" });
      const settled = await broker(home, { op: "queue.status", task_id: "t-nongpu-1" });
      check("the reaper moves the task to done",
        settled?.ok === true && settled?.result?.bucket === "done" && settled?.result?.state === "succeeded",
        settled);
    }

    /* a tick prunes orphan reservations ----------------------------------- */
    {
      const reservationsPath = join(home, ".dsh", "remote", "queue", "reservations.json");
      writeFileSync(reservationsPath, JSON.stringify({
        updated_at: new Date().toISOString(),
        tasks: {
          "t-orphan-reservation": {
            mode: "exclusive",
            cards: [{ index: 0, uuid: "GPU-0" }],
            vram_mb: 0,
            started_at: "2026-01-01T00:00:00Z",
            batch_id: null
          }
        }
      }));
      const ticked = await broker(home, { op: "queue.tick" });
      check("a tick succeeds with an orphan reservation", ticked?.ok === true, ticked);
      const after = JSON.parse(readFileSync(reservationsPath, "utf8"));
      check("the next tick removes a reservation whose task is not running",
        after?.tasks?.["t-orphan-reservation"] === undefined, after);
    }

    /* idempotent submit by task_id ---------------------------------------- */
    {
      const first = await broker(home, {
        op: "queue.submit", task_id: "t-idem-1", cmd: "echo one", cwd: home
      });
      const second = await broker(home, {
        op: "queue.submit", task_id: "t-idem-1", cmd: "echo two", cwd: home
      });
      check("the same task_id is never submitted twice",
        second?.ok === true && second?.result?.cmd === "echo one"
          && second?.result?.created === first?.result?.created,
        { first, second });
      await broker(home, { op: "queue.wait", task_ids: ["t-idem-1"], hold_seconds: 15 });
      await broker(home, { op: "queue.cancel", task_id: "t-idem-1" });
    }

    /* batch wait ----------------------------------------------------------- */
    {
      for (const [index, taskId] of ["t-batch-1", "t-batch-2"].entries()) {
        await broker(home, {
          op: "queue.submit",
          task_id: taskId,
          batch_id: "bt-1",
          cmd: `echo batch-${index}`,
          cwd: home
        });
      }
      const waited = await broker(home, {
        op: "queue.wait", batch_id: "bt-1", hold_seconds: 25
      });
      check("a batch waits for all members",
        waited?.ok === true && waited?.result?.terminal === true
          && waited?.result?.tasks?.length === 2
          && waited?.result?.tasks?.every((row) => row.state === "succeeded"),
        waited);
    }

    /* wake_on_growth: queue.wait returns early on new output ------------- */
    {
      await broker(home, {
        op: "queue.submit", task_id: "t-grow-1", cmd: "sleep 3; echo first; sleep 6; echo second", cwd: home, label: "grow"
      });
      const early = await broker(home, {
        op: "queue.wait", task_ids: ["t-grow-1"], hold_seconds: 20, wake_on_growth: true
      });
      check("wake_on_growth returns as soon as a member's log grows (before the hold ends)",
        early?.ok === true && early?.result?.grew === true && Number(early?.result?.waited_s) < 10,
        early);
      // Drain the rest so the suite stays deterministic.
      await broker(home, { op: "queue.wait", task_ids: ["t-grow-1"], hold_seconds: 30 });
      await broker(home, { op: "queue.tick" });
      await broker(home, { op: "queue.cancel", task_id: "t-grow-1" });
    }

    /* non-GPU concurrency cap --------------------------------------------- */
    {
      await broker(home, { op: "queue.policy.set", policy: { max_non_gpu: 1, scan_seconds: 2 } });
      const one = await broker(home, {
        op: "queue.submit", task_id: "t-cap-1", batch_id: "bt-cap",
        cmd: "sleep 1", cwd: home
      });
      const two = await broker(home, {
        op: "queue.submit", task_id: "t-cap-2", batch_id: "bt-cap",
        cmd: "sleep 1", cwd: home
      });
      check("the first capped task runs", ["running", "succeeded"].includes(one?.result?.state), one);
      check("the second capped task waits for a slot",
        two?.result?.state === "queued" && two?.result?.position === 1, two);
      const drained = await broker(home, { op: "queue.wait", batch_id: "bt-cap", hold_seconds: 30 });
      check("the cap drains in order",
        drained?.ok === true && drained?.result?.terminal === true
          && drained?.result?.tasks?.every((row) => row.state === "succeeded"),
        drained);
      await broker(home, { op: "queue.policy.set", policy: { max_non_gpu: 0, scan_seconds: 2 } });
    }

    /* GPU task with no visible card: queue, inspect, cancel --------------- */
    {
      const submitted = await broker(home, {
        op: "queue.submit",
        task_id: "t-gpu-1",
        cmd: "nvidia-smi",
        cwd: home,
        gpus: { mode: "deny", count: 1 }
      });
      check("a GPU task waits when no card is visible",
        submitted?.ok === true && submitted?.result?.state === "queued"
          && submitted?.result?.position === 1
          && typeof submitted?.result?.reason === "string",
        submitted);

      const status = await broker(home, { op: "queue.status", task_id: "t-gpu-1" });
      check("status keeps the queue position and reason",
        status?.ok === true && status?.result?.state === "queued" && status?.result?.position === 1,
        status);

      const cancelled = await broker(home, { op: "queue.cancel", task_id: "t-gpu-1" });
      check("cancelling a queued task removes it",
        cancelled?.ok === true && cancelled?.result?.cancelled === true && cancelled?.result?.was === "queued",
        cancelled);
      const after = await broker(home, { op: "queue.status", task_id: "t-gpu-1" });
      check("the cancelled task is terminal",
        after?.ok === true && after?.result?.state === "cancelled" && after?.result?.bucket === "done",
        after);
      const again = await broker(home, { op: "queue.cancel", task_id: "t-gpu-1" });
      check("cancelling twice is idempotent",
        again?.ok === true && again?.result?.cancelled === false, again);

      const missing = await broker(home, { op: "queue.status", task_id: "t-missing" });
      check("an unknown task is typed", missing?.ok === false && missing?.code === "QUEUE_TASK_NOT_FOUND", missing);
    }

    /* durable submission: task_id idempotency + dedupe window ------------ */
    {
      const first = await broker(home, {
        op: "queue.submit",
        task_id: "t-dedupe-a",
        cmd: "echo dedupe-once",
        cwd: home,
        session: "s-dedupe"
      });
      const duplicate = await broker(home, {
        op: "queue.submit",
        task_id: "t-dedupe-b",
        cmd: "echo dedupe-once",
        cwd: home,
        session: "s-dedupe"
      });
      check("an identical submission inside the window collapses",
        duplicate?.ok === true
          && duplicate?.result?.task_id === "t-dedupe-a"
          && duplicate?.result?.deduped === true,
        { first, duplicate });

      const forced = await broker(home, {
        op: "queue.submit",
        task_id: "t-dedupe-c",
        cmd: "echo dedupe-once",
        cwd: home,
        session: "s-dedupe",
        allow_duplicate: true
      });
      check("allow_duplicate forces a new task",
        forced?.ok === true && forced?.result?.task_id === "t-dedupe-c" && forced?.result?.deduped !== true,
        forced);

      const waited = await broker(home, {
        op: "queue.wait", task_ids: ["t-dedupe-a", "t-dedupe-c"], hold_seconds: 20
      });
      check("deduped and forced tasks both settle",
        waited?.ok === true && waited?.result?.terminal === true, waited);
    }

    /* list ---------------------------------------------------------------- */
    {
      const listed = await broker(home, { op: "queue.list", limit: 50 });
      check("list reports every bucket",
        listed?.ok === true
          && Array.isArray(listed?.result?.tasks)
          && listed.result.tasks.some((row) => row.bucket === "done"),
        { count: listed?.result?.count });
    }
  } finally {
    stopBroker(home);
    await sleep(300);
    rmSync(home, { recursive: true, force: true });
  }

  console.log(`\nbroker queue: ${passed} passed, ${failed} failed`);
  if (failed > 0) {
    console.error(failures.join("\n"));
    process.exitCode = 1;
  }
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
