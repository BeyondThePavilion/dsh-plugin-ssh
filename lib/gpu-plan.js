/**
 * GPU placement policy — pure functions, no I/O.
 *
 * Two job modes, both expressed against the live card list:
 *
 * - **exclusive**: wait until a card has no compute processes at all; never
 *   share it with anything of ours either (the card is reserved while the job
 *   runs, so a later shared job cannot drift onto it).
 * - **shared**: land on a card whose *free* memory still covers the agent's
 *   estimate after a safety margin. Multiple shared jobs of ours may share a
 *   card (each admission is checked against the free memory at that moment);
 *   a card held by an exclusive job is never a candidate.
 *
 * Per-server policy comes from the settings page: `maxGpus` caps how many
 * distinct cards the scheduler may use (0 = all), `excludedGpus` names cards
 * that must never be allocated (index, uuid, or uuid prefix).
 */

/** Split the excluded-card setting into lowercase tokens. */
export function parseExcluded(raw) {
  return String(raw ?? "")
    .split(/[,\s]+/)
    .map((token) => token.trim().toLowerCase())
    .filter((token) => token.length > 0);
}

/** Does this card match one of the excluded tokens? */
export function isExcluded(card, tokens) {
  if (tokens.length === 0) return false;
  const index = String(card.index);
  const uuid = String(card.uuid ?? "").toLowerCase();
  return tokens.some((token) => token === index
    || (uuid.length > 0 && (uuid === token || uuid.startsWith(token)))
    || (uuid.startsWith("gpu-") && uuid.slice(4).startsWith(token)));
}

/** Stable identity used by reservations and reports. */
export function cardKey(card) {
  return String(card.uuid ?? `#${card.index}`);
}

/**
 * Cards this server may allocate: every card the policy does not exclude.
 *
 * `maxGpus` is deliberately NOT applied here: it is a concurrency budget over
 * cards *my jobs currently hold*, not a fixed prefix of indices. If cards 0 and
 * 1 are busy with someone else's work, a budget of 2 must still be able to use
 * cards 2 and 3.
 */
export function eligibleCards(cards, policy = {}) {
  const tokens = parseExcluded(policy.excludedGpus);
  return [...(cards ?? [])]
    .sort((left, right) => Number(left.index) - Number(right.index))
    .filter((card) => !isExcluded(card, tokens));
}

/** Distinct cards my running jobs already hold (keys and indices). */
function reservedSets(reservations) {
  const keys = new Set();
  const indices = new Set();
  for (const reservation of reservations) {
    for (const key of reservation?.cards ?? []) keys.add(String(key));
    for (const index of reservation?.indices ?? []) indices.add(Number(index));
  }
  return { keys, indices };
}

function emptyCard(card) {
  const processes = card.processes ?? [];
  return processes.length === 0 && Number(card.utilization_gpu ?? 0) === 0;
}

/**
 * Decide where one request lands.
 *
 * @returns {{ok:true, cards:Array}|{ok:false, reason:string}}
 */
export function planPlacement({ request, cards, reservations = [], marginMb = 1024, policy = {} }) {
  const eligible = eligibleCards(cards, policy);
  if (eligible.length === 0) {
    return { ok: false, reason: "没有可用的卡（全部被排除或 maxGpus 为 0 张）。" };
  }
  const exclusiveHeld = new Set();
  for (const reservation of reservations) {
    if (reservation?.mode !== "exclusive") continue;
    for (const key of reservation.cards ?? []) exclusiveHeld.add(key);
  }
  const mine = reservedSets(reservations);
  const holdsCard = (card) => mine.keys.has(cardKey(card)) || mine.indices.has(Number(card.index));
  const wanted = Math.max(1, Math.min(64, Math.floor(Number(request.count ?? 1) || 1)));
  const preferred = Array.isArray(request.cards) && request.cards.length > 0
    ? new Set(request.cards.map((value) => Number(value)))
    : undefined;
  const budget = Math.max(0, Math.floor(Number(policy.maxGpus ?? 0) || 0));
  const reservedCount = mine.keys.size;
  const freeCandidates = eligible
    .filter((card) => !exclusiveHeld.has(cardKey(card)))
    .filter((card) => preferred === undefined || preferred.has(Number(card.index)));

  if (request.mode === "exclusive") {
    // My own shared job on a card also disqualifies it: exclusivity means the
    // card is empty of *everyone*, including my own work.
    const idle = freeCandidates.filter((card) => emptyCard(card) && !holdsCard(card));
    if (idle.length < wanted) {
      return {
        ok: false,
        reason: `独占需要 ${wanted} 张完全空闲的卡（无进程、利用率 0），现在只有 ${idle.length} 张。`
      };
    }
    const chosen = idle.slice(0, wanted);
    if (budget > 0 && reservedCount + chosen.length > budget) {
      return {
        ok: false,
        reason: `本机已占用 ${reservedCount} 张卡，maxGpus=${budget}，这单还要新增 ${chosen.length} 张。`
      };
    }
    // Lowest index first keeps placement predictable across refreshes.
    return { ok: true, cards: chosen };
  }

  const estimate = Math.floor(Number(request.vram_mb ?? 0));
  if (!Number.isFinite(estimate) || estimate <= 0) {
    return { ok: false, reason: "共享模式需要 vram_mb：给出预计显存（MB），否则无法判断能不能放进去。" };
  }
  const needed = estimate + Math.max(0, Math.floor(Number(marginMb) || 0));
  const fits = freeCandidates.filter((card) => Number(card.memory_free_mb ?? 0) >= needed);
  if (fits.length < wanted) {
    return {
      ok: false,
      reason: `共享需要 ${wanted} 张剩余显存 ≥ ${needed}MB（估计 ${estimate} + 余量 ${marginMb}）的卡，现在只有 ${fits.length} 张。`
    };
  }
  // 空卡永远是第一优先级: an idle card (no process, 0 utilization, no
  // reservation of mine) is tried before ANY card that already carries work,
  // as long as taking it does not push this machine past `maxGpus`. Only when
  // no idle card can be used (none fits, or the budget forbids another new
  // card) do the remaining candidates decide: cards this machine already
  // holds first (reuse costs no budget), then the rest.
  const isIdleForUs = (card) => emptyCard(card) && !holdsCard(card);
  const byFree = (left, right) => Number(right.memory_free_mb ?? 0) - Number(left.memory_free_mb ?? 0)
    || Number(left.index) - Number(right.index);
  const emptySorted = fits.filter((card) => isIdleForUs(card)).sort(byFree);
  const rest = fits.filter((card) => !isIdleForUs(card));
  const reuse = rest.filter((card) => holdsCard(card)).sort(byFree);
  const fresh = rest.filter((card) => !holdsCard(card)).sort(byFree);
  const ordered = [...emptySorted, ...reuse, ...fresh];
  const chosen = [];
  let newCards = 0;
  for (const card of ordered) {
    if (chosen.length >= wanted) break;
    const cost = holdsCard(card) ? 0 : 1;
    if (budget > 0 && reservedCount + newCards + cost > budget) continue;
    chosen.push(card);
    newCards += cost;
  }
  if (chosen.length < wanted) {
    if (budget > 0 && reservedCount + newCards + 1 > budget) {
      return {
        ok: false,
        reason: `本机已占用 ${reservedCount} 张卡，maxGpus=${budget}，这单还要新增 ${Math.max(0, wanted - newCards)} 张。`
      };
    }
    return {
      ok: false,
      reason: `共享需要 ${wanted} 张可用卡，当前满足条件的只有 ${chosen.length} 张。`
    };
  }
  return { ok: true, cards: chosen };
}

/** The environment that pins a job to its planned cards. */
export function pinEnv(cards, env) {
  const list = (cards ?? []).map((card) => String(card.index)).join(",");
  if (list.length === 0) return env ?? {};
  const base = { ...(env ?? {}) };
  // An explicit user setting wins: the scheduler never silently overrides it.
  if (base.CUDA_VISIBLE_DEVICES === undefined) base.CUDA_VISIBLE_DEVICES = list;
  return base;
}

/** Compact card descriptor stored in the job ledger and reported back. */
export function describeCards(cards) {
  return (cards ?? []).map((card) => ({
    index: Number(card.index),
    uuid: card.uuid ?? null,
    name: card.name ?? null,
    total_mb: card.memory_total_mb ?? null
  }));
}
