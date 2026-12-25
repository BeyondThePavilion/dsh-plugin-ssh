/**
 * Metric lines in a training log: JSONL, CSV tables and `key=value` records.
 *
 * The alert scanner in `detach.js` works line-by-line with regexes, which
 * catches "loss nan" in prose but cannot compare step 900 with the baseline of
 * the last 40 steps. This module turns the structured lines into numbers so a
 * loss spike — the failure that looks healthy in a tail of text — becomes an
 * alert of its own.
 *
 * Deliberately narrow: a finite set of shapes, a rolling window, one ratio.
 * Anything unrecognised stays a log line, never a guess.
 */

/** Keys whose non-finite value or spike is worth an alert. */
function isLossLike(key) {
  const lower = key.toLowerCase();
  return lower.includes("loss") || lower === "ppl" || lower === "perplexity" || lower.endsWith("/loss");
}

const NONFINITE = "__dsh_nonfinite__";

function toNumber(token) {
  const text = String(token).trim().toLowerCase();
  if (text === "nan" || text === "inf" || text === "+inf" || text === "infinity") return Number.NaN;
  if (text === "-inf" || text === "-infinity") return Number.NEGATIVE_INFINITY;
  const value = Number(text);
  return Number.isFinite(value) || Number.isNaN(value) ? value : undefined;
}

function round(value) {
  if (!Number.isFinite(value)) return String(value);
  return Number(value.toPrecision(4));
}

function medianOf(values) {
  const sorted = [...values].sort((left, right) => left - right);
  const middle = Math.floor(sorted.length / 2);
  return sorted.length % 2 === 0 ? (sorted[middle - 1] + sorted[middle]) / 2 : sorted[middle];
}

function splitCsv(line) {
  return line.split(",").map((field) => field.trim());
}

function looksLikeHeader(fields) {
  if (fields.length < 2) return false;
  const named = fields.every((field) => /^[A-Za-z_][A-Za-z0-9 _./%()-]*$/.test(field));
  return named && fields.some((field) => /step|iter|epoch|loss|acc|ppl|time|lr/i.test(field));
}

/** `{"step": 12, "loss": 0.4}` — including Python's bare NaN/Infinity tokens. */
function parseJson(line) {
  const text = line.trim();
  if (!text.startsWith("{") || !text.endsWith("}")) return undefined;
  const normalized = text.replace(
    /([:,\[]\s*)(-?(?:Infinity|NaN))(?=\s*[,}\]])/g,
    (_match, before) => `${before}"${NONFINITE}"`
  );
  let parsed;
  try {
    parsed = JSON.parse(normalized);
  } catch {
    return undefined;
  }
  if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) return undefined;
  const values = {};
  let step;
  const take = (key, raw) => {
    if (raw === NONFINITE) {
      values[key] = Number.NaN;
      return;
    }
    if (typeof raw === "number") {
      values[key] = raw;
      return;
    }
    if (typeof raw === "string") {
      const numeric = toNumber(raw);
      if (numeric !== undefined) values[key] = numeric;
    }
  };
  for (const [key, raw] of Object.entries(parsed)) {
    if (/^(step|global_step|iter|iteration)$/i.test(key)) {
      const numeric = typeof raw === "number" ? raw : toNumber(raw);
      if (Number.isFinite(numeric)) step = numeric;
      continue;
    }
    if (raw !== null && typeof raw === "object" && !Array.isArray(raw)) {
      // One level of nesting: `{"metrics": {"loss": 0.4}}`.
      for (const [innerKey, innerRaw] of Object.entries(raw)) take(innerKey, innerRaw);
      continue;
    }
    take(key, raw);
  }
  if (Object.keys(values).length === 0) return undefined;
  return { step, values, source: "json" };
}

/** `key=value`, `key: value`, `key=value key2=value2` on one line. */
function parsePairs(line) {
  const values = {};
  let step;
  const pattern = /([A-Za-z_][A-Za-z0-9_./-]*)\s*[=:]\s*(-?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][-+]?\d+)?|nan|inf|-inf)/g;
  let match;
  while ((match = pattern.exec(line)) !== null) {
    const key = match[1];
    const value = toNumber(match[2]);
    if (value === undefined) continue;
    if (/^(step|global_step|iter|iteration)$/i.test(key)) {
      if (Number.isFinite(value)) step = value;
      continue;
    }
    values[key] = value;
  }
  if (Object.keys(values).length === 0) return undefined;
  return { step, values, source: "pairs" };
}

/**
 * Rolling metric reader for one job's log stream.
 *
 * `observe(text)` accepts exactly the bytes read from the job since the last
 * call (the mirror already keeps that offset) and returns alert-shaped entries
 * for non-finite loss values and spikes over the window median.
 */
export class MetricTracker {
  constructor(options = {}) {
    this.window = options.window ?? 40;
    this.spikeRatio = options.spikeRatio ?? 3;
    this.minSamples = options.minSamples ?? 5;
    this.series = new Map();
    this.columns = undefined;
    this.last = undefined;
  }

  _csv(line) {
    const fields = splitCsv(line);
    if (fields.length < 2) return undefined;
    const numbers = fields.map((field) => (/^\s*-?(?:\d|\.\d)/.test(field) || /^(?:nan|inf)$/i.test(field) ? toNumber(field) : undefined));
    if (numbers.every((value) => value === undefined)) {
      if (this.columns === undefined && looksLikeHeader(fields)) this.columns = fields;
      return undefined;
    }
    if (this.columns === undefined || fields.length !== this.columns.length) return undefined;
    const values = {};
    let step;
    this.columns.forEach((name, index) => {
      const value = numbers[index];
      if (value === undefined) return;
      if (/^(step|global_step|iter|iteration)$/i.test(name)) {
        if (Number.isFinite(value)) step = value;
        return;
      }
      values[name] = value;
    });
    if (Object.keys(values).length === 0) return undefined;
    return { step, values, source: "csv" };
  }

  _line(raw) {
    const line = String(raw ?? "").trim();
    if (line.length === 0) return undefined;
    // A header carries no digits, so it is recognised before the digit gate.
    if (this.columns === undefined && line.includes(",")) {
      const fields = splitCsv(line);
      if (looksLikeHeader(fields)) {
        this.columns = fields;
        return undefined;
      }
    }
    if (!/\d/.test(line)) return undefined;
    return parseJson(line) ?? this._csv(line) ?? parsePairs(line);
  }

  observe(text) {
    const alerts = [];
    for (const raw of String(text ?? "").split("\n")) {
      const observation = this._line(raw);
      if (observation === undefined) continue;
      this.last = observation;
      const step = observation.step === undefined ? "?" : observation.step;
      for (const [key, value] of Object.entries(observation.values)) {
        if (!Number.isFinite(value)) {
          alerts.push({
            kind: isLossLike(key) ? "loss-nan" : "metric-nan",
            line: step === "?" ? `${key} 非有限值` : `step ${step} 的 ${key} 非有限值`
          });
          continue;
        }
        const window = this.series.get(key) ?? [];
        if (isLossLike(key) && window.length >= this.minSamples) {
          const baseline = medianOf(window);
          if (baseline > 0 && value > baseline * this.spikeRatio) {
            alerts.push({
              kind: "loss-spike",
              line: `step ${step} 的 ${key}=${round(value)} 是窗口基线 ${round(baseline)} 的 ${this.spikeRatio} 倍以上`
            });
          }
        }
        window.push(value);
        if (window.length > this.window) window.shift();
        this.series.set(key, window);
      }
    }
    return alerts;
  }

  /** The newest step and its metrics, for the ledger and the panel. */
  snapshot() {
    if (this.last === undefined) return undefined;
    const values = {};
    for (const [key, value] of Object.entries(this.last.values)) {
      values[key] = Number.isFinite(value) ? value : String(value);
    }
    return {
      step: this.last.step ?? null,
      values,
      at: new Date().toISOString()
    };
  }
}
