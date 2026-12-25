/**
 * Metric parsing and spike detection for job logs.
 *
 * The text alert scanner sees "loss nan" but not "loss went from 0.5 to 2.5".
 * These checks pin the shapes that are parsed (JSONL incl. Python's bare NaN,
 * CSV with a header, `key=value`), the snapshot that reaches the ledger, and the
 * one rule that matters: a loss more than 3× its rolling median is an alert.
 */

import { MetricTracker } from "../lib/remote/metrics.js";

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

/* jsonl ---------------------------------------------------------------- */
{
  const tracker = new MetricTracker();
  const alerts = tracker.observe('{"step": 5, "loss": 0.5, "lr": 0.0001}\n{"step": 6, "loss": 0.4}\n');
  check("jsonl lines produce no alert", alerts.length === 0, alerts);
  const snapshot = tracker.snapshot();
  check("jsonl snapshot keeps the newest step", snapshot?.step === 6, snapshot);
  check("jsonl snapshot keeps numeric metrics", snapshot?.values?.loss === 0.4, snapshot);
  check("jsonl ignores non-numeric fields", snapshot?.values?.lr === undefined, snapshot);

  const nested = new MetricTracker();
  nested.observe('{"step": 3, "metrics": {"loss": 0.25, "acc": 0.9}}\n');
  check("one nesting level is flattened", nested.snapshot()?.values?.loss === 0.25 && nested.snapshot()?.values?.acc === 0.9, nested.snapshot());
}

/* python's bare NaN ---------------------------------------------------- */
{
  const tracker = new MetricTracker();
  const alerts = tracker.observe('{"step": 7, "loss": NaN}\n');
  check("bare NaN in jsonl is an alert", alerts.some((alert) => alert.kind === "loss-nan"), alerts);
  check("bare NaN is named with its step", String(alerts[0]?.line ?? "").includes("step 7"), alerts);
  check("a non-finite value is stringified in the snapshot for JSON safety", tracker.snapshot()?.values?.loss === "NaN", tracker.snapshot());
}

/* csv ------------------------------------------------------------------ */
{
  const tracker = new MetricTracker();
  tracker.observe("step,loss,lr\n");
  const alerts = tracker.observe("4,0.75,0.001\n");
  check("csv header is learned without a sample", alerts.length === 0, alerts);
  const snapshot = tracker.snapshot();
  check("csv row maps columns to values", snapshot?.step === 4 && snapshot?.values?.loss === 0.75 && snapshot?.values?.lr === 0.001, snapshot);
}

/* key=value ------------------------------------------------------------ */
{
  const tracker = new MetricTracker();
  tracker.observe("epoch=2 step=9 loss=0.33 lr=1e-4\n");
  const snapshot = tracker.snapshot();
  check("key=value pairs are parsed", snapshot?.step === 9 && snapshot?.values?.loss === 0.33, snapshot);
}

/* prose stays prose ---------------------------------------------------- */
{
  const tracker = new MetricTracker();
  tracker.observe("run collapsed after the LR schedule kicked in\n");
  check("a prose line is not invented into metrics", tracker.snapshot() === undefined, tracker.snapshot());
}

/* spike ---------------------------------------------------------------- */
{
  const tracker = new MetricTracker();
  for (let step = 0; step < 6; step += 1) tracker.observe(`{"step": ${step}, "loss": 0.5}\n`);
  const alerts = tracker.observe('{"step": 6, "loss": 2.5}\n');
  check("a loss 5× the baseline is a spike", alerts.some((alert) => alert.kind === "loss-spike"), alerts);
  check("the spike names step, value and baseline", /step 6/.test(alerts[0]?.line ?? "")
    && /2\.5/.test(alerts[0]?.line ?? "") && /0\.5/.test(alerts[0]?.line ?? ""), alerts);

  const mild = new MetricTracker();
  for (let step = 0; step < 6; step += 1) mild.observe(`{"step": ${step}, "loss": 0.5}\n`);
  check("a mild rise is not a spike", mild.observe('{"step": 6, "loss": 0.8}\n').length === 0);

  const warming = new MetricTracker();
  warming.observe('{"step": 0, "loss": 5}\n{"step": 1, "loss": 4}\n{"step": 2, "loss": 9}\n');
  check("early steps are not judged before the window fills", warming.observe('{"step": 3, "loss": 20}\n').length === 0);
}

/* non-loss non-finite -------------------------------------------------- */
{
  const tracker = new MetricTracker();
  const alerts = tracker.observe('{"step": 1, "accuracy": NaN}\n');
  check("a non-loss NaN is still reported", alerts.some((alert) => alert.kind === "metric-nan"), alerts);
}

console.log(`\nmetrics: ${passed} passed, ${failed} failed`);
if (failed > 0) {
  console.error(failures.join("\n"));
  process.exitCode = 1;
}
