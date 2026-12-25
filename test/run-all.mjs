/**
 * Offline test suite: pure parsers, the job-output ring, channel validation and
 * ssh argv construction. No network, no server config, no DSH runtime.
 *
 * The live transport suite against a real host is test/transport.live.mjs and is
 * run explicitly (it opens SSH connections).
 */
import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { dirname, join } from "node:path";

const here = dirname(fileURLToPath(import.meta.url));
const suites = [
  "parsers.test.mjs",
  "contract.test.mjs",
  "ids.test.mjs",
  "route.test.mjs",
  "channel-rpc.test.mjs",
  "jobbridge.test.mjs",
  "job-slots.test.mjs",
  "shell.protocol.test.mjs",
  "runner.test.mjs",
  "runner.chaos.test.mjs",
  "broker.test.mjs",
  "broker-queue.test.mjs",
  "submission.test.mjs",
  "remote.tools.test.mjs",
  "reconcile.test.mjs",
  "git.test.mjs",
  "transfer.test.mjs",
  "alerts.test.mjs",
  "metrics.test.mjs",
  "lsp.test.mjs",
  "gpu.test.mjs",
  "queue-jobs.test.mjs",
  "panel.test.mjs",
  "plugin.test.mjs"
];
let failed = 0;
for (const suite of suites) {
  console.log(`\n######## ${suite} ########`);
  const result = spawnSync(process.execPath, [join(here, suite)], { stdio: "inherit" });
  if (result.status !== 0) failed += 1;
}
console.log(failed === 0 ? "\nALL SUITES PASSED" : `\n${failed} SUITE(S) FAILED`);
process.exit(failed === 0 ? 0 : 1);
