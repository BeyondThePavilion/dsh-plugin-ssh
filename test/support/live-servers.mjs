// No implicit SSH target, even when running a live test file directly.
if (process.env.DSH_SSH_LIVE !== "1" || !process.env.DSH_SSH_LIVE_SERVERS) {
  console.log("SKIP: set DSH_SSH_LIVE=1 and DSH_SSH_LIVE_SERVERS to run live tests.");
  process.exit(0);
}

const targets = JSON.parse(process.env.DSH_SSH_LIVE_SERVERS);
if (!Array.isArray(targets) || !targets.length || targets.some(target =>
  ![target?.id, target?.host, target?.user].every(v => typeof v === "string" && v.trim())
)) {
  throw new Error("Expected a non-empty JSON array of servers with id, host and user.");
}
export const servers = targets.map(target => ({
  port: 22, auth: "agent", acceptNewHostKey: false, ...target
}));
