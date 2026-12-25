import assert from "node:assert/strict";
import { registerChannel, RPC_CHANNEL } from "../lib/channel.js";

const calls = [];
const ctx = {
  connection: {
    rpc: {
      handle(channel, handler) {
        calls.push({ channel, handler });
        return () => {};
      },
    },
  },
  credentials: { describe: async () => ({ configured: false }), set: async () => {} },
};
const config = { servers: [] };
const deps = {
  packageName: "dsh-plugin-ssh",
  entryId: "ssh-service",
  readConfig: () => config,
  describeServers: () => ({}),
};
const registered = registerChannel(ctx, deps);
assert.equal(registered.ok, true);
assert.equal(calls.length, 1);
assert.equal(calls[0].channel, RPC_CHANNEL);
assert.equal(calls.length, 1, "registration uses the current host RPC API");
const handler = calls[0].handler;

const signal = new AbortController().signal;
const owner = await handler("settings.read", {}, signal, { principal: { kind: "owner" } });
assert.equal(owner.ok, true);
assert.equal(owner.value.package, "dsh-plugin-ssh");

for (const peer of [undefined, { principal: { kind: "guest" } }]) {
  const reply = await handler("settings.read", {}, signal, peer);
  assert.equal(reply.ok, false);
  assert.equal(reply.error.code, "ssh/forbidden");
}

const unknown = await handler("ssh/missing", {}, signal, { principal: { kind: "owner" } });
assert.equal(unknown.ok, false);
assert.equal(unknown.error.code, "ssh/unknown-endpoint");

const unavailable = registerChannel({ connection: {}, credentials: {} }, deps);
assert.equal(unavailable.ok, false);
assert.match(unavailable.reason, /rpc/i);

/* remote.prune / remote.unbind: local-only housekeeping endpoints */
const { dispatch, ENDPOINTS } = await import("../lib/channel.js");
assert.ok(ENDPOINTS.includes("remote.prune") && ENDPOINTS.includes("remote.unbind"));
const trimmed = await dispatch(
  { ...deps, pruneArchived: () => ({ removed: [{ workspace_id: "ws-old", root: "/p", server: "s", session: "session-old" }], count: 1 }) },
  "remote.prune", {}, signal);
assert.equal(trimmed.ok, true);
assert.equal(trimmed.value.count, 1);
const noPrune = await dispatch(deps, "remote.prune", {}, signal);
assert.equal(noPrune.ok, true);
assert.equal(noPrune.value.unavailable, true);
const unbound = await dispatch(
  { ...deps, unbindWorkspace: (req) => ({ ok: true, binding: { workspace_id: req.workspaceId, root: "/p", server: "s", session: req.session } }) },
  "remote.unbind", { workspace: "ws-a", session: "session-old" }, signal);
assert.equal(unbound.ok, true);
assert.equal(unbound.value.removed.workspace_id, "ws-a");
const emptyUnbind = await dispatch(deps, "remote.unbind", { workspace: "  " }, signal);
assert.equal(emptyUnbind.ok, false);
assert.equal(emptyUnbind.error.code, "ssh/invalid-workspace");
const seenScope = [];
const scopedRead = await dispatch(
  { ...deps, remoteSummary: (sid) => { seenScope.push(sid); return { workspaces: [], at: "t" }; } },
  "remote.read", { session_id: "session-xyz" }, signal);
assert.equal(scopedRead.ok, true);
assert.deepEqual(seenScope, ["session-xyz"]);
const unscopedRead = await dispatch(
  { ...deps, remoteSummary: (sid) => { seenScope.push(sid); return { workspaces: [], at: "t" }; } },
  "remote.read", {}, signal);
assert.equal(unscopedRead.ok, true);
assert.deepEqual(seenScope, ["session-xyz", undefined]);
console.log("channel RPC contract: passed");
