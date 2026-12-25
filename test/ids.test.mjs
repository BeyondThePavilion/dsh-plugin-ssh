/**
 * Server-id derivation and the settings projection. The id is the key the tools
 * and the panel share, so a collision or a silent re-derivation would make the
 * UI address a different server than the model does.
 */
import { serverProjection, Config } from "../lib/index.js";

let pass = 0, fail = 0;
const check = (n, c, x) => { if (c) { pass++; console.log("  ok  " + n); } else { fail++; console.log("FAIL  " + n + (x !== undefined ? " :: " + JSON.stringify(x) : "")); } };

console.log("-- derivation --");
const p = serverProjection(Config({ servers: [
  { name: "实验室 A100", host: "gpu1.example.edu", user: "demo", port: 2222, auth: "password", credentialRef: "SSH_LAB" },
  { host: "10.0.0.5", user: "demo" },
  { name: "incomplete", host: "", user: "" },
  { id: "explicit-id", host: "a.example", user: "u" },
]}));
check("3 usable servers", p.servers.length === 3, p.servers.length);
check("4 entries: every raw row keeps a write coordinate", p.entries.length === 4, p.entries.length);
// Non-ASCII must be encoded rather than dropped, or 「实验室 A100」/「机房 A100」
// would both collapse to `a100` and the tools could not tell them apart. The
// encoding is one `u<codepoint hex>` per character, so 实验室 becomes u5b9eu9a8cu5ba4.
check("CJK name encoded, not dropped", /^(u[0-9a-f]+)+-a100$/.test(p.servers[0].id), p.servers[0].id);
check("ascii part survived the encoding", p.servers[0].id.endsWith("-a100"), p.servers[0].id);
check("id is ASCII-safe for tool arguments", /^[\x20-\x7e]+$/.test(p.servers[0].id), p.servers[0].id);
check("entries mirror the resolved id", p.entries[0].resolved_id === p.servers[0].id, p.entries[0]);
check("host-derived id when unnamed", p.servers[1].id === "10-0-0-5", p.servers[1].id);
check("explicit id wins", p.servers[2].id === "explicit-id", p.servers[2].id);
check("incomplete row flagged", p.entries[2].complete === false, p.entries[2]);
check("incomplete row never reaches the tools", !p.servers.some((s) => s.host === ""));
check("port defaulted to 22", p.servers[1].port === 22, p.servers[1].port);
check("auth normalized to agent", p.servers[1].auth === "agent", p.servers[1].auth);
check("password auth preserved", p.servers[0].auth === "password", p.servers[0].auth);
check("global timeouts injected", p.servers[0].timeoutMs === 30000 && p.servers[0].connectTimeoutMs === 10000);

console.log("-- CIDR hostnames stay distinct --");
const cidr = serverProjection(Config({ servers: [
  { host: "10.0.0.1", user: "u" }, { host: "10.0.0.2", user: "u" }, { host: "10.0.0.3", user: "u" },
]}));
check("three IPs -> three ids", new Set(cidr.servers.map((s) => s.id)).size === 3, cidr.servers.map((s) => s.id));

console.log("-- duplicate ids get suffixed, entries stay aligned --");
const dup = serverProjection(Config({ servers: [
  { id: "same", host: "a", user: "u" }, { id: "same", host: "b", user: "u" }, { id: "same", host: "c", user: "u" },
]}));
check("distinct ids", new Set(dup.servers.map((s) => s.id)).size === 3, dup.servers.map((s) => s.id));
check("suffix sequence -2 then -3", dup.servers.map((s) => s.id).join(",") === "same,same-2,same-3", dup.servers.map((s) => s.id));
check("entries mirror the suffixed ids", dup.entries.map((e) => e.resolved_id).join(",") === "same,same-2,same-3", dup.entries.map((e) => e.resolved_id));

console.log("-- same-model servers with different CJK names do not collide --");
const collide = serverProjection(Config({ servers: [
  { name: "实验室 A100", host: "a", user: "u" }, { name: "机房 A100", host: "b", user: "u" },
]}));
check("two distinct ids", new Set(collide.servers.map((s) => s.id)).size === 2, collide.servers.map((s) => s.id));

console.log("-- degenerate inputs --");
check("no servers array", serverProjection(Config({})).servers.length === 0);
check("servers: null tolerated", serverProjection({ servers: null }).servers.length === 0);
check("non-array tolerated", serverProjection({ servers: "nope" }).entries.length === 0);

console.log(`\n${pass} passed, ${fail} failed`);
process.exit(fail === 0 ? 0 : 1);
