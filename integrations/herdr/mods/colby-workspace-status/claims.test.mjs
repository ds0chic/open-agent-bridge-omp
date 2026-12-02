import test from "node:test";
import assert from "node:assert/strict";
import { claimOf } from "./classify.js";

const role = { name: "r", spawn: { nonce: "n1" } };
const agent = (id, remarks = "bind:n1", healthy = true) => ({ agentId: `agent-${id}`, healthy, session: { id, remarks } });

test("claims require a healthy session and the complete whitespace-delimited nonce", () => {
  for (const candidate of [agent("s", "bind:n1", false), agent("s", "bind:n10"), agent("s", "xbind:n1")]) {
    assert.equal(claimOf(role, [candidate], { roles: [role] }), undefined);
  }
  assert.equal(claimOf(role, [agent("s", "worker bind:n1 ready")], { roles: [role] }).session.id, "s");
});

test("distinct sessions with one nonce are ambiguous; duplicate agents for one session are not", () => {
  assert.equal(claimOf(role, [agent("a"), agent("b")], { roles: [role] }), undefined);
  assert.equal(claimOf(role, [agent("a"), { ...agent("a"), agentId: "second-a" }], { roles: [role] }).session.id, "a");
});

test("an occupied session cannot be claimed or evict its role", () => {
  const topology = { roles: [role, { name: "owner", session: "a" }], routes: [["owner", "r"]] };
  assert.equal(claimOf(role, [agent("a")], topology), undefined);
  assert.deepEqual(topology.roles.map(r => [r.name, r.session]), [["r", undefined], ["owner", "a"]]);
});
