import test from "node:test";
import assert from "node:assert/strict";
import { v2Client } from "../lib/v2.js";

test("V2 agent list separates lifecycle and transport; online-only means sendable", async () => {
	const rows = [
		{ agentId: "active", bridgeState: "online", lifecycle: { state: "active" } },
		{ agentId: "sleeping", bridgeState: "online", lifecycle: { state: "sleeping", wakeable: true } },
		{ agentId: "deep", bridgeState: "surrogate_online", lifecycle: { state: "deep_sleep" } },
		{ agentId: "legacy", bridgeState: "surrogate_online" },
		{ agentId: "offline", bridgeState: "recoverable", lifecycle: { state: "active" } },
		{ nativeSessionId: "history", bridgeState: "unbridged" },
	];
	const native = new Map([["sleeping", { status: "busy" }], ["offline", { status: "busy" }]]);
	const requests = [];
	const client = v2Client(async (path, options) => {
		requests.push([path, options]);
		return rows;
	}, () => "qa");
	const selected = await client.list("active", native, false);
	assert.deepEqual(selected.map((r) => r.agentId), ["active", "legacy"]);
	assert(selected.every((r) => r.sendable));
	assert.equal(selected[0].self, true);
	const all = await client.list("active", native, true);
	assert.deepEqual(all.map(({ agentId, status, sendable }) => [agentId, status, sendable]), [
		["active", "online", true], ["sleeping", "sleeping", false], ["deep", "deep_sleep", false],
		["legacy", "online", true], ["offline", "offline", false], ["history", "offline", false],
	]);
	assert.equal(all[1].bridgeState, "online");
	assert.deepEqual(all[1].lifecycle, rows[1].lifecycle);
	assert(requests.every(([path, options]) => path === "/api/v1/sessions?identity=qa" && options === undefined));
});
