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
	assert.deepEqual(selected.map((r) => r.agentId), ["active", "sleeping", "deep", "legacy"]);
	assert(selected.every((r) => r.sendable));
	assert.equal(selected[0].self, true);
	const all = await client.list("active", native, true);
	assert.deepEqual(all.map(({ agentId, status, sendable }) => [agentId, status, sendable]), [
		["active", "online", true], ["sleeping", "sleeping", true], ["deep", "deep_sleep", true],
		["legacy", "online", true], ["offline", "offline", false], ["history", "offline", false],
	]);
	assert.equal(all[1].bridgeState, "online");
	assert.deepEqual(all[1].lifecycle, rows[1].lifecycle);
	assert(requests.every(([path, options]) => path === "/api/v1/sessions?identity=qa" && options === undefined));
});

test("precise read never falls back to clearing the inbox on older Hubs", async () => {
	const calls = [];
	let status;
	const client = v2Client(async (path, options, agent) => {
		calls.push([path, options.method, JSON.parse(options.body), agent]);
		if (status) throw Object.assign(new Error("unsupported"), { status });
		return { marked: 0 };
	}, () => "scope");
	const legacy = "/api/v1/sessions/me/inbox?identity=scope";
	const exact = "/api/v1/sessions/me/inbox/read?identity=scope";
	await client.clear("me", "thread");
	await client.clear("me", "thread", []);
	assert.deepEqual(calls.splice(0), [
		[legacy, "POST", { conversationId: "thread" }, "me"],
		[exact, "POST", { conversationId: "thread", messageIds: [] }, "me"],
	]);
	for (status of [404, 405]) {
		await assert.rejects(client.clear("me", "thread", ["seen"]), { status });
		assert.deepEqual(calls.splice(0), [[exact, "POST", { conversationId: "thread", messageIds: ["seen"] }, "me"]]);
	}
});
