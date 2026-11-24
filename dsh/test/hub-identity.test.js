import "../test-support/isolation.js";
import assert from "node:assert/strict";
import test from "node:test";
import {
	connectSession,
	deliverFrames,
	disposeHub,
	get,
	post,
	startHub,
	tempRoot,
} from "../test-support/hub-fixture.js";

test("does not mark an MCP target routed across the identity wall", async (t) => {
	const { dir, dbPath } = tempRoot();
	const hub = await startHub(dbPath);
	disposeHub(t, () => hub, dir);

	assert.equal(
		(
			await post(hub.url, "/agents", {
				agentId: "mcp-tenant-a",
				kind: "mcp",
				name: "tenant-a client",
				identity: "tenant-a",
			})
		).status,
		200,
	);

	const sent = await post(hub.url, "/channel/messages", {
		fromAgentId: "sender",
		toAgentId: "mcp-tenant-a",
		content: "must not cross the identity wall",
		identity: "tenant-b",
	});
	assert.equal(sent.status, 201);
	assert.equal(sent.body.message.state, "queued");
	assert.equal(sent.body.delivered, false);

	const receipts = await get(hub.url, `/channel/messages/${sent.body.message.messageId}/receipts`);
	assert.deepEqual(
		receipts.body.receipts.map((ack) => ack.state),
		["queued"],
	);
});

test("does not deliver a targeted message to a DSH socket in another identity", async (t) => {
	const { dir, dbPath } = tempRoot();
	const hub = await startHub(dbPath);
	disposeHub(t, () => hub, dir);
	const peer = await connectSession(hub.url, {
		identity: "global",
		sessions: ["s-global"],
		catalog: ["s-global"],
	});
	t.after(() => peer.close());

	const sent = await post(hub.url, "/channel/messages", {
		fromAgentId: "sender",
		toAgentId: "s-global",
		content: "wrong namespace",
		identity: "tenant-other",
	});
	assert.equal(sent.status, 201);
	assert.equal(sent.body.message.state, "queued");
	await new Promise((resolve) => setTimeout(resolve, 150));
	assert.equal(deliverFrames(peer.frames, sent.body.message.messageId).length, 0);
});
