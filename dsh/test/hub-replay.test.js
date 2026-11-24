import "../test-support/isolation.js";
import assert from "node:assert/strict";
import test from "node:test";
import {
	connectSession,
	delay,
	deliverFrames,
	disposeHub,
	get,
	post,
	startHub,
	tempRoot,
	waitFor,
} from "../test-support/hub-fixture.js";

test("replays a routed/unaccepted message after the hub restarts with the same DB", async (t) => {
	const { dir, dbPath } = tempRoot();
	let hub = await startHub(dbPath);
	disposeHub(t, () => hub, dir);

	const first = await connectSession(hub.url, { sessions: ["s1"], catalog: ["s1"] });
	t.after(() => first.close());

	const sent = await post(hub.url, "/channel/messages", {
		fromAgentId: "sender",
		toAgentId: "s1",
		content: "routed but not accepted",
		identity: "global",
	});
	assert.equal(sent.status, 201);
	const messageId = sent.body.message.messageId;
	assert.equal(sent.body.message.state, "routed");
	await waitFor(() => deliverFrames(first.frames, messageId).length === 1, {
		label: "first delivery",
	});

	const before = await get(hub.url, `/channel/messages/${messageId}/receipts`);
	assert.deepEqual(
		before.body.receipts.map((ack) => ack.state),
		["queued", "routed"],
	);

	await first.close();
	await hub.close();

	hub = await startHub(dbPath);
	const resumed = await connectSession(hub.url, { sessions: ["s1"], catalog: ["s1"] });
	t.after(() => resumed.close());

	// The message was routed to a process that disconnected before `accepted`;
	// the same session reconnecting must receive it again.
	await waitFor(() => deliverFrames(resumed.frames, messageId).length === 1, {
		label: "replay after restart",
		timeout: 2_000,
	});

	const after = await get(hub.url, `/channel/messages/${messageId}/receipts`);
	assert.equal(after.body.message.state, "routed");
});

test("delivers a routed message once across repeated hello before accepted", async (t) => {
	const { dir, dbPath } = tempRoot();
	const hub = await startHub(dbPath);
	disposeHub(t, () => hub, dir);
	const peer = await connectSession(hub.url, { sessions: ["s-once"], catalog: ["s-once"] });
	t.after(() => peer.close());

	const sent = await post(hub.url, "/channel/messages", {
		fromAgentId: "sender",
		toAgentId: "s-once",
		content: "only once",
		identity: "global",
	});
	const messageId = sent.body.message.messageId;
	await waitFor(() => deliverFrames(peer.frames, messageId).length === 1, {
		label: "first delivery",
	});

	// A catalog/hello refresh before the accepted receipt must not redeliver.
	peer.send({ type: "hello", sessions: ["s-once"], catalog: ["s-once"] });
	await delay(200);
	assert.equal(deliverFrames(peer.frames, messageId).length, 1);

	peer.send({ type: "ack", messageId, state: "accepted", actorId: "s-once", actorType: "dsh" });
	peer.send({ type: "hello", sessions: ["s-once"], catalog: ["s-once"] });
	await delay(200);
	assert.equal(deliverFrames(peer.frames, messageId).length, 1);
});

test("appends one semantic accepted receipt when the same ACK is retried", async (t) => {
	const { dir, dbPath } = tempRoot();
	const hub = await startHub(dbPath);
	disposeHub(t, () => hub, dir);

	const sent = await post(hub.url, "/channel/messages", {
		fromAgentId: "sender",
		toAgentId: "s-ack",
		content: "ack once",
		identity: "global",
	});
	const messageId = sent.body.message.messageId;
	const ack = {
		messageId,
		state: "accepted",
		actorId: "s-ack",
		actorType: "dsh",
		detail: "native accepted",
	};
	assert.equal((await post(hub.url, "/channel/acks", ack)).status, 200);
	assert.equal((await post(hub.url, "/channel/acks", ack)).status, 200);

	const receipts = await get(hub.url, `/channel/messages/${messageId}/receipts`);
	const accepted = receipts.body.receipts.filter((receipt) => receipt.state === "accepted");
	assert.equal(accepted.length, 1);
});

test("rejects an ACK written by a socket that does not own the target session", async (t) => {
	const { dir, dbPath } = tempRoot();
	const hub = await startHub(dbPath);
	disposeHub(t, () => hub, dir);
	const owner = await connectSession(hub.url, { sessions: ["s-owner"], catalog: ["s-owner"] });
	t.after(() => owner.close());
	const other = await connectSession(hub.url, { sessions: ["s-other"], catalog: ["s-other"] });
	t.after(() => other.close());

	const sent = await post(hub.url, "/channel/messages", {
		fromAgentId: "sender",
		toAgentId: "s-owner",
		content: "owned by s-owner",
		identity: "global",
	});
	const messageId = sent.body.message.messageId;
	await waitFor(() => deliverFrames(owner.frames, messageId).length === 1, {
		label: "owner delivery",
	});

	other.send({
		type: "ack",
		messageId,
		state: "accepted",
		actorId: "s-other",
		actorType: "dsh",
		detail: "foreign socket",
	});
	await delay(150);
	const receipts = await get(hub.url, `/channel/messages/${messageId}/receipts`);
	assert.deepEqual(
		receipts.body.receipts.map((receipt) => receipt.state),
		["queued", "routed"],
	);
});

test("does not replay a message that already reached accepted", async (t) => {
	const { dir, dbPath } = tempRoot();
	const hub = await startHub(dbPath);
	disposeHub(t, () => hub, dir);

	const first = await connectSession(hub.url, { sessions: ["s2"], catalog: ["s2"] });
	const sent = await post(hub.url, "/channel/messages", {
		fromAgentId: "sender",
		toAgentId: "s2",
		content: "accepted once",
		identity: "global",
	});
	const messageId = sent.body.message.messageId;
	await waitFor(() => deliverFrames(first.frames, messageId).length === 1, {
		label: "initial delivery",
	});
	first.send({ type: "ack", messageId, state: "accepted", actorId: "s2", actorType: "dsh" });
	await waitFor(
		async () =>
			(await get(hub.url, `/channel/messages/${messageId}`)).body.state === "accepted",
		{ label: "accepted receipt" },
	);
	await first.close();

	const resumed = await connectSession(hub.url, { sessions: ["s2"], catalog: ["s2"] });
	t.after(() => resumed.close());
	await delay(250);
	assert.equal(deliverFrames(resumed.frames, messageId).length, 0);
});
