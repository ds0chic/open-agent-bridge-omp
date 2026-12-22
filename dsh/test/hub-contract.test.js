// The rest of the suite runs the plugin against the in-memory `rust-hub.js`.
// These checks run against that stand-in and against the real `oab-server`, so
// the two cannot drift apart unseen in what the plugin relies on.
import { needsServer, startOabServer } from "../test-support/oab-server.js";
import assert from "node:assert/strict";
import test from "node:test";
import { WebSocket } from "ws";
import { startRustHub, waitFor } from "../test-support/host-harness.js";

const A = "contract-a";
const B = "会话:b% !*";
const ENCODED_B = "%E4%BC%9A%E8%AF%9D%3Ab%25%20%21%2A";

/** A bare V4 client: records frames and sends what it is told. */
async function connect(hub) {
	const ws = new WebSocket(`${hub.url.replace("http", "ws")}/ws?profile=${hub.profile}&identity=global`);
	const frames = [];
	ws.on("message", (data) => frames.push(JSON.parse(String(data))));
	const frame = (type, match = () => true) =>
		waitFor(() => frames.find((entry) => entry.type === type && match(entry)), { label: `${type} frame` });
	return {
		frame, frames,
		snapshot: await frame("snapshot"),
		hello: (sessions) => ws.send(JSON.stringify({
			type: "hello", pid: process.pid, host: "127.0.0.1", identity: "global", processName: "contract",
			sessions, catalog: sessions, names: {}, projects: {},
		})),
		close: () => new Promise((resolve) => { ws.once("close", resolve); ws.close(); }),
	};
}

async function contract(hub) {
	const request = async (method, path, headers, body) => {
		const response = await fetch(hub.url + path, { method, headers: { "content-type": "application/json", ...headers }, body: body && JSON.stringify(body) });
		return { status: response.status, body: await response.json().catch(() => undefined) };
	};

	const health = await request("GET", "/health", { "x-oab-profile": hub.profile.toUpperCase() });
	const { product, protocolMajor, status, hub: info } = health.body;
	assert.deepEqual({ product, protocolMajor, status }, { product: "open-agent-bridge", protocolMajor: 2, status: "ok" });
	assert.deepEqual([info.protocol, info.profile, info.port], [4, hub.profile, hub.port]);
	assert.equal((await request("GET", "/health", { "x-oab-profile": "another" })).status, 409);

	const client = await connect(hub);
	const { protocolVersion, profile, instanceId } = client.snapshot;
	assert.deepEqual({ protocolVersion, profile, instanceId }, { protocolVersion: 4, profile: hub.profile, instanceId: info.instanceId });
	client.hello([A, B]);
	const { sessionToken: token, sessions, ...welcome } = await client.frame("welcome");
	assert.deepEqual(welcome, { type: "welcome", identity: "global", instanceId });
	assert.deepEqual(sessions.toSorted(), [A, B]);
	assert.match(token, /^[!-~]+$/);

	const asA = { "x-oab-session-token": token, "x-oab-agent-id": A };
	const asB = { "x-oab-session-token": token, "x-oab-agent-id-encoded": ENCODED_B };
	const send = (headers, fields) => request("POST", "/api/v1/send", headers, {
		target: B, fromAgentId: A, fromAgentName: "a", message: "text", identity: "global", autoHeal: false, ...fields,
	});
	for (const [label, expected, headers, fields] of [
		["no proof for a live session", 401, {}],
		["a wrong token", 401, { ...asA, "x-oab-session-token": "wrong" }],
		["a token without a session", 401, { "x-oab-session-token": token }],
		["a token for a session that is not live", 401, { ...asA, "x-oab-agent-id": "gone" }],
		["both forms of the ID", 400, { ...asA, ...asB }],
		["another session's proof", 403, asB],
		["another profile", 409, { ...asA, "x-oab-profile": "another" }],
		["a target that is not live", 409, asA, { target: "gone" }],
		["an empty message", 400, asA, { message: "  " }],
	]) {
		assert.equal((await send(headers, fields)).status, expected, label);
	}
	assert.deepEqual(client.frames.filter(({ type }) => type === "deliver"), [], "a refused send was delivered");

	const sent = await send(asA, { mode: "steer" });
	assert.equal(sent.status, 201);
	const { messageId, conversationId } = sent.body.message;
	const delivery = await client.frame("deliver");
	const { fromAgentId, content, mode, attemptCount, identity, createdAt } = delivery.message;
	assert.equal(delivery.sessionId, B);
	assert.deepEqual([delivery.message.messageId, delivery.message.conversationId], [messageId, conversationId]);
	assert.deepEqual({ fromAgentId, content, mode, attemptCount, identity }, { fromAgentId: A, content: "text", mode: "steer", attemptCount: 1, identity: "global" });
	assert.equal(typeof createdAt, "number");

	const statusPath = `/channel/messages/${conversationId}/${messageId}/status?identity=global`;
	// The Hub records its own receipt after it wrote the frame.
	const before = await waitFor(async () => {
		const { body } = await request("GET", statusPath);
		return body.state === "dispatched" && body;
	}, { label: "dispatched status" });
	assert.equal(before.deliveredEarlier, false);

	const ack = (headers, fields) => request("POST", "/channel/ack", headers, {
		identity: "global", conversationId, messageId, state: "accepted", actorId: B, actorType: "client", attemptCount: 1, detail: "proof", ...fields,
	});
	for (const [label, expected, headers, fields] of [
		["no proof", 409, {}],
		["a wrong token", 401, { ...asB, "x-oab-session-token": "wrong" }],
		["another session", 409, asA],
		["another attempt", 409, asB, { attemptCount: 2 }],
		["another conversation", 409, asB, { conversationId: "other" }],
		["another identity", 409, asB, { identity: "other" }],
		["a message that does not exist", 409, asB, { messageId: "gone" }],
	]) {
		assert.equal((await ack(headers, fields)).status, expected, `ACK with ${label}`);
	}
	const receiptOf = async (fields) => {
		const { status, body: { timestamp, ...receipt } } = await ack(asB, fields);
		assert.equal(status, 200);
		assert.equal(typeof timestamp, "number");
		return receipt;
	};
	const receipt = { conversationId, messageId, state: "accepted", actorId: B, actorType: "client", attemptCount: 1, detail: "proof" };
	assert.deepEqual(await receiptOf(), receipt);
	assert.equal((await request("GET", statusPath)).body.state, "accepted");

	const snapshot = (await request("GET", `/channel/messages/${messageId}?identity=global`)).body;
	assert.deepEqual(snapshot.messages.map((message) => message.messageId), [messageId]);
	assert.ok(snapshot.acknowledgements.some((entry) => entry.state === "accepted" && entry.messageId === messageId));

	const answered = await request("POST", "/api/v1/reply", asB, {
		fromAgentId: B, fromAgentName: "b", agentId: A, conversationId, replyTo: messageId, message: "answer", identity: "global",
	});
	assert.equal(answered.status, 201);
	assert.equal(answered.body.message.conversationId, conversationId);
	const answer = await client.frame("deliver", ({ sessionId }) => sessionId === A);
	assert.deepEqual([answer.message.content, answer.message.fromAgentId], ["answer", B]);

	const second = (await send(asA, { message: "second" })).body.message;
	assert.deepEqual(await receiptOf({ messageId: second.messageId, state: "unknown", detail: "threw" }),
		{ ...receipt, messageId: second.messageId, state: "unknown", detail: "delivery_unknown: threw" });
	const inbox = (await request("GET", `/api/v1/sessions/${encodeURIComponent(B)}/inbox?identity=global&pending=false`)).body;
	assert.deepEqual(inbox.map((message) => message.messageId), [second.messageId, messageId]);

	// One live owner per session: a second connection is refused, then admitted.
	const rival = await connect(hub);
	rival.hello([A]);
	assert.equal((await rival.frame("error")).error, "session already owned");
	assert.equal((await send(asA)).status, 201);
	await client.close();
	await waitFor(async () => {
		rival.hello([A]);
		return rival.frames.find(({ type }) => type === "welcome");
	}, { label: "welcome after the owner left" });
	assert.notEqual((await rival.frame("welcome")).sessionToken, token);
	assert.equal((await send(asA)).status, 401);
	await rival.close();
}

for (const [name, options, start] of [
	["the in-memory stand-in", {}, () => startRustHub({ profile: "dsh-test" })],
	["oab-server", needsServer, () => startOabServer()],
]) {
	test(`Hub contract: ${name}`, options, async () => {
		const hub = await start();
		try {
			await contract(hub);
		} finally {
			await hub.close();
		}
	});
}
