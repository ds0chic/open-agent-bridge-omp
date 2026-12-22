// Session ownership over the V4 socket: what the plugin offers, what a welcome
// grants, and which token, ID and proof its writes carry.
import "../test-support/isolation.js";
import assert from "node:assert/strict";
import test from "node:test";
import { apply, configFor, disposePlugin, fakeAgent, fakeCtx, sleep, startRustHub, waitFor } from "../test-support/host-harness.js";
import { REMOTE } from "../test-support/rust-hub.js";

/** A mounted plugin whose first hello is still unanswered. */
async function fixture(t, { id = "agent:a", followup } = {}) {
	const hub = await startRustHub({ profile: "dev", holdWelcome: true });
	const agent = fakeAgent(id, { followup });
	const ctx = fakeCtx([agent], configFor(hub, { identity: "alpha", profile: "Dev" }), { settings: true });
	t.after(async () => {
		await disposePlugin(ctx);
		await hub.close();
	});
	apply(ctx);
	const f = {
		hub, ctx, agent,
		first: await waitFor(() => hub.hellos.length && hub.socket, { label: "first hello" }),
		/** Send a frame for `agent`, whether or not the socket owns the session. */
		async frame(fields, ws = hub.socket) {
			const message = hub.store({ identity: "alpha", toAgentId: id, content: "in", attemptCount: 2, ...fields });
			hub.send({ type: "deliver", sessionId: id, message }, ws);
			await hub.flush(ws);
			return message;
		},
		async welcome() {
			hub.welcome();
			await hub.flush();
		},
		/** The next socket, after its hello. */
		async reconnected() {
			const hellos = hub.hellos.length;
			const old = hub.socket;
			await waitFor(() => hub.socket !== old && hub.hellos.length > hellos, { label: "hello on a new socket" });
			return hub.socket;
		},
		tool: (name, args, callId, caller = agent) =>
			ctx.__tools.find((tool) => tool.name === name).execute(args, { agent: caller, callId }),
		send: (callId, caller) => f.tool("bridge_send_agent_message", { to: REMOTE, content: "out" }, callId, caller),
		writes: () => hub.requests.filter(({ path }) => path === "/api/v1/send" || path === "/api/v1/reply"),
		ackRequests: () => hub.requests.filter(({ path }) => path === "/channel/ack"),
		warned: (text) => waitFor(() => ctx.__warnings.some((line) => line.includes(text)), { label: `warning "${text}"` }),
		tokenOf: (ws) => hub.connections.get(ws).token,
	};
	return f;
}

test("V4 requires current welcome, exact live session, identity, profile and authenticated acceptance", async (t) => {
	const f = await fixture(t);
	const upgrade = f.hub.connections.get(f.first).request;
	assert.deepEqual([...new URL(upgrade.url, f.hub.url).searchParams], [["profile", "dev"], ["identity", "alpha"]]);
	assert.equal(upgrade.headers["x-oab-profile"], "dev");
	assert.deepEqual(f.hub.hellos[0].sessions, ["agent:a"]);
	await f.frame();
	await assert.rejects(f.send("early"), /not registered/);
	assert.equal(f.writes().length, 0);
	await f.welcome();
	await f.frame({ identity: "other" });
	await f.frame({ toAgentId: "other" });
	await f.frame({ attemptCount: 0 });
	assert.equal(f.agent.calls.length, 0);
	const { messageId, conversationId } = await f.frame();
	const ack = await waitFor(() => f.ackRequests()[0]);
	assert.equal(ack.headers["x-oab-agent-id"], "agent:a");
	assert.equal(ack.headers["x-oab-session-token"], f.tokenOf(f.first));
	const { detail, ...proof } = ack.body;
	assert.match(detail, /^followup, native /);
	assert.deepEqual(proof, {
		identity: "alpha", conversationId, messageId, state: "accepted", actorId: "agent:a", actorType: "client", attemptCount: 2,
	});
	assert.equal(f.agent.calls.length, 1);
	assert.ok(f.hub.requests.every(({ headers }) => headers["x-oab-profile"] === "dev"));
	f.ctx.__live.delete("agent:a");
	await f.frame();
	assert.equal(f.agent.calls.length, 1);
	await assert.rejects(f.send("late"), /changed/);
});

test("V4 same execution key on lost response, different execution ≠ retry; no automatic send/reply", async (t) => {
	const f = await fixture(t);
	await f.welcome();
	f.hub.fault = () => "drop";
	await assert.rejects(f.send("s"), /outcome unknown/);
	assert.equal(f.writes().length, 1);
	f.hub.fault = undefined;
	const result = await f.send("s");
	assert.equal(result.state, "dispatched");
	assert.equal(result.delivered, false);
	f.hub.fault = (path) => path.endsWith("/status") && 503;
	const uncertain = await f.send("distinct");
	assert.equal(uncertain.messageId, f.hub.messages.at(-1).messageId);
	assert.equal(uncertain.state, "unknown");
	const { messageId } = f.hub.store({ identity: "alpha", toAgentId: "agent:a", content: "question" });
	await f.tool("bridge_reply", { messageId, content: "reply" }, "r");
	await f.tool("bridge_reply", { messageId, content: "reply" }, "r");
	assert.equal(f.hub.messages.at(-1).replyTo, messageId);
	const keys = f.writes().map(({ headers }) => headers["x-oab-client-message-id"]);
	assert.equal(keys.length, 5);
	assert.ok(keys.every(Boolean));
	assert.equal(keys[0], result.clientMessageId);
	assert.equal(keys[0], keys[1]);
	assert.notEqual(keys[1], keys[2]);
	assert.equal(keys[3], keys[4]);
	assert.ok(f.writes().every(({ headers }) => headers["x-oab-session-token"] === f.tokenOf(f.first) && headers["x-oab-agent-id"] === "agent:a"));
});

test("V4 reconnect resubmits only identical proof, under the new welcome", async (t) => {
	const f = await fixture(t);
	f.hub.fault = (_path, body) => ({ ...body, messageId: "wrong" });
	await f.welcome();
	const message = await f.frame();
	await f.warned("different receipt");
	const oldToken = f.tokenOf(f.first);
	f.hub.instanceId = "B";
	f.hub.dropConnections();
	const next = await f.reconnected();
	await f.frame({}, next); // too early: this socket has no welcome yet
	assert.equal(f.ackRequests().length, 1);
	f.hub.fault = undefined;
	await f.welcome();
	const second = await waitFor(() => f.ackRequests()[1]);
	assert.notEqual(f.tokenOf(next), oldToken);
	assert.equal(second.headers["x-oab-session-token"], f.tokenOf(next));
	assert.deepEqual(second.body, f.ackRequests()[0].body);
	f.hub.redeliver(message);
	await f.hub.flush();
	assert.equal(f.agent.calls.length, 1);
});

test("V4 rejects a catalog-only welcome and an instance mismatch", async (t) => {
	const f = await fixture(t);
	const closed = (ws) => waitFor(() => !f.hub.connections.has(ws), { label: "plugin closes the socket" });
	f.hub.send({ type: "welcome", identity: "alpha", sessions: ["catalog-only"], instanceId: f.hub.instanceId, sessionToken: "bad" });
	await closed(f.first);
	assert.equal(f.agent.calls.length, 0);
	const next = await f.reconnected();
	f.hub.send({ type: "snapshot", protocolVersion: 4, profile: "dev", instanceId: "foreign" });
	await closed(next);
});

test("V4 ambiguous invocation is never re-entered; true conflicts do not retry", async (t) => {
	const f = await fixture(t, { followup: () => { throw new Error("interrupted"); } });
	f.hub.fault = () => 409;
	await f.welcome();
	const message = await f.frame();
	await f.warned("409");
	assert.equal(f.ackRequests()[0].body.state, "unknown");
	f.hub.redeliver(message);
	await sleep(1_150);
	assert.equal(f.agent.calls.length, 1);
	assert.equal(f.ackRequests().length, 1);
});

test("V4 an unknown outcome is settled by current Hubs and by those before 2.3, and holds up no later receipt", async (t) => {
	for (const fault of [undefined, (_path, body) => ({ ...body, state: "failed", detail: `delivery_unknown: ${body.detail}` })]) {
		const f = await fixture(t, { followup: () => { throw new Error("interrupted"); } });
		f.hub.fault = fault;
		await f.welcome();
		const { messageId } = await f.frame();
		const next = await f.frame();
		await waitFor(() => f.ackRequests().length === 2);
		assert.deepEqual(f.ackRequests().map(({ body }) => [body.messageId, body.state]), [[messageId, "unknown"], [next.messageId, "unknown"]]);
		assert.deepEqual(f.ctx.__warnings, []);
	}
});

test("V4 maintenance retries the immutable acceptance, not the native action", async (t) => {
	const f = await fixture(t);
	await f.welcome();
	f.hub.fault = () => 503;
	const message = await f.frame();
	await f.warned("503");
	f.hub.fault = undefined;
	f.hub.redeliver(message);
	await waitFor(() => f.ackRequests()[1]);
	assert.equal(f.agent.calls.length, 1);
	assert.deepEqual(f.ackRequests()[0].body, f.ackRequests()[1].body);
});

test("endpoint changes clear ownership and old proof even for the same live ID", async (t) => {
	const f = await fixture(t);
	await f.welcome();
	f.hub.fault = () => 503;
	await f.frame();
	await f.warned("503");
	// The Hub is slow to read the close, so the old socket can still carry frames.
	f.first.pause();
	f.hub.connections.get(f.first).sessions = [];
	f.ctx.__configure(configFor(f.hub, { identity: "beta", profile: "Dev" }));
	const next = await f.reconnected();
	f.hub.fault = undefined;
	await f.welcome();
	const message = f.hub.store({ identity: "beta", toAgentId: "agent:a", content: "foreign" });
	f.hub.send({ type: "deliver", sessionId: "agent:a", message }, f.first);
	await f.send("new-tool");
	assert.equal(f.writes()[0].headers["x-oab-session-token"], f.tokenOf(next));
	assert.equal(f.writes()[0].body.identity, "beta");
	assert.equal(f.agent.calls.length, 1);
	assert.equal(f.ackRequests().length, 1);
});

test("Unicode DSH IDs use only the RFC 3986 encoded ID header on writes and ACKs", async (t) => {
	const f = await fixture(t, { id: "会话:a/b% !*" });
	await f.welcome();
	const { messageId } = await f.frame();
	await f.send("s");
	await f.tool("bridge_reply", { messageId, content: "reply" }, "r");
	await waitFor(() => f.hub.acks.length > 0);
	const requests = [...f.writes(), ...f.ackRequests()];
	assert.equal(requests.length, 3);
	for (const { headers } of requests) {
		assert.equal(headers["x-oab-agent-id"], undefined);
		assert.equal(headers["x-oab-agent-id-encoded"], "%E4%BC%9A%E8%AF%9D%3Aa%2Fb%25%20%21%2A");
		assert.equal(headers["x-oab-session-token"], f.tokenOf(f.first));
	}
});

test("V4 coalesces live catalog changes behind each welcome and starts fresh after reconnect", async (t) => {
	const f = await fixture(t);
	const offers = () => f.hub.hellos.map(({ sessions }) => sessions);
	const add = (id) => {
		const agent = fakeAgent(id);
		f.ctx.__live.set(id, agent);
		f.ctx.__emit("agent/created");
		return agent;
	};
	const remove = (id) => {
		f.ctx.__live.delete(id);
		f.ctx.__emit("agent/disposed");
	};
	const b = add("b-live");
	add("c");
	remove(f.agent.id);
	await sleep(160); // let the catalog debounce fire with the first hello outstanding
	assert.deepEqual(offers(), [["agent:a"]]);
	f.hub.welcome();
	await waitFor(() => offers().length === 2);
	assert.deepEqual(offers()[1], ["b-live", "c"]);
	remove("c");
	const replacement = add("c");
	await sleep(160);
	assert.equal(offers().length, 2);
	f.hub.welcome();
	await waitFor(() => offers().length === 3);
	assert.deepEqual(offers()[2], ["b-live", "c"]);
	const firstToken = f.tokenOf(f.first);
	assert.equal((await f.send("stable", b)).state, "dispatched");
	await assert.rejects(f.send("still-pending", replacement), /not registered/);
	f.hub.dropConnections(); // third welcome still pending
	const next = await f.reconnected();
	assert.deepEqual(offers().slice(3), [["b-live", "c"]]);
	await f.welcome();
	assert.equal((await f.send("current", replacement)).state, "dispatched");
	assert.deepEqual(f.writes().map(({ headers }) => headers["x-oab-session-token"]), [firstToken, f.tokenOf(next)]);
});
