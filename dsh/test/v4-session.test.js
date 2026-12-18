// Offline plugin boundary: no DSH installation, daemon, profile or Hub needed.
// Use actual production tool handlers and loopback HTTP; fake only DSH and WS.
import "../test-support/isolation.js";
import { registerHooks } from "node:module";
import { createServer } from "node:http";
import { setTimeout as sleep } from "node:timers/promises";
import assert from "node:assert/strict";
import test from "node:test";

const stubs = {
	"@deepseek-ai/dsh-tools": "export const defineTool = x => x;",
	"@deepseek-ai/dsh-llm/message": "export const createUserMessage = x => ({ ...x, id: 'native' }), freezeMessage = Object.freeze;",
	"@deepseek-ai/schemastery": "const field = () => ({default: x => x}); export default { string: field, boolean: field, union: field, object: x => x };",
	"@deepseek-ai/dsh-settings": "export function installSettingsSection(ctx, ns, schema, defaults, hooks) {hooks.setSource(() => ctx.config);ctx.change = hooks.onChange;}",
	"ws": "export const WebSocket = globalThis.WebSocket;",
};
const sockets = [];
class Socket extends EventTarget {
	readyState = 0;
	constructor(url, options) {
		super();
		this.url = url;
		this.options = options;
		this.sent = [];
		sockets.push(this);
		queueMicrotask(() => { this.readyState = 1; this.dispatchEvent(new Event("open")); });
	}
	send(data) { this.sent.push(JSON.parse(data)); }
	frame(data) { this.dispatchEvent(new MessageEvent("message", { data: JSON.stringify(data) })); }
	close() { this.readyState = 3; this.dispatchEvent(new Event("close")); }
}
const hooks = registerHooks({
	resolve(name, context, next) {
		if (!Object.hasOwn(stubs, name)) return next(name, context);
		return { shortCircuit: true, url: "data:text/javascript," + encodeURIComponent(stubs[name]) };
	},
});
const originalSocket = globalThis.WebSocket;
globalThis.WebSocket = Socket;
const { apply } = await import("../lib/plugin.js");
hooks.deregister();
test.after(() => { globalThis.WebSocket = originalSocket; });

async function waitFor(check) {
	for (let i = 0; i < 250; i++) {
		const value = check();
		if (value) return value;
		await sleep(12);
	}
	throw new Error("DSH fixture timed out");
}

async function fixture(t, { legacy = false, id = "agent:a" } = {}) {
	const requests = [], tools = {}, listeners = {}, warnings = [];
	let calls = 0, stop;
	const identity = "alpha";
	const agent = { id, session: { events: [] }, followup() { calls++; if (agent.fail) throw new Error("interrupted"); } };
	const agents = new Map([[agent.id, agent]]);
	const hub = { instanceId: "A", profile: "dev", protocol: 4 };
	const behavior = { ack: "ok" };
	const server = createServer(async (req, res) => {
		let raw = "";
		for await (const chunk of req) raw += chunk;
		const body = raw && JSON.parse(raw);
		requests.push({ path: req.url, headers: req.headers, body });
		const respond = (data, code = 200) => {
			res.writeHead(code, { "content-type": "application/json" });
			res.end(JSON.stringify(data));
		};
		if (req.url === "/health") return respond({ product: "open-agent-bridge", protocolMajor: 2, status: "ok", hub: legacy ? undefined : hub });
		if (req.url === "/channel/ack") {
			if (behavior.ack === "busy") return respond({ code: "hub_draining" }, 503);
			if (behavior.ack === "wrong") return respond({ ...body, messageId: "wrong" });
			if (behavior.ack === "conflict") return respond({}, 409);
			if (body.state === "unknown") return respond({ ...body, state: "failed", detail: "delivery_unknown: " + body.detail });
			return respond(body);
		}
		if (req.url.startsWith("/channel/messages/q?")) {
			return respond({ messages: [{ conversationId: "thread", messageId: "q", fromAgentId: "b" }], acknowledgements: [] });
		}
		if (req.url === "/api/v1/send" || req.url === "/api/v1/reply") {
			if (behavior.loseWrite) return res.destroy();
			return respond({ message: { conversationId: "thread", messageId: "out" } }, 201);
		}
		if (req.url.startsWith("/channel/messages/thread/out/status?")) {
			return respond({ state: "accepted", deliveredEarlier: false }, behavior.loseRead ? 503 : 200);
		}
		respond({}, 404);
	});
	await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
	hub.port = server.address().port;
	const ctx = {
		config: { registryUrl: "http://127.0.0.1:" + hub.port, backend: "v2", identity, autoStart: false, profile: legacy ? "default" : "Dev" },
		get: () => undefined, inject() {}, tools: { register: tool => { tools[tool.name] = tool; } },
		agents: { list: () => [...agents.values()], get: (id) => agents.get(id) },
		on(event, fn) { listeners[event] = fn; },
		effect(fn) { stop = fn(); }, logger: { warn: line => warnings.push(line) },
	};
	sockets.length = 0;
	t.after(async () => {
		await stop?.();
		server.closeAllConnections();
		await new Promise((resolve) => server.close(resolve));
	});
	apply(ctx);
	const ws = await waitFor(() => sockets[0]?.sent.length && sockets[0]);
	const welcome = (socket = ws, token = "token-A") => socket.frame({
		type: "welcome", identity, sessions: [agent.id], instanceId: hub.instanceId, sessionToken: token,
	});
	const deliver = (socket = ws, overrides = {}) => socket.frame({
		type: "deliver", sessionId: agent.id, message: { identity, content: "in", conversationId: "thread",
			messageId: "m", fromAgentId: "sender", attemptCount: 2, ...overrides },
	});
	const writes = () => requests.filter(r => r.path === "/api/v1/send" || r.path === "/api/v1/reply");
	const acks = () => requests.filter(r => r.path === "/channel/ack");
	const send = (callId, caller = agent) => tools.bridge_send_agent_message.execute({ to: "b", content: "out" }, { agent: caller, callId });
	const reply = (callId) => tools.bridge_reply.execute({ messageId: "q", content: "reply" }, { agent, callId });
	return { ws, hub, ctx, warnings, agent, agents, listeners, behavior, requests, calls: () => calls, welcome, deliver, send, reply, writes, acks };
}

test("V4 requires current welcome, exact live session, identity, profile and authenticated acceptance", async (t) => {
	const f = await fixture(t);
	assert.equal(f.ws.url.searchParams.get("profile"), "dev");
	assert.equal(f.ws.url.searchParams.get("identity"), "alpha");
	assert.equal(f.ws.options.headers["X-OAB-Profile"], "dev");
	assert.deepEqual(f.ws.sent[0].sessions, ["agent:a"]);
	f.deliver();
	await assert.rejects(f.send("early"), /not registered/);
	assert.equal(f.writes().length, 0);
	f.welcome();
	f.deliver(f.ws, { identity: "other" });
	f.deliver(f.ws, { toAgentId: "other" });
	f.deliver(f.ws, { attemptCount: 0 });
	assert.equal(f.calls(), 0);
	f.deliver();
	f.deliver();
	const ack = await waitFor(() => f.acks()[0]);
	assert.equal(ack.headers["x-oab-agent-id"], "agent:a");
	assert.equal(ack.headers["x-oab-session-token"], "token-A");
	assert.equal(ack.body.state, "accepted");
	assert.equal(ack.body.conversationId, "thread");
	assert.equal(ack.body.attemptCount, 2);
	assert.equal(ack.body.identity, "alpha");
	assert.equal(f.calls(), 1);
	assert.ok(f.requests.every((r) => r.headers["x-oab-profile"] === "dev"));
	f.agents.delete("agent:a");
	f.deliver(f.ws, { messageId: "later" });
	assert.equal(f.calls(), 1);
	await assert.rejects(f.send("late"), /changed/);
});

test("V4 same execution key on lost response, different execution ≠ retry; no automatic send/reply", async (t) => {
	const f = await fixture(t);
	f.welcome();
	f.behavior.loseWrite = true;
	await assert.rejects(f.send("s"), /outcome unknown/);
	assert.equal(f.writes().length, 1);
	f.behavior.loseWrite = false;
	const result = await f.send("s");
	assert.equal(result.state, "accepted");
	assert.equal(result.delivered, false);
	f.behavior.loseRead = true;
	const uncertain = await f.send("distinct");
	assert.equal(uncertain.messageId, "out");
	assert.equal(uncertain.state, "unknown");
	await f.reply("r");
	await f.reply("r");
	const keys = f.writes().map((r) => r.headers["x-oab-client-message-id"]);
	assert.equal(keys.length, 5);
	assert.ok(keys.every(Boolean));
	assert.equal(keys[0], result.clientMessageId);
	assert.equal(keys[0], keys[1]);
	assert.notEqual(keys[1], keys[2]);
	assert.equal(keys[3], keys[4]);
	assert.ok(f.writes().every((r) => r.headers["x-oab-session-token"] === "token-A" && r.headers["x-oab-agent-id"] === "agent:a"));
});

test("V4 reconnect resubmits only identical proof, under the new welcome", async (t) => {
	const f = await fixture(t);
	f.behavior.ack = "wrong";
	f.welcome();
	f.deliver();
	await waitFor(() => f.warnings.some((s) => s.includes("different receipt")));
	f.hub.instanceId = "B";
	f.ws.close();
	const next = await waitFor(() => sockets[1]?.sent.length && sockets[1]);
	f.deliver(f.ws, { messageId: "stale" });
	f.deliver(next, { messageId: "too-early" });
	assert.equal(f.acks().length, 1);
	f.behavior.ack = "ok";
	f.welcome(next, "token-B");
	const second = await waitFor(() => f.acks()[1]);
	assert.equal(second.headers["x-oab-session-token"], "token-B");
	assert.deepEqual(second.body, f.acks()[0].body);
	f.deliver(next);
	assert.equal(f.calls(), 1);
});

test("V4 rejects a catalog-only welcome and an instance mismatch", async (t) => {
	const f = await fixture(t);
	f.ws.frame({ type: "welcome", identity: "alpha", sessions: ["catalog-only"], instanceId: "A", sessionToken: "bad" });
	assert.equal(f.ws.readyState, 3);
	f.deliver();
	assert.equal(f.calls(), 0);
	const next = await waitFor(() => sockets[1]?.sent.length && sockets[1]);
	next.frame({ type: "snapshot", protocolVersion: 4, profile: "dev", instanceId: "foreign" });
	assert.equal(next.readyState, 3);
});

test("V4 ambiguous invocation is never re-entered; true conflicts do not retry", async (t) => {
	const f = await fixture(t);
	f.agent.fail = true;
	f.behavior.ack = "conflict";
	f.welcome();
	f.deliver();
	await waitFor(() => f.warnings.some((s) => s.includes("409")));
	assert.equal(f.acks()[0].body.state, "unknown");
	f.deliver();
	assert.equal(f.calls(), 1);
	await sleep(1150);
	assert.equal(f.acks().length, 1);
});

test("V2 still accepts an open-only live frame without V4 welcome", async (t) => {
	const f = await fixture(t, { legacy: true });
	f.deliver();
	const ack = await waitFor(() => f.acks()[0]);
	assert.equal(ack.body.state, "displayed_to_client");
	assert.equal(ack.headers["x-oab-session-token"], undefined);
});

test("V4 maintenance retries the immutable acceptance, not the native action", async (t) => {
	const f = await fixture(t);
	f.welcome();
	f.behavior.ack = "busy";
	f.deliver();
	await waitFor(() => f.warnings.some((s) => s.includes("503")));
	f.behavior.ack = "ok";
	f.deliver();
	await waitFor(() => f.acks()[1]);
	assert.equal(f.calls(), 1);
	assert.deepEqual(f.acks()[0].body, f.acks()[1].body);
});

test("endpoint changes clear ownership and old proof even for the same live ID", async (t) => {
	const f = await fixture(t);
	f.welcome();
	f.behavior.ack = "busy";
	f.deliver();
	await waitFor(() => f.warnings.some((s) => s.includes("503")));
	f.ctx.config.identity = "beta";
	f.ctx.change();
	const next = await waitFor(() => sockets[1]?.sent.length && sockets[1]);
	f.behavior.ack = "ok";
	next.frame({ type: "welcome", identity: "beta", sessions: ["agent:a"], instanceId: "A", sessionToken: "new" });
	f.deliver(f.ws, { messageId: "foreign" });
	await f.send("new-tool");
	assert.equal(f.writes()[0].headers["x-oab-session-token"], "new");
	assert.equal(f.writes()[0].body.identity, "beta");
	assert.equal(f.calls(), 1);
	assert.equal(f.acks().length, 1);
});

test("Unicode DSH IDs use only the RFC 3986 encoded ID header on writes and ACKs", async (t) => {
	const f = await fixture(t, { id: "会话:a/b% !*" });
	f.welcome();
	f.deliver();
	await f.send("s");
	await f.reply("r");
	await waitFor(() => f.acks().length > 0);
	for (const { headers } of [...f.writes(), ...f.acks()]) {
		assert.equal(headers["x-oab-agent-id"], undefined);
		assert.equal(headers["x-oab-agent-id-encoded"], "%E4%BC%9A%E8%AF%9D%3Aa%2Fb%25%20%21%2A");
		assert.equal(headers["x-oab-session-token"], "token-A");
	}
});

test("V4 coalesces live catalog changes behind each welcome and starts fresh after reconnect", async (t) => {
	const f = await fixture(t);
	const add = (id) => {
		const agent = { id, session: { events: [] } };
		f.agents.set(id, agent);
		f.listeners["agent/created"]();
		return agent;
	};
	const remove = (id) => {
		f.agents.delete(id);
		f.listeners["agent/disposed"]();
	};
	const confirm = (ws, ids, token) => ws.frame({
		type: "welcome", identity: "alpha", sessions: ids, instanceId: f.hub.instanceId, sessionToken: token,
	});
	const b = add("b-live");
	add("c");
	remove(f.agent.id);
	await sleep(160); // let the catalog debounce fire with the first hello outstanding
	assert.deepEqual(f.ws.sent.map(h => h.sessions), [[f.agent.id]]);
	f.welcome();
	await waitFor(() => f.ws.sent.length === 2);
	assert.deepEqual(f.ws.sent[1].sessions, ["b-live", "c"]);
	remove("c");
	const replacement = add("c");
	await sleep(160);
	assert.equal(f.ws.sent.length, 2);
	confirm(f.ws, ["b-live", "c"], "second");
	await waitFor(() => f.ws.sent.length === 3);
	assert.deepEqual(f.ws.sent[2].sessions, ["b-live", "c"]);
	assert.equal((await f.send("stable", b)).state, "accepted");
	await assert.rejects(f.send("still-pending", replacement), /not registered/);
	f.ws.close(); // third welcome still pending
	const next = await waitFor(() => sockets[1]?.sent.length && sockets[1]);
	assert.deepEqual(next.sent.map(h => h.sessions), [["b-live", "c"]]);
	confirm(next, ["b-live", "c"], "next");
	assert.equal((await f.send("current", replacement)).state, "accepted");
	assert.deepEqual(f.writes().map(r => r.headers["x-oab-session-token"]), ["second", "next"]);
});
