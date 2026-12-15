import "../test-support/isolation.js";
import assert from "node:assert/strict";
import test from "node:test";
import { WebSocket } from "ws";
import { apply } from "../lib/plugin.js";
import { openStore } from "../lib/core/store.js";
import { startRegistry } from "../lib/core/registry.js";

function waitFor(predicate, { timeout = 4_000, interval = 20, label = "condition" } = {}) {
	return new Promise((resolve, reject) => {
		const deadline = Date.now() + timeout;
		const tick = () => {
			const value = predicate();
			if (value) return resolve(value);
			if (Date.now() > deadline) return reject(new Error(`timed out waiting for ${label}`));
			setTimeout(tick, interval);
		};
		tick();
	});
}

function fakeAgent(id, { status = "idle" } = {}) {
	const agent = {
		id,
		status,
		inbox: { nextTurn: [], nextStep: [] },
		session: { events: [], header: { id, seedLength: 0 } },
		calls: [],
		followup(message) {
			this.calls.push(["followup", message]);
		},
		steer(message) {
			this.calls.push(["steer", message]);
		},
		inject(message) {
			this.calls.push(["inject", message]);
		},
		whenIdle: async () => {},
	};
	return agent;
}

function fakeCtx(agents) {
	const tools = [];
	const effects = [];
	const live = new Map(agents.map((agent) => [String(agent.id), agent]));
	const resumes = [];
	const disposals = [];
	let signalResume;
	const resumeStarted = new Promise((resolve) => { signalResume = resolve; });
	return {
		tools: { register: (tool) => tools.push(tool) },
		agents: {
			list: () => [...live.values()],
			get: (id) => live.get(String(id)),
			resume: async (options) => {
				resumes.push(options);
				const resumed = fakeAgent(options.resumeSessionId, { status: "idle" });
				live.set(String(resumed.id), resumed);
				signalResume(resumed);
				return { agent: resumed, dispose: async () => disposals.push(String(resumed.id)) };
			},
		},
		get: (key) =>
			key === "sessionQuery"
				? {
						readSession: async (id) => ({ session: { header: { id } }, events: [] }),
						listSessions: async () => [],
					}
				: undefined,
		on: () => {},
		effect: (fn) => effects.push(fn),
		logger: console,
		// no `inject` method → settings stay at their defaults, as in old hosts
		__tools: tools,
		__effects: effects,
		__resumes: resumes,
		__resumeStarted: resumeStarted,
		__disposals: disposals,
		__live: live,
	};
}

async function post(url, path, body) {
	const response = await fetch(`${url}${path}`, {
		method: "POST",
		headers: { "content-type": "application/json" },
		body: JSON.stringify(body),
	});
	return response.json();
}

async function env({ agents = [] } = {}) {
	const store = openStore({ path: ":memory:" });
	const registry = await startRegistry({ store, port: 0 });
	process.env.DSH_BRIDGE_URL = registry.url;
	const ctx = fakeCtx(agents);
	apply(ctx);
	await waitFor(() => registry.connections.size === 1, { label: "plugin socket" });
	return {
		store,
		registry,
		ctx,
		async stop() {
			for (const effect of ctx.__effects) await (await effect())();
			await registry.close();
			store.close();
		},
	};
}

test("a delivered message becomes native agent input and reports accepted", async () => {
	const agent = fakeAgent("sess-a");
	const h = await env({ agents: [agent] });
	try {
		const created = await post(h.registry.url, "/channel/messages", {
			fromAgentId: "mcp-1",
			toAgentId: "sess-a",
			content: "do the thing",
			identity: "global",
		});
		await waitFor(() => agent.calls.length === 1, { label: "followup call" });
		assert.equal(agent.calls[0][0], "followup");
		assert.match(agent.calls[0][1].content[0].text, /do the thing/);
		assert.match(agent.calls[0][1].content[0].text, /<open-agent-bridge>/);

		await waitFor(() => h.store.getMessage(created.message.messageId).state === "accepted", { label: "accepted ack" });
		const receipts = h.store.listAcks(created.message.messageId).map((ack) => `${ack.state}:${ack.actorId}`);
		assert.ok(receipts.includes("accepted:sess-a"), receipts.join(","));
	} finally {
		await h.stop();
	}
});

test("steer is downgraded to followup when the target is idle", async () => {
	const agent = fakeAgent("sess-idle", { status: "idle" });
	const h = await env({ agents: [agent] });
	try {
		const created = await post(h.registry.url, "/channel/messages", {
			fromAgentId: "mcp-1",
			toAgentId: "sess-idle",
			content: "interrupt!",
			mode: "steer",
		});
		await waitFor(() => agent.calls.length === 1, { label: "delivery" });
		assert.equal(agent.calls[0][0], "followup");
		await waitFor(() => h.store.getMessage(created.message.messageId).state === "accepted", { label: "accepted" });
		const accepted = h.store.listAcks(created.message.messageId).find((ack) => ack.state === "accepted");
		assert.match(accepted.detail, /downgraded from steer/);
	} finally {
		await h.stop();
	}
});

test("a session this process has not loaded is resumed before delivery", async () => {
	const h = await env({ agents: [] });
	try {
		const created = await post(h.registry.url, "/channel/messages", {
			fromAgentId: "mcp-1",
			toAgentId: "sess-cold",
			content: "wake up",
		});
		// The plugin's catalog() cannot list sessions without sessionQuery, so the
		// registry routes by the session the message names only after a catalog
		// advertises it. Announce it the way the plugin would.
		h.registry.connections.values().next().value.catalog.add("sess-cold");
		h.registry.deliverPending();
		await waitFor(() => h.ctx.__live.get("sess-cold")?.calls.length === 1, { label: "resumed delivery" });
		assert.equal(h.ctx.__resumes.length, 1);
		assert.equal(h.ctx.__resumes[0].resumeSessionId, "sess-cold");
		assert.equal(h.ctx.__live.get("sess-cold").calls[0][0], "followup");
		await waitFor(() => h.store.getMessage(created.message.messageId).state === "accepted", { label: "committed standalone delivery receipt" });
	} finally {
		await h.stop();
	}
});

test("bridge_send_agent_message uses the calling session as sender", async () => {
	const me = fakeAgent("sess-me");
	const peer = fakeAgent("sess-peer");
	const h = await env({ agents: [me, peer] });
	try {
		const tool = h.ctx.__tools.find((entry) => entry.name === "bridge_send_agent_message");
		assert.ok(tool, "tool registered");
		const result = await tool.execute({ to: "sess-peer", content: "hi peer" }, { agent: me });
		assert.equal(result.state, "routed");
		const stored = h.store.getMessage(result.messageId);
		assert.equal(stored.fromAgentId, "sess-me");
		assert.equal(stored.toAgentId, "sess-peer");
		await waitFor(() => peer.calls.length === 1, { label: "peer delivery" });

		const inbox = h.ctx.__tools.find((entry) => entry.name === "bridge_inbox");
		const view = await inbox.execute({}, { agent: peer });
		assert.equal(view.conversations[0].messages[0].content, "hi peer");
	} finally {
		await h.stop();
	}
});

test("the plugin disposes resumed sessions it owns on shutdown", { timeout: 30_000 }, async () => {
	const h = await env({ agents: [] });
	try {
		h.registry.connections.values().next().value.catalog.add("sess-cold");
		await post(h.registry.url, "/channel/messages", { fromAgentId: "mcp-1", toAgentId: "sess-cold", content: "x" });
		h.registry.deliverPending();
		await h.ctx.__resumeStarted;
		await h.stop();
		assert.equal(h.registry.connections.size, 0);
		assert.deepEqual(h.ctx.__disposals, ["sess-cold"]);
	} catch (error) {
		await h.stop();
		throw error;
	}
});
