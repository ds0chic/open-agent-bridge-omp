import "../test-support/isolation.js";
import assert from "node:assert/strict";
import test from "node:test";
import { WebSocket } from "ws";
import { openStore } from "../lib/core/store.js";
import { startRegistry } from "../lib/core/registry.js";

function waitFor(predicate, { timeout = 3_000, interval = 20, label = "condition" } = {}) {
	return new Promise((resolve, reject) => {
		const deadline = Date.now() + timeout;
		const tick = () => {
			let value;
			try {
				value = predicate();
			} catch (error) {
				reject(error);
				return;
			}
			if (value) return resolve(value);
			if (Date.now() > deadline) return reject(new Error(`timed out waiting for ${label}`));
			setTimeout(tick, interval);
		};
		tick();
	});
}

async function connect(url) {
	const ws = new WebSocket(`${url.replace("http", "ws")}/ws`);
	await new Promise((resolve, reject) => {
		ws.once("open", resolve);
		ws.once("error", reject);
	});
	const frames = [];
	ws.on("message", (raw) => frames.push(JSON.parse(String(raw))));
	return { ws, frames, send: (frame) => ws.send(JSON.stringify(frame)) };
}

async function post(url, path, body) {
	const response = await fetch(`${url}${path}`, {
		method: "POST",
		headers: { "content-type": "application/json" },
		body: JSON.stringify(body),
	});
	return response.json();
}

test("routes a targeted message over WebSocket and records receipts", async () => {
	const store = openStore({ path: ":memory:" });
	const registry = await startRegistry({ store, port: 0 });
	try {
		const host = await connect(registry.url);
		host.send({ type: "hello", pid: 1, identity: "global", sessions: ["sess-a"], catalog: ["sess-a", "sess-b"] });
		await waitFor(() => host.frames.some((f) => f.type === "welcome"), { label: "welcome" });

		const created = await post(registry.url, "/channel/messages", {
			fromAgentId: "mcp-1",
			toAgentId: "sess-b",
			content: "ping",
			identity: "global",
		});
		assert.equal(created.message.state, "routed");
		assert.equal(created.delivered, true);

		const deliver = await waitFor(() => host.frames.find((f) => f.type === "deliver"), { label: "deliver frame" });
		assert.equal(deliver.sessionId, "sess-b");
		assert.equal(deliver.message.content, "ping");

		await post(registry.url, "/channel/acks", {
			messageId: created.message.messageId,
			state: "accepted",
			actorId: "sess-b",
			actorType: "client",
		});
		const receipts = await (await fetch(`${registry.url}/channel/messages/${created.message.messageId}/receipts`)).json();
		assert.deepEqual(
			receipts.receipts.map((ack) => ack.state),
			["queued", "routed", "accepted"],
		);
		host.ws.close();
	} finally {
		await registry.close();
		store.close();
	}
});

test("keeps a message queued until a process that can resume the session connects", async () => {
	const store = openStore({ path: ":memory:" });
	const registry = await startRegistry({ store, port: 0 });
	try {
		const created = await post(registry.url, "/channel/messages", {
			fromAgentId: "cli",
			toAgentId: "sess-cold",
			content: "offline delivery",
		});
		assert.equal(created.message.state, "queued");

		const host = await connect(registry.url);
		host.send({ type: "hello", pid: 2, identity: "global", sessions: [], catalog: ["sess-cold"] });
		const deliver = await waitFor(() => host.frames.find((f) => f.type === "deliver"), { label: "flush on hello" });
		assert.equal(deliver.sessionId, "sess-cold");
		assert.equal(deliver.message.messageId, created.message.messageId);
		assert.equal(store.getMessage(created.message.messageId).state, "routed");
		host.ws.close();
	} finally {
		await registry.close();
		store.close();
	}
});

test("broadcast reaches every other live session and respects the identity wall", async () => {
	const store = openStore({ path: ":memory:" });
	const registry = await startRegistry({ store, port: 0 });
	try {
		const a = await connect(registry.url);
		a.send({ type: "hello", pid: 1, identity: "global", sessions: ["a"] });
		const b = await connect(registry.url);
		b.send({ type: "hello", pid: 2, identity: "global", sessions: ["b"] });
		const c = await connect(registry.url);
		c.send({ type: "hello", pid: 3, identity: "ticket", sessions: ["c"] });
		await waitFor(() => registry.connections.size === 3, { label: "three connections" });

		const created = await post(registry.url, "/channel/messages", {
			fromAgentId: "a",
			content: "everyone",
			identity: "global",
		});
		assert.equal(created.message.state, "routed");
		await waitFor(() => b.frames.some((f) => f.type === "deliver"), { label: "b broadcast" });
		await waitFor(() => !a.frames.some((f) => f.type === "deliver"), { label: "sender skipped" });
		assert.equal(c.frames.some((f) => f.type === "deliver"), false);

		const isolated = await post(registry.url, "/channel/messages", {
			fromAgentId: "a",
			toAgentId: "c",
			content: "wrong namespace",
			identity: "global",
		});
		assert.equal(isolated.message.state, "queued");
		a.ws.close();
		b.ws.close();
		c.ws.close();
	} finally {
		await registry.close();
		store.close();
	}
});

test("marks sessions offline when their process disconnects", async () => {
	const store = openStore({ path: ":memory:" });
	const registry = await startRegistry({ store, port: 0 });
	try {
		const host = await connect(registry.url);
		host.send({ type: "hello", pid: 4, identity: "global", sessions: ["s1"] });
		await waitFor(() => store.getSession("s1")?.status === "online", { label: "online" });
		host.ws.close();
		await waitFor(() => store.getSession("s1")?.status === "offline", { label: "offline" });
	} finally {
		await registry.close();
		store.close();
	}
});
