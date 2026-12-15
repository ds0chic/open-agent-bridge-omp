import "../test-support/isolation.js";
import assert from "node:assert/strict";
import { createServer } from "node:http";
import test from "node:test";
import { WebSocketServer } from "ws";
import { apply, fakeAgent, fakeCtx, waitFor } from "../test-support/host-harness.js";

test("DSH V2 never enumerates history or resumes a target lost after hello", async () => {
	const frames = [];
	const acks = [];
	const http = createServer(async (req, res) => {
		res.setHeader("content-type", "application/json");
		if (req.url === "/health") {
			res.end(JSON.stringify({ product: "open-agent-bridge", protocolMajor: 2, status: "ok" }));
		} else if (req.method === "POST" && req.url === "/channel/ack") {
			let raw = "";
			for await (const chunk of req) raw += chunk;
			acks.push(JSON.parse(raw));
			res.end("{}");
		} else {
			res.writeHead(404).end("{}");
		}
	});
	const ws = new WebSocketServer({ server: http, path: "/ws" });
	ws.on("connection", (socket) => socket.on("message", (raw) => frames.push(JSON.parse(raw.toString()))));
	await new Promise((resolve, reject) => {
		http.once("error", reject);
		http.listen(0, "127.0.0.1", resolve);
	});
	const loaded = fakeAgent("already-loaded");
	const ctx = fakeCtx([loaded], {
		backend: "v2",
		registryUrl: "http://127.0.0.1:" + http.address().port,
		autoStart: false,
		autoResumeOffline: true,
	}, { settings: true });
	let historicalLists = 0;
	let historicalReads = 0;
	ctx.get = (key) => key === "sessionQuery" ? {
		listSessions: async () => {
			historicalLists++;
			return [{ header: { id: "unopened-history", cwd: "/synthetic/history" } }];
		},
		readSession: async () => {
			historicalReads++;
			return {};
		},
	} : undefined;
	try {
		apply(ctx);
		const hello = await waitFor(() => frames.find((f) => f.type === "hello"), { label: "V2 hello" });
		assert.deepEqual(hello.sessions, ["already-loaded"]);
		assert.deepEqual(hello.catalog, ["already-loaded"]);
		assert.equal(historicalLists, 0);

		const socket = ws.clients.values().next().value;
		const deliver = (messageId) => socket.send(JSON.stringify({
			type: "deliver", sessionId: "already-loaded",
			message: {
				messageId, conversationId: "demo", content: "sample",
				fromAgentId: "sender", identity: "global", attemptCount: 1,
			},
		}));
		deliver("live-v2");
		const accepted = await waitFor(() => acks.find((a) => a.messageId === "live-v2"), { label: "V2 live-target receipt" });
		assert.equal(accepted.state, "displayed_to_client");
		assert.deepEqual(loaded.calls.map(([kind]) => kind), ["followup"]);

		// The host closes a previously advertised target before its already
		// in-flight delivery arrives at the plugin.
		ctx.__live.delete("already-loaded");
		deliver("stale-v2");
		const ack = await waitFor(() => acks.find((a) => a.messageId === "stale-v2"), { label: "V2 stale-target receipt" });
		assert.equal(ack.state, "failed");
		assert.match(ack.detail, /^delivery_failed_pre_native:.*no longer loaded/);
		assert.equal(historicalReads, 0);
		assert.deepEqual(ctx.__resumes, []);
		assert.equal(loaded.calls.length, 1, "only the live V2 delivery started native work");
	} finally {
		for (const effect of ctx.__effects) await (await effect())();
		for (const client of ws.clients) client.terminate();
		await new Promise((resolve) => ws.close(resolve));
		await new Promise((resolve) => http.close(resolve));
	}
});
