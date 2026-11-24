import "../test-support/isolation.js";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";
import test from "node:test";
import { WebSocket } from "ws";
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

async function post(url, path, body) {
	const response = await fetch(`${url}${path}`, {
		method: "POST",
		headers: { "content-type": "application/json" },
		body: JSON.stringify(body),
	});
	return response.json();
}

/** Drive the MCP adapter over stdio the way a real MCP client does. */
function startMcp(url) {
	const child = spawn(process.execPath, ["bin/dsh-bridge.js", "mcp"], {
		cwd: fileURLToPath(new URL("..", import.meta.url)),
		env: { ...process.env, DSH_BRIDGE_URL: url },
		stdio: ["pipe", "pipe", "pipe"],
	});
	const pending = new Map();
	let buffer = "";
	child.stdout.setEncoding("utf8");
	child.stdout.on("data", (chunk) => {
		buffer += chunk;
		let index;
		while ((index = buffer.indexOf("\n")) >= 0) {
			const line = buffer.slice(0, index);
			buffer = buffer.slice(index + 1);
			if (!line.trim()) continue;
			const message = JSON.parse(line);
			const resolve = pending.get(message.id);
			if (resolve) {
				pending.delete(message.id);
				resolve(message);
			}
		}
	});
	let nextId = 0;
	return {
		child,
		request(method, params) {
			const id = `t${++nextId}`;
			return new Promise((resolve, reject) => {
				pending.set(id, resolve);
				child.stdin.write(`${JSON.stringify({ jsonrpc: "2.0", id, method, params })}\n`);
				setTimeout(() => reject(new Error(`mcp request ${method} timed out`)), 5_000);
			});
		},
		call(name, args) {
			return this.request("tools/call", { name, arguments: args });
		},
		stop() {
			child.kill();
		},
	};
}

test("MCP adapter exposes the bridge tools and talks to DSH sessions", async () => {
	const store = openStore({ path: ":memory:" });
	const registry = await startRegistry({ store, port: 0 });
	const mcp = startMcp(registry.url);
	try {
		const init = await mcp.request("initialize", {
			protocolVersion: "2025-06-18",
			capabilities: {},
			clientInfo: { name: "test-client", version: "0" },
		});
		assert.equal(init.result.serverInfo.name, "dsh-open-agent-bridge");

		const list = await mcp.request("tools/list", {});
		const names = list.result.tools.map((tool) => tool.name);
		for (const expected of ["list_agents", "message_client_session", "channel_inbox", "reply", "channel_receipts", "agent_bridge_guide"]) {
			assert.ok(names.includes(expected), `missing ${expected}`);
		}

		// A DSH process joins, then the MCP client messages one of its sessions.
		const host = new WebSocket(`${registry.url.replace("http", "ws")}/ws`);
		await new Promise((resolve, reject) => {
			host.once("open", resolve);
			host.once("error", reject);
		});
		const frames = [];
		host.on("message", (raw) => frames.push(JSON.parse(String(raw))));
		host.send(JSON.stringify({ type: "hello", pid: 9, identity: "global", sessions: ["sess-dsh"], catalog: ["sess-dsh"] }));
		await waitFor(() => frames.some((frame) => frame.type === "welcome"), { label: "welcome" });

		const sent = await mcp.call("message_client_session", { clientId: "sess-dsh", message: "from mcp" });
		const sentText = JSON.parse(sent.result.content[0].text);
		assert.equal(sentText.delivered, true);
		await waitFor(() => frames.some((frame) => frame.type === "deliver"), { label: "deliver to dsh" });

		// Inbound: DSH → MCP inbox → reply.
		const inbound = await post(registry.url, "/channel/messages", {
			fromAgentId: "sess-dsh",
			fromAgentName: "DSH",
			toAgentId: `mcp-${mcp.child.pid}`,
			content: "question for mcp",
			expectsResponse: true,
		});
		assert.equal(inbound.message.state, "routed");

		const inbox = await mcp.call("channel_inbox", {});
		const inboxText = JSON.parse(inbox.result.content[0].text);
		assert.equal(inboxText.conversations[0].messages[0].content, "question for mcp");

		const reply = await mcp.call("reply", { messageId: inbound.message.messageId, message: "the answer" });
		const replyText = JSON.parse(reply.result.content[0].text);
		assert.ok(replyText.messageId);
		const conversation = store.listConversationMessages(inbound.message.conversationId);
		assert.equal(conversation.length, 2);
		assert.equal(conversation[1].content, "the answer");
		assert.equal(conversation[1].toAgentId, "sess-dsh");

		const receipts = await mcp.call("channel_receipts", { messageId: sentText.messageId });
		const states = JSON.parse(receipts.result.content[0].text).receipts.map((ack) => ack.state);
		assert.deepEqual(states.slice(0, 2), ["queued", "routed"]);

		const guide = await mcp.call("agent_bridge_guide", {});
		assert.match(guide.result.content[0].text, /message_client_session/);

		host.close();
	} finally {
		mcp.stop();
		await registry.close();
		store.close();
	}
});
