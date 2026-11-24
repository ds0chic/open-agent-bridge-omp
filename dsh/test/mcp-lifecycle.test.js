import "../test-support/isolation.js";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";
import test from "node:test";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StdioClientTransport } from "@modelcontextprotocol/sdk/client/stdio.js";
import { disposeHub, get, post, startHub, tempRoot } from "../test-support/hub-fixture.js";

const DSH_ROOT = fileURLToPath(new URL("..", import.meta.url));

function textOf(result) {
	const block = result.content?.find((entry) => entry.type === "text");
	return block?.text;
}

async function connectMcp(url, t) {
	const transport = new StdioClientTransport({
		command: process.execPath,
		args: ["bin/dsh-bridge.js", "mcp"],
		cwd: DSH_ROOT,
		env: { ...process.env, DSH_BRIDGE_URL: url, DSH_BRIDGE_IDENTITY: "global" },
		stderr: "pipe",
	});
	const client = new Client({ name: "dsh-lifecycle-probe", version: "1.0.0" });
	await client.connect(transport);
	t.after(() => client.close());
	return client;
}

test("real MCP SDK client exercises all seven tools against a private hub", async (t) => {
	const { dir, dbPath } = tempRoot();
	const hub = await startHub(dbPath);
	disposeHub(t, () => hub, dir);
	assert.equal(
		(
			await post(hub.url, "/agents", {
				agentId: "mcp-peer",
				kind: "mcp",
				name: "peer client",
				project: "same-project",
				identity: "global",
			})
		).status,
		200,
	);
	assert.equal(
		(
			await post(hub.url, "/agents", {
				agentId: "mcp-foreign",
				kind: "mcp",
				name: "foreign",
				project: "same-project",
				identity: "tenant-x",
			})
		).status,
		200,
	);

	const client = await connectMcp(hub.url, t);

	const tools = await client.listTools();
	assert.deepEqual(
		tools.tools.map((tool) => tool.name).sort(),
		[
			"agent_bridge_guide",
			"channel_clear",
			"channel_inbox",
			"channel_receipts",
			"list_agents",
			"message_client_session",
			"reply",
		].sort(),
	);

	const guide = await client.callTool({ name: "agent_bridge_guide", arguments: {} });
	assert.match(String(textOf(guide)), /channel_receipts/);

	const roster = await client.callTool({ name: "list_agents", arguments: { includeOffline: true } });
	const agents = JSON.parse(String(textOf(roster)));
	const self = agents.find((agent) => agent.self);
	assert.ok(self, "adapter must list its own MCP session");
	assert.ok(agents.some((agent) => agent.agentId === "mcp-peer"));
	assert.ok(!agents.some((agent) => agent.agentId === "mcp-foreign"), "identity wall in list_agents");

	const sent = await client.callTool({
		name: "message_client_session",
		arguments: { clientId: "mcp-peer", message: "hello peer" },
	});
	const outbound = JSON.parse(String(textOf(sent)));
	assert.equal(outbound.to, "mcp-peer");
	assert.equal(outbound.state, "routed");
	assert.ok(outbound.messageId);

	const receipts = await client.callTool({
		name: "channel_receipts",
		arguments: { messageId: outbound.messageId },
	});
	assert.deepEqual(
		JSON.parse(String(textOf(receipts))).receipts.map((ack) => ack.state),
		["queued", "routed"],
	);

	const inbound = await post(hub.url, "/channel/messages", {
		fromAgentId: "mcp-peer",
		toAgentId: self.agentId,
		content: "ping from peer",
		identity: "global",
		requiresAck: true,
	});
	const inboundId = inbound.body.message.messageId;

	const inbox = await client.callTool({ name: "channel_inbox", arguments: {} });
	const inboxView = JSON.parse(String(textOf(inbox)));
	assert.ok(
		inboxView.conversations.some((conversation) =>
			conversation.messages.some((message) => message.messageId === inboundId),
		),
	);

	const reply = await client.callTool({ name: "reply", arguments: { messageId: inboundId, message: "pong" } });
	const replyBody = JSON.parse(String(textOf(reply)));
	const storedReply = await get(hub.url, `/channel/messages/${replyBody.messageId}`);
	assert.equal(storedReply.body.replyTo, inboundId);
	assert.equal(storedReply.body.content, "pong");

	const cleared = await client.callTool({ name: "channel_clear", arguments: {} });
	assert.ok(JSON.parse(String(textOf(cleared))).marked >= 1);
	const afterClear = await client.callTool({ name: "channel_inbox", arguments: {} });
	assert.equal(JSON.parse(String(textOf(afterClear))).count, 0);

	const missing = await client.callTool({
		name: "message_client_session",
		arguments: { clientId: "no-such-session", message: "x" },
	});
	assert.equal(missing.isError, true);
	assert.match(String(textOf(missing)), /no session matches/i);
});

test("reply refuses a message that was not addressed to this MCP client", async (t) => {
	const { dir, dbPath } = tempRoot();
	const hub = await startHub(dbPath);
	disposeHub(t, () => hub, dir);
	assert.equal(
		(
			await post(hub.url, "/agents", {
				agentId: "mcp-peer",
				kind: "mcp",
				name: "peer client",
				identity: "global",
			})
		).status,
		200,
	);
	const client = await connectMcp(hub.url, t);
	const foreign = await post(hub.url, "/channel/messages", {
		fromAgentId: "stranger",
		toAgentId: "mcp-peer",
		content: "not for the probe",
		identity: "global",
	});
	const result = await client.callTool({
		name: "reply",
		arguments: { messageId: foreign.body.message.messageId, message: "leaked reply" },
	});
	assert.equal(result.isError, true);
});

test("project target ambiguity is reported, not silently resolved to the first match", async (t) => {
	const { dir, dbPath } = tempRoot();
	const hub = await startHub(dbPath);
	disposeHub(t, () => hub, dir);
	for (const agentId of ["peer-alpha", "peer-beta"]) {
		await post(hub.url, "/agents", {
			agentId,
			kind: "mcp",
			name: agentId,
			project: "ambiguous-project",
			identity: "global",
		});
	}
	const client = await connectMcp(hub.url, t);
	const result = await client.callTool({
		name: "message_client_session",
		arguments: { project: "ambiguous-project", message: "which one?" },
	});
	assert.equal(result.isError, true);
	assert.match(String(textOf(result)), /ambiguous|multiple|matches/i);
});

test("clientId prefix ambiguity is reported, not silently resolved to the first match", async (t) => {
	const { dir, dbPath } = tempRoot();
	const hub = await startHub(dbPath);
	disposeHub(t, () => hub, dir);
	for (const agentId of ["peer-prefix-a", "peer-prefix-b"]) {
		await post(hub.url, "/agents", {
			agentId,
			kind: "mcp",
			name: agentId,
			project: "prefix-project",
			identity: "global",
		});
	}
	const client = await connectMcp(hub.url, t);
	const result = await client.callTool({
		name: "message_client_session",
		arguments: { clientId: "peer-prefix-", message: "which one?" },
	});
	assert.equal(result.isError, true);
	assert.match(String(textOf(result)), /ambiguous|multiple|matches/i);
});
