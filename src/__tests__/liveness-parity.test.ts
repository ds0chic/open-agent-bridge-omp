import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { WebSocket } from "ws";
import { McpAgentBridge } from "../mcp/adapter.js";
import { RegistryServer } from "../registry/server.js";
import type { AgentCard } from "../types/a2a.js";
import type { ChannelMessage } from "../types/messages.js";
import { createMcpTestHarness, reserveTcpPort } from "./helpers/mcp-test-harness.js";

/**
 * D-06 (real repro, recovery role): the MCP `message_status` liveness check
 * ignores the registry's WS mapping while the HTTP status route uses it. With a
 * healthy row but no open socket, the tool advertised the target as live even
 * though the registry refused the resend. Both surfaces must agree.
 */

const CARD: AgentCard = {
	name: "proj",
	description: "",
	url: "",
	version: "1.0.0",
	protocolVersion: "0.3.0",
	capabilities: { streaming: false, pushNotifications: false, stateTransitionHistory: false },
	defaultInputModes: ["text"],
	defaultOutputModes: ["text"],
	skills: [],
};

const cleanups: Array<() => Promise<void> | void> = [];
afterEach(async () => {
	for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

describe("message_status liveness parity", () => {
	it("reports the target not live when the registry has no open socket for it", async () => {
		const dir = mkdtempSync(join(tmpdir(), "oab-liveness-"));
		cleanups.push(() => rmSync(dir, { recursive: true, force: true }));
		const port = await reserveTcpPort();
		const registry = new RegistryServer(port, join(dir, "registry.sqlite"));
		cleanups.push(() => registry.stop());
		await registry.start();
		const base = `http://localhost:${port}`;

		await fetch(`${base}/agents`, {
			method: "POST",
			headers: { "content-type": "application/json" },
			body: JSON.stringify({
				agentId: "client-target",
				name: "proj",
				url: "",
				wsUrl: "",
				port: 0,
				projectPath: "/proj",
				projectName: "proj",
				projectType: "node",
				card: CARD,
				registeredAt: Date.now(),
				entryType: "client",
				identity: "global",
				clientInfo: { clientName: "claude-code", clientVersion: "2.1.319" },
				session: { client: "claude", id: "sess-1" },
			}),
		});

		const ws = new WebSocket(`ws://localhost:${port}/ws`);
		await new Promise<void>((resolve, reject) => {
			ws.on("open", () => ws.send(JSON.stringify({ type: "identify", agentId: "client-target" })));
			ws.on("message", (raw) => {
				if ((JSON.parse(String(raw)) as { type?: string }).type === "identified") resolve();
			});
			ws.on("error", reject);
		});

		const sent = await fetch(`${base}/channel/messages`, {
			method: "POST",
			headers: { "content-type": "application/json" },
			body: JSON.stringify({
				fromAgentId: "client-sender",
				toAgentId: "client-target",
				kind: "chat",
				content: "synthetic liveness probe",
				meta: { targetSessionId: "sess-1" },
			}),
		});
		expect(sent.status).toBe(201);
		const message = (await sent.json()) as ChannelMessage;

		const failedAck = await fetch(`${base}/channel/acks`, {
			method: "POST",
			headers: { "content-type": "application/json" },
			body: JSON.stringify({
				conversationId: message.conversationId,
				messageId: message.messageId,
				state: "failed",
				actorId: "bridge",
				actorType: "bridge",
				attemptCount: 1,
				detail: "delivery_failed_pre_native: no live OMP host inbox socket for this process.",
			}),
		});
		expect(failedAck.status).toBe(201);

		ws.terminate();
		await expect.poll(async () => {
			const health = (await (await fetch(`${base}/health`)).json()) as { wsConnections: number };
			return health.wsConnections;
		}).toBe(0);

		// Re-register the same client row without a socket: the row is healthy
		// and has its native session, but the registry has no WS mapping.
		await fetch(`${base}/agents`, {
			method: "POST",
			headers: { "content-type": "application/json" },
			body: JSON.stringify({
				agentId: "client-target",
				name: "proj",
				url: "",
				wsUrl: "",
				port: 0,
				projectPath: "/proj",
				projectName: "proj",
				projectType: "node",
				card: CARD,
				registeredAt: Date.now(),
				entryType: "client",
				identity: "global",
				clientInfo: { clientName: "claude-code", clientVersion: "2.1.319" },
				session: { client: "claude", id: "sess-1" },
			}),
		});

		const statusUrl = `${base}/channel/messages/${encodeURIComponent(message.conversationId)}/${encodeURIComponent(message.messageId)}/status`;
		const httpStatus = (await (await fetch(statusUrl)).json()) as { targetLive: boolean };
		expect(httpStatus.targetLive).toBe(false);

		const bridge = new McpAgentBridge({ registryUrl: base, auto: false, projectPath: "/proj", identity: "global" });
		const harness = await createMcpTestHarness(bridge);
		cleanups.push(() => harness.close());

		const result = await harness.callTool("message_status", {
			messageId: message.messageId,
			conversationId: message.conversationId,
		});
		const text = harness.textOf(result);
		expect(text).toBeDefined();
		expect(JSON.parse(String(text))).toMatchObject({ targetLive: false, resendable: false });

		const resend = await harness.callTool("resend_message", {
			messageId: message.messageId,
			conversationId: message.conversationId,
		});
		const resendText = harness.textOf(resend);
		expect(resend.isError).toBe(true);
		expect(String(resendText)).toMatch(/not live|not connected/i);
		expect(String(resendText)).not.toMatch(/after the native session accepted/i);
	}, 30_000);
});
