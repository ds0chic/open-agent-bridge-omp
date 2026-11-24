import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { WebSocket } from "ws";
import { CodexClientProfile } from "../client/profiles/codex-client-profile.js";
import { McpAgentBridge } from "../mcp/adapter.js";
import { RegistryServer } from "../registry/server.js";
import { createMcpTestHarness, reserveTcpPort } from "./helpers/mcp-test-harness.js";
import type { AgentCard } from "../types/a2a.js";

/**
 * D-02 (real repro, routing role): two Codex bridges in the same project
 * directory. `channel_inbox` resolved replyWith by projectPath with last
 * registration winning, so a reply intended for thread A was addressed to
 * thread B's bridge. The reply target must be resolved by exact native session
 * pairing.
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

describe("channel_inbox reply routing", () => {
	it("addresses the reply to the bridge that owns the sender's exact thread", async () => {
		const dir = mkdtempSync(join(tmpdir(), "oab-reply-route-"));
		cleanups.push(() => rmSync(dir, { recursive: true, force: true }));
		const port = await reserveTcpPort();
		const registry = new RegistryServer(port, join(dir, "registry.sqlite"));
		cleanups.push(() => registry.stop());
		await registry.start();
		const base = `http://localhost:${port}`;
		const shared = "/shared/dir";

		const register = (entry: {
			agentId: string;
			clientName: string;
			clientVersion: string;
			threadId: string;
		}) =>
			fetch(`${base}/agents`, {
				method: "POST",
				headers: { "content-type": "application/json" },
				body: JSON.stringify({
					agentId: entry.agentId,
					name: "proj",
					url: "",
					wsUrl: "",
					port: 0,
					projectPath: shared,
					projectName: "proj",
					projectType: "node",
					card: CARD,
					registeredAt: Date.now(),
					entryType: "client",
					identity: "global",
					clientInfo: { clientName: entry.clientName, clientVersion: entry.clientVersion },
					session: { client: "codex", id: entry.threadId },
				}),
			});

		// Both bridges registered in one directory; B is the later registration.
		expect((await register({ agentId: "client-codex-bridge-a", clientName: "codex", clientVersion: "app-server-bridge", threadId: "thread-a" })).status).toBe(201);
		expect((await register({ agentId: "client-codex-bridge-b", clientName: "codex", clientVersion: "app-server-bridge", threadId: "thread-b" })).status).toBe(201);
		expect((await register({ agentId: "client-inner-a", clientName: "codex-mcp-client", clientVersion: "0.142.0", threadId: "thread-a" })).status).toBe(201);
		expect((await register({ agentId: "client-inner-b", clientName: "codex-mcp-client", clientVersion: "0.142.0", threadId: "thread-b" })).status).toBe(201);

		const ws = new WebSocket(`ws://localhost:${port}/ws`);
		cleanups.push(() => ws.terminate());
		await new Promise<void>((resolve, reject) => {
			ws.on("open", () => ws.send(JSON.stringify({ type: "identify", agentId: "client-inner-b" })));
			ws.on("message", (raw) => {
				if ((JSON.parse(String(raw)) as { type?: string }).type === "identified") resolve();
			});
			ws.on("error", reject);
		});

		const sent = await fetch(`${base}/channel/messages`, {
			method: "POST",
			headers: { "content-type": "application/json" },
			body: JSON.stringify({
				conversationId: "conv-codex-pair",
				messageId: "msg-codex-pair",
				fromAgentId: "client-inner-a",
				toAgentId: "client-inner-b",
				kind: "chat",
				content: "synthetic inner A to inner B",
				expectsResponse: true,
				expiresAt: Date.now() + 3_600_000,
			}),
		});
		expect(sent.status).toBe(201);

		const bridge = new McpAgentBridge({ registryUrl: base, auto: false, projectPath: shared, identity: "global" });
		const subject = bridge as unknown as {
			clientAgentId: string | null;
			clientProfile: CodexClientProfile;
		};
		subject.clientAgentId = "client-inner-b";
		subject.clientProfile = new CodexClientProfile();
		const harness = await createMcpTestHarness(bridge);
		cleanups.push(() => harness.close());

		const inbox = await harness.callTool("channel_inbox", { pendingOnly: true });
		const text = harness.textOf(inbox);
		const view = JSON.parse(String(text)) as {
			conversations: Array<{ conversationId: string; replyWith?: { agentId: string; originalFromAgentId?: string } }>;
		};
		const conversation = view.conversations.find((entry) => entry.conversationId === "conv-codex-pair");
		expect(conversation?.replyWith).toMatchObject({
			agentId: "client-codex-bridge-a",
			originalFromAgentId: "client-inner-a",
		});
	}, 30_000);
});
