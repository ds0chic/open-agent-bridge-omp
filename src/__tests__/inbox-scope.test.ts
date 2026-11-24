import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { WebSocket } from "ws";
import { OmpClientProfile } from "../client/profiles/omp-client-profile.js";
import { McpAgentBridge } from "../mcp/adapter.js";
import { RegistryServer } from "../registry/server.js";
import { createMcpTestHarness, reserveTcpPort } from "./helpers/mcp-test-harness.js";
import type { AgentCard } from "../types/a2a.js";

/**
 * D-01 (real repro, routing role): channel_inbox and channel_clear are not
 * scoped to this session. A third-party conversation with SELF as neither
 * participant, and a conversation from another identity, must not appear in
 * the inbox, and channel_clear must never suppress a conversation this client
 * is not part of.
 */

const SELF = "client-self";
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

describe("channel inbox scope", () => {
	it("lists only conversations this session participates in, within its identity", async () => {
		const dir = mkdtempSync(join(tmpdir(), "oab-inbox-scope-"));
		cleanups.push(() => rmSync(dir, { recursive: true, force: true }));
		const port = await reserveTcpPort();
		const registry = new RegistryServer(port, join(dir, "registry.sqlite"));
		cleanups.push(() => registry.stop());
		await registry.start();
		const base = `http://localhost:${port}`;

		const register = (agentId: string, identity: string) =>
			fetch(`${base}/agents`, {
				method: "POST",
				headers: { "content-type": "application/json" },
				body: JSON.stringify({
					agentId,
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
					identity,
					clientInfo: { clientName: "omp-coding-agent", clientVersion: "18.18.0" },
					session: { client: "omp", id: `session-${agentId}` },
				}),
			});

		const identify = (agentId: string) =>
			new Promise<WebSocket>((resolve, reject) => {
				const ws = new WebSocket(`ws://localhost:${port}/ws`);
				cleanups.push(() => ws.terminate());
				ws.on("open", () => ws.send(JSON.stringify({ type: "identify", agentId })));
				ws.on("message", (raw) => {
					if ((JSON.parse(String(raw)) as { type?: string }).type === "identified") resolve(ws);
				});
				ws.on("error", reject);
			});

		for (const [agentId, identity] of [
			[SELF, "global"],
			["client-b", "global"],
			["client-d2", "tenant2"],
		] as const) {
			expect((await register(agentId, identity)).status).toBe(201);
			await identify(agentId);
		}

		const send = async (input: {
			conversationId: string;
			messageId: string;
			fromAgentId: string;
			toAgentId: string;
			identity: string;
			content: string;
		}) => {
			const response = await fetch(`${base}/channel/messages`, {
				method: "POST",
				headers: { "content-type": "application/json" },
				body: JSON.stringify({
					...input,
					kind: "chat",
					expectsResponse: true,
					expiresAt: Date.now() + 3_600_000,
				}),
			});
			expect(response.status).toBe(201);
		};

		await send({
			conversationId: "conv-a-b-pending",
			messageId: "msg-a-b-pending",
			fromAgentId: "client-a",
			toAgentId: "client-b",
			identity: "global",
			content: "synthetic A to B pending; SELF is not a participant",
		});
		await send({
			conversationId: "conv-c-self",
			messageId: "msg-c-self",
			fromAgentId: "client-c",
			toAgentId: SELF,
			identity: "global",
			content: "synthetic C to SELF; the only legitimate inbound",
		});
		await send({
			conversationId: "conv-c2-d2-pending",
			messageId: "msg-c2-d2-pending",
			fromAgentId: "client-c2",
			toAgentId: "client-d2",
			identity: "tenant2",
			content: "synthetic tenant2 pair pending; must stay invisible to SELF",
		});
		await send({
			conversationId: "conv-a-b-answered",
			messageId: "msg-a-b-answered",
			fromAgentId: "client-a",
			toAgentId: "client-b",
			identity: "global",
			content: "synthetic A to B answered; SELF is not a participant",
		});
		await send({
			conversationId: "conv-c2-d2-answered",
			messageId: "msg-c2-d2-answered",
			fromAgentId: "client-c2",
			toAgentId: "client-d2",
			identity: "tenant2",
			content: "synthetic tenant2 pair answered; must stay invisible to SELF",
		});
		const answer = (conversationId: string, messageId: string) =>
			fetch(`${base}/channel/acks`, {
				method: "POST",
				headers: { "content-type": "application/json" },
				body: JSON.stringify({
					conversationId,
					messageId,
					state: "answered",
					actorId: "client-b",
					actorType: "client",
				}),
			});
		expect((await answer("conv-a-b-answered", "msg-a-b-answered")).status).toBe(201);
		expect((await answer("conv-c2-d2-answered", "msg-c2-d2-answered")).status).toBe(201);

		const bridge = new McpAgentBridge({ registryUrl: base, auto: false, projectPath: "/proj", identity: "global" });
		const internalsSubject = bridge as unknown as {
			clientAgentId: string | null;
			clientProfile: OmpClientProfile;
		};
		internalsSubject.clientAgentId = SELF;
		internalsSubject.clientProfile = new OmpClientProfile();
		const harness = await createMcpTestHarness(bridge);
		cleanups.push(() => harness.close());

		const inbox = await harness.callTool("channel_inbox", { pendingOnly: true, includeMessages: true });
		const inboxView = JSON.parse(String(harness.textOf(inbox))) as { conversations: Array<{ conversationId: string }> };
		expect(inboxView.conversations.map((entry) => entry.conversationId)).toEqual(["conv-c-self"]);

		const cleared = await harness.callTool("channel_clear", { scope: "all" });
		expect(harness.textOf(cleared)).toMatch(/Cleared 0 conversation/);
		for (const conversationId of ["conv-a-b-pending", "conv-c2-d2-pending", "conv-a-b-answered", "conv-c2-d2-answered"]) {
			const snapshot = await fetch(`${base}/channel/conversations/${conversationId}`);
			expect(snapshot.status).toBe(200);
		}
	}, 30_000);
});
