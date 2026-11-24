import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { WebSocket } from "ws";
import { RegistryServer } from "../registry/server.js";
import type { MessageStatusView } from "../client/message-status.js";
import type { AgentCard } from "../types/a2a.js";
import type { ChannelMessage } from "../types/messages.js";

/**
 * D-03 (real CLI repro, recovery role): a message that was already accepted by
 * the receiving session (`displayed_to_client`) is flipped to `failed` by the
 * registry sweeper once `expiresAt` passes, because the sweeper treats a
 * missing reply as a delivery failure. Status must stay `delivered`.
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

describe("ack sweeper and delivered messages", () => {
	it("keeps a delivered message delivered after its reply deadline expires", async () => {
		const dir = mkdtempSync(join(tmpdir(), "oab-sweeper-"));
		cleanups.push(() => rmSync(dir, { recursive: true, force: true }));
		const server = new RegistryServer(0, join(dir, "registry.sqlite"));
		cleanups.push(() => server.stop());
		await server.start();
		const internals = server as unknown as { httpServer: { address(): { port: number } } };
		const port = internals.httpServer.address().port;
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
		cleanups.push(() => ws.terminate());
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
				content: "synthetic sweeper probe",
				expectsResponse: true,
				expiresAt: Date.now() - 1_000,
				meta: { targetSessionId: "sess-1" },
			}),
		});
		expect(sent.status).toBe(201);
		const message = (await sent.json()) as ChannelMessage;

		const accepted = await fetch(`${base}/channel/acks`, {
			method: "POST",
			headers: { "content-type": "application/json" },
			body: JSON.stringify({
				conversationId: message.conversationId,
				messageId: message.messageId,
				state: "displayed_to_client",
				actorId: "bridge",
				actorType: "bridge",
				attemptCount: 1,
			}),
		});
		expect(accepted.status).toBe(201);

		const statusUrl = `${base}/channel/messages/${encodeURIComponent(message.conversationId)}/${encodeURIComponent(message.messageId)}/status`;
		const delivered = (await (await fetch(statusUrl)).json()) as MessageStatusView;
		expect(delivered).toMatchObject({ state: "delivered", deliveredEarlier: true });

		// The 60 s sweeper is private; the test drives one sweep to avoid waiting.
		const sweeper = server as unknown as { sweepExpiredAcks(): void };
		sweeper.sweepExpiredAcks();

		const afterSweep = (await (await fetch(statusUrl)).json()) as MessageStatusView;
		expect(afterSweep.state).toBe("delivered");
		expect(afterSweep.deliveredEarlier).toBe(true);
	}, 30_000);
});
