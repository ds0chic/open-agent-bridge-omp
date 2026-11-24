import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { WebSocket } from "ws";
import { RegistryServer } from "../registry/server.js";
import type { AgentCard } from "../types/a2a.js";
import { reserveTcpPort } from "./helpers/mcp-test-harness.js";

/**
 * A `client` entry is the MCP adapter itself. It can only receive messages
 * through its identified WebSocket, but `POST /agents` and `POST
 * /agents/:id/heartbeat` are plain HTTP and keep refreshing `healthy`. A
 * re-registration while the socket is already gone therefore produced a row
 * that read "healthy" forever with `wsConnected: false` — stale health that
 * masks a bridge outage.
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

interface AgentRow {
	agentId: string;
	healthy: boolean;
	wsConnected: boolean;
}

const cleanups: Array<() => Promise<void> | void> = [];
afterEach(async () => {
	for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

async function openRegistry(): Promise<{ base: string; port: number }> {
	const dir = mkdtempSync(join(tmpdir(), "oab-client-health-"));
	cleanups.push(() => rmSync(dir, { recursive: true, force: true }));
	const port = await reserveTcpPort();
	const registry = new RegistryServer(port, join(dir, "registry.sqlite"));
	cleanups.push(() => registry.stop());
	await registry.start();
	return { base: `http://localhost:${port}`, port };
}

function registration(agentId: string, entryType: "client" | "agent" = "client"): Record<string, unknown> {
	return {
		agentId,
		name: "proj",
		url: "",
		wsUrl: "",
		port: 0,
		projectPath: `/proj-${agentId}`,
		projectName: "proj",
		projectType: "node",
		card: CARD,
		registeredAt: Date.now(),
		entryType,
		identity: "global",
		clientInfo: { clientName: "omp-coding-agent", clientVersion: "1.0.0" },
		session: { client: "omp", id: `sess-${agentId}` },
	};
}

async function register(base: string, agentId: string, entryType: "client" | "agent" = "client"): Promise<void> {
	await fetch(`${base}/agents`, {
		method: "POST",
		headers: { "content-type": "application/json" },
		body: JSON.stringify(registration(agentId, entryType)),
	});
}

async function rows(base: string, query = ""): Promise<AgentRow[]> {
	return (await (await fetch(`${base}/agents${query}`)).json()) as AgentRow[];
}

describe("client health follows the socket", () => {
	it("does not report a client healthy when its adapter has no socket", async () => {
		const { base } = await openRegistry();
		await register(base, "client-ghost");

		const ghost = (await rows(base)).find((row) => row.agentId === "client-ghost");
		expect(ghost?.wsConnected).toBe(false);
		expect(ghost?.healthy).toBe(false);

		const detail = (await (await fetch(`${base}/agents/client-ghost`)).json()) as AgentRow;
		expect(detail.healthy).toBe(false);
		expect(detail.wsConnected).toBe(false);

		const healthy = await rows(base, "?healthy=true");
		expect(healthy.map((row) => row.agentId)).not.toContain("client-ghost");
	});

	it("keeps a non-client agent's stored health when it has no socket", async () => {
		const { base } = await openRegistry();
		await register(base, "agent-http", "agent");

		// A plain agent may serve over HTTP without a socket; only clients are
		// gated on the WS. This must not regress into hiding real agents.
		const row = (await rows(base)).find((entry) => entry.agentId === "agent-http");
		expect(row?.wsConnected).toBe(false);
		expect(row?.healthy).toBe(true);
	});

	it("reports the same client healthy once its socket has identified", async () => {
		const { base, port } = await openRegistry();
		await register(base, "client-live");

		const ws = new WebSocket(`ws://localhost:${port}/ws`);
		cleanups.push(() => ws.terminate());
		await new Promise<void>((resolve, reject) => {
			ws.on("open", () => ws.send(JSON.stringify({ type: "identify", agentId: "client-live" })));
			ws.on("message", (raw) => {
				const message = JSON.parse(String(raw)) as { type?: string };
				if (message.type === "identified") resolve();
			});
			ws.on("error", reject);
		});

		await expect
			.poll(async () => (await rows(base)).find((row) => row.agentId === "client-live")?.healthy)
			.toBe(true);
		expect((await rows(base)).find((row) => row.agentId === "client-live")?.wsConnected).toBe(true);
	});
});
