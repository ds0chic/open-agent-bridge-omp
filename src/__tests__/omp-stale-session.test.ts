import { ListRootsRequestSchema } from "@modelcontextprotocol/sdk/types.js";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { afterEach, describe, expect, it } from "vitest";
import type { ChannelClientRuntime } from "../client/channel-client-runtime.js";
import { ompSessionBindingPath, writeSessionBinding } from "../client/native-session.js";
import { McpAgentBridge } from "../mcp/adapter.js";
import { RegistryServer } from "../registry/server.js";
import type { RegistryEntry } from "../types/messages.js";
import { createMcpTestHarness, reserveTcpPort } from "./helpers/mcp-test-harness.js";

/**
 * ID-2a/2c (real repro, recovery role; host premise confirmed by the summary's
 * real OMP newSession run): OMP publishes a new native session id on /new and
 * rewrites the sidecar, but the MCP adapter keeps returning the retired id
 * until an inbound delivery happens. A session_info call must re-resolve the
 * host's current binding on demand — including when the sidecar arrived after
 * the adapter registered unbound.
 */

const cleanups: Array<() => Promise<void> | void> = [];

afterEach(async () => {
	for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

type Harness = {
	base: string;
	agents: () => Promise<RegistryEntry[]>;
	callSessionInfo: () => Promise<Record<string, unknown>>;
	callListAgents: () => Promise<string>;
	publish: (sessionId: string) => void;
};

async function startHarness(runtimeDir: string, projectPath: string): Promise<Harness> {
	const dbPath = join(runtimeDir, "registry.sqlite");
	const port = await reserveTcpPort();
	const registry = new RegistryServer(port, dbPath);
	cleanups.push(() => registry.stop());
	await registry.start();
	const base = `http://localhost:${port}`;
	const agents = async () => (await (await fetch(`${base}/agents`)).json()) as RegistryEntry[];

	const bridge = new McpAgentBridge({ registryUrl: base, auto: false, projectPath });
	const internals = bridge as unknown as {
		channelRuntime: ChannelClientRuntime;
		setupClientDetection(): void;
		clearSyncTimers(): void;
	};
	internals.setupClientDetection();
	const harness = await createMcpTestHarness(bridge, {
		clientName: "omp-coding-agent",
		clientVersion: "18.18.0",
		clientOptions: { capabilities: { roots: {} } },
		configureClient: (client) => {
			client.setRequestHandler(ListRootsRequestSchema, async () => ({
				roots: [{ uri: pathToFileURL(projectPath).href }],
			}));
		},
	});
	cleanups.push(async () => {
		internals.clearSyncTimers();
		await internals.channelRuntime.destroyRuntime();
		await harness.close();
	});

	const publish = (sessionId: string) =>
		writeSessionBinding(ompSessionBindingPath(process.ppid, process.env), {
			version: 1,
			client: "omp",
			sessionId,
			projectPath,
			updatedAt: Date.now(),
		});

	const callSessionInfo = async () => {
		const result = await harness.callTool("session_info", {});
		const text = harness.textOf(result);
		if (result.isError) throw new Error(String(text));
		return JSON.parse(String(text)) as Record<string, unknown>;
	};

	const callListAgents = async () => {
		const result = await harness.callTool("list_agents", { includeClients: true });
		return String(harness.textOf(result));
	};

	return { base, agents, callSessionInfo, callListAgents, publish };
}

describe("OMP stale native session binding", () => {
	it("ID-2a: session_info re-resolves the sidecar after a native session switch", async () => {
		const savedRuntime = process.env.XDG_RUNTIME_DIR;
		const runtime = mkdtempSync(join(tmpdir(), "oab-omp-stale-"));
		process.env.XDG_RUNTIME_DIR = runtime;
		const launch = join(runtime, "launch");
		cleanups.push(() => {
			if (savedRuntime === undefined) delete process.env.XDG_RUNTIME_DIR;
			else process.env.XDG_RUNTIME_DIR = savedRuntime;
			rmSync(runtime, { recursive: true, force: true });
		});

		const harness = await startHarness(runtime, launch);
		harness.publish("session-old");
		await expect.poll(async () => (await harness.agents()).length).toBe(1);
		expect(await harness.callSessionInfo()).toMatchObject({ sessionId: "session-old" });

		// The real OMP newSession() rewrote the sidecar; no inbound delivery yet.
		harness.publish("session-new");

		expect(await harness.callSessionInfo()).toMatchObject({ sessionId: "session-new" });
		await expect.poll(async () => (await harness.agents()).map((entry) => entry.session?.id)).toEqual(["session-new"]);
	}, 30_000);

	it("ID-2c: a session that registered unbound recovers when the sidecar appears later", async () => {
		const savedRuntime = process.env.XDG_RUNTIME_DIR;
		const runtime = mkdtempSync(join(tmpdir(), "oab-omp-unbound-"));
		process.env.XDG_RUNTIME_DIR = runtime;
		const launch = join(runtime, "launch");
		cleanups.push(() => {
			if (savedRuntime === undefined) delete process.env.XDG_RUNTIME_DIR;
			else process.env.XDG_RUNTIME_DIR = savedRuntime;
			rmSync(runtime, { recursive: true, force: true });
		});

		const harness = await startHarness(runtime, launch);
		await expect.poll(async () => (await harness.agents()).length).toBe(1);
		expect((await harness.agents())[0].sessionStatus).toBe("unbound");

		harness.publish("session-late");

		expect(await harness.callSessionInfo()).toMatchObject({ sessionId: "session-late" });
		await expect.poll(async () => (await harness.agents()).map((entry) => entry.session?.id)).toEqual(["session-late"]);
	}, 30_000);

	it("ID-2b: list_agents shows the new session without an inbound delivery", async () => {
		const savedRuntime = process.env.XDG_RUNTIME_DIR;
		const runtime = mkdtempSync(join(tmpdir(), "oab-omp-discovery-"));
		process.env.XDG_RUNTIME_DIR = runtime;
		const launch = join(runtime, "launch");
		cleanups.push(() => {
			if (savedRuntime === undefined) delete process.env.XDG_RUNTIME_DIR;
			else process.env.XDG_RUNTIME_DIR = savedRuntime;
			rmSync(runtime, { recursive: true, force: true });
		});

		const harness = await startHarness(runtime, launch);
		harness.publish("session-old");
		await expect.poll(async () => (await harness.agents()).length).toBe(1);
		expect(await harness.callListAgents()).toContain("omp:session-old");

		harness.publish("session-new");

		expect(await harness.callListAgents()).toContain("omp:session-new");
	}, 30_000);
});
