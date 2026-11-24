import { ListRootsRequestSchema } from "@modelcontextprotocol/sdk/types.js";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { expect, it, vi } from "vitest";
import type { ChannelClientRuntime } from "../client/channel-client-runtime.js";
import { ompSessionBindingPath, writeSessionBinding } from "../client/native-session.js";
import { McpAgentBridge } from "../mcp/adapter.js";
import { RegistryServer } from "../registry/server.js";
import type { RegistryEntry } from "../types/messages.js";
import {
  createMcpTestHarness,
  reserveTcpPort,
  type McpTestHarness,
} from "./helpers/mcp-test-harness.js";

it("keeps the startup OMP project until the session restarts despite changed sidecar roots", async () => {
  const directory = mkdtempSync(join(tmpdir(), "oab-omp-project-"));
  const savedRuntime = process.env.XDG_RUNTIME_DIR;
  process.env.XDG_RUNTIME_DIR = directory;
  const launch = join(directory, "launch");
  const current = join(directory, "current");
  const moved = join(directory, "moved");
  const dbPath = join(directory, "registry.sqlite");
  let registry: RegistryServer | undefined;
  let subject!: {
    channelRuntime: ChannelClientRuntime;
    setupClientDetection(): void;
    clearSyncTimers(): void;
    refreshNativeSession(): boolean;
  };
  let harness!: McpTestHarness;
  const publish = (projectPath: string) => writeSessionBinding(ompSessionBindingPath(process.ppid), {
    version: 1, client: "omp", sessionId: "moving-session", projectPath, updatedAt: Date.now(),
  });
  try {
    const port = await reserveTcpPort();
    registry = new RegistryServer(port, dbPath);
    await registry.start();
    const url = `http://localhost:${port}`;
    const agents = async () => (await (await fetch(`${url}/agents`)).json()) as RegistryEntry[];

    const connectBridge = async () => {
      const bridge = new McpAgentBridge({ registryUrl: url, auto: false, projectPath: launch });
      const internals = bridge as unknown as NonNullable<typeof subject>;
      internals.setupClientDetection();
      const next = await createMcpTestHarness(bridge, {
        clientName: "omp-coding-agent",
        clientVersion: "18.16.0",
        clientOptions: { capabilities: { roots: {} } },
        configureClient: (client) => {
          client.setRequestHandler(ListRootsRequestSchema, async () => ({
            roots: [{ uri: pathToFileURL(launch).href }],
          }));
        },
      });
      return { internals, next };
    };

    publish(current);
    ({ internals: subject, next: harness } = await connectBridge());
    await expect.poll(async () => (await agents())[0]?.projectPath).toBe(current);
    const firstId = (await agents())[0].agentId;
    const savedMetadata = await harness.callTool("session_info", {
      name: "moving-reviewer", remarks: "same native session",
    });
    expect(savedMetadata.isError).not.toBe(true);

    // A directory change alone must not trigger rediscovery or re-registration.
    vi.useFakeTimers({ toFake: ["setInterval", "clearInterval"] });
    publish(moved);
    await vi.advanceTimersByTimeAsync(60_000);
    expect(subject.refreshNativeSession()).toBe(false);
    const unchanged = await agents();
    expect(unchanged).toMatchObject([{ agentId: firstId, projectPath: current,
      projectName: "current", session: { client: "omp", id: "moving-session" } }]);
    vi.useRealTimers();

    await registry.stop();
    registry = new RegistryServer(port, dbPath);
    await registry.start();
    await expect.poll(async () => {
      const health = await (await fetch(`${url}/health`)).json() as { wsConnections: number };
      const entries = await agents();
      return health.wsConnections === 1 && entries.length === 1 && entries[0].healthy;
    }, { timeout: 12_000 }).toBe(true);
    expect(await agents()).toMatchObject([{ agentId: firstId, projectPath: current,
      projectName: "current", session: { client: "omp", id: "moving-session" } }]);

    subject.clearSyncTimers();
    await subject.channelRuntime.destroyRuntime();
    await harness.close();
    ({ internals: subject, next: harness } = await connectBridge());
    await expect.poll(async () => (await agents()).map(a => a.projectPath)).toEqual([moved]);
    expect((await agents())[0].agentId).toBe(firstId);
    expect((await agents())[0].session).toMatchObject({ name: "moving-reviewer", remarks: "same native session" });
    const restoredInfo = await harness.callTool("session_info", {});
    expect(JSON.parse(String(harness.textOf(restoredInfo)))).toMatchObject({
      agentId: firstId, sessionId: "moving-session", name: "moving-reviewer", remarks: "same native session",
    });
  } finally {
    vi.useRealTimers();
    subject?.clearSyncTimers();
    await subject?.channelRuntime.destroyRuntime();
    await harness?.close();
    await registry?.stop();
    if (savedRuntime === undefined) delete process.env.XDG_RUNTIME_DIR;
    else process.env.XDG_RUNTIME_DIR = savedRuntime;
    rmSync(directory, { recursive: true, force: true });
  }
}, 25_000);
