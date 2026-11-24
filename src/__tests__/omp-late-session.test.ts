import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it } from "vitest";
import { ompSessionBindingPath, writeSessionBinding } from "../client/native-session.js";
import { McpAgentBridge } from "../mcp/adapter.js";
import { RegistryServer } from "../registry/server.js";
import type { RegistryEntry } from "../types/messages.js";
import { createMcpTestHarness, reserveTcpPort, type McpTestHarness } from "./helpers/mcp-test-harness.js";

it("registers the exact OMP session published after MCP initialization without a restart or tool call", async () => {
  const directory = mkdtempSync(join(tmpdir(), "oab-omp-late-"));
  const savedRuntime = process.env.XDG_RUNTIME_DIR;
  process.env.XDG_RUNTIME_DIR = directory;
  let registry: RegistryServer | undefined;
  let bridge: McpAgentBridge | undefined;
  let harness: McpTestHarness | undefined;
  try {
    const port = await reserveTcpPort();
    registry = new RegistryServer(port, join(directory, "registry.sqlite"));
    await registry.start();
    const url = `http://localhost:${port}`;
    const agents = async () => (await (await fetch(`${url}/agents`)).json()) as RegistryEntry[];
    bridge = new McpAgentBridge({ registryUrl: url, auto: false, projectPath: directory });
    (bridge as unknown as { setupClientDetection(): void }).setupClientDetection();
    harness = await createMcpTestHarness(bridge, { clientName: "omp-coding-agent", clientVersion: "18.16.0" });
    await expect.poll(async () => (await agents()).some(a => a.healthy)).toBe(true);
    writeSessionBinding(ompSessionBindingPath(process.ppid), {
      version: 1, client: "omp", sessionId: "late-native-session", projectPath: directory, updatedAt: Date.now(),
    });
    await expect.poll(async () => (await agents()).filter(a => a.healthy).map(a => a.session?.id), { timeout: 5_000 })
      .toEqual(["late-native-session"]);
  } finally {
    await bridge?.close();
    await harness?.close();
    await registry?.stop();
    if (savedRuntime === undefined) delete process.env.XDG_RUNTIME_DIR;
    else process.env.XDG_RUNTIME_DIR = savedRuntime;
    rmSync(directory, { recursive: true, force: true });
  }
}, 15_000);
