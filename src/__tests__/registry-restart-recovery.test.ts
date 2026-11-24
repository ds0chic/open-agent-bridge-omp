import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { ChannelClientRuntime } from "../client/channel-client-runtime.js";
import { ChannelTransport } from "../client/channel-transport.js";
import { RegistryServer } from "../registry/server.js";
import type { AgentCard } from "../types/a2a.js";
import type { AgentRegistration, RegistryEntry } from "../types/messages.js";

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

function registration(agentId: string, sessionId: string): AgentRegistration {
  return {
    agentId,
    name: "proj",
    url: "",
    wsUrl: "",
    port: 0,
    projectPath: "/same/dir",
    projectName: "proj",
    projectType: "node",
    card: CARD,
    registeredAt: Date.now(),
    entryType: "client",
    identity: "global",
    clientInfo: { clientName: "claude-code", clientVersion: "2.1.319" },
    session: { client: "claude", id: sessionId },
  };
}

async function waitFor(predicate: () => Promise<boolean>, timeoutMs = 10_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  throw new Error("condition not met before timeout");
}

describe("registry restart recovery", () => {
  it("re-registers and re-identifies every same-directory session", async () => {
    const dir = mkdtempSync(join(tmpdir(), "oab-reg-restart-"));
    const dbPath = join(dir, "registry.sqlite");
    const first = new RegistryServer(0, dbPath);
    cleanups.push(() => rmSync(dir, { recursive: true, force: true }));
    await first.start();
    const port = (first as unknown as { httpServer: { address(): { port: number } } }).httpServer.address().port;

    const runtimes = ["client-a", "client-b"].map((agentId, index) => {
      const runtime = new ChannelClientRuntime({
        transport: new ChannelTransport({ registryUrl: `http://localhost:${port}` }),
        reconnectDelayMs: 50,
        maxReconnectAttempts: 100,
      });
      runtime.on("ws.open", () => void runtime.refreshRegistration());
      cleanups.push(() => runtime.destroyRuntime());
      return { agentId, sessionId: `session-${index + 1}`, runtime };
    });
    for (const { agentId, sessionId, runtime } of runtimes) {
      await runtime.activateClient(registration(agentId, sessionId));
    }

    const healthy = async (): Promise<boolean> => {
      const health = (await (await fetch(`http://localhost:${port}/health`)).json()) as { wsConnections: number };
      const agents = (await (await fetch(`http://localhost:${port}/agents`)).json()) as RegistryEntry[];
      return health.wsConnections === 2 && agents.length === 2;
    };
    await waitFor(healthy);

    await first.stop();
    const second = new RegistryServer(port, dbPath);
    cleanups.push(() => second.stop());
    await second.start();

    await waitFor(async () => {
      try {
        return await healthy();
      } catch {
        return false;
      }
    });

    const agents = (await (await fetch(`http://localhost:${port}/agents`)).json()) as RegistryEntry[];
    expect(agents.map((a) => a.agentId).sort()).toEqual(["client-a", "client-b"]);
    expect((await (await fetch(`http://localhost:${port}/health`)).json() as { wsConnections: number }).wsConnections).toBe(2);
  }, 20_000);
});
