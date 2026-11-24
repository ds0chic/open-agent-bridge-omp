import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { WebSocket } from "ws";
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

const servers: RegistryServer[] = [];
const dirs: string[] = [];
const sockets: WebSocket[] = [];

afterEach(async () => {
  for (const ws of sockets.splice(0)) ws.terminate();
  for (const server of servers.splice(0)) await server.stop();
  for (const dir of dirs.splice(0)) rmSync(dir, { recursive: true, force: true });
});

async function startServer(): Promise<{ base: string; wsUrl: string; port: number }> {
  const dir = mkdtempSync(join(tmpdir(), "oab-reg-ws-"));
  dirs.push(dir);
  const server = new RegistryServer(0, join(dir, "registry.sqlite"));
  servers.push(server);
  await server.start();
  const port = (server as unknown as { httpServer: { address(): { port: number } } }).httpServer.address().port;
  return { base: `http://localhost:${port}`, wsUrl: `ws://localhost:${port}/ws`, port };
}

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

function identify(wsUrl: string, agentId: string): Promise<WebSocket> {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(wsUrl);
    sockets.push(ws);
    const timer = setTimeout(() => reject(new Error(`identify timeout for ${agentId}`)), 3_000);
    ws.on("open", () => ws.send(JSON.stringify({ type: "identify", agentId })));
    ws.on("message", (raw) => {
      const message = JSON.parse(String(raw)) as { type?: string };
      if (message.type === "identified") {
        clearTimeout(timer);
        resolve(ws);
      }
    });
    ws.on("error", reject);
  });
}

describe("registry WS identity after restart", () => {
  it("keeps same-directory sessions with different native ids mapped", async () => {
    const { base, wsUrl } = await startServer();
    for (const [id, session] of [
      ["client-a", "session-a"],
      ["client-b", "session-b"],
    ]) {
      const res = await fetch(`${base}/agents`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(registration(id, session)),
      });
      expect(res.status).toBe(201);
    }

    const wsA = await identify(wsUrl, "client-a");
    const wsB = await identify(wsUrl, "client-b");
    expect(wsA.readyState).toBe(WebSocket.OPEN);
    expect(wsB.readyState).toBe(WebSocket.OPEN);

    const agents = (await (await fetch(`${base}/agents`)).json()) as RegistryEntry[];
    expect(agents.map((a) => a.agentId).sort()).toEqual(["client-a", "client-b"]);
    const health = (await (await fetch(`${base}/health`)).json()) as { wsConnections: number };
    expect(health.wsConnections).toBe(2);
  });

  it("supersedes a cross-directory resumed session while preserving its same-directory peer", async () => {
    const { base, wsUrl } = await startServer();
    for (const [id, session] of [
      ["client-a", "session-a"],
      ["client-b-old", "session-b"],
    ]) {
      await fetch(`${base}/agents`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(registration(id, session)),
      });
    }
    const wsA = await identify(wsUrl, "client-a");
    const wsBOld = await identify(wsUrl, "client-b-old");

    // Resume B in another directory; its old socket must close and A must survive.
    await fetch(`${base}/agents`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ ...registration("client-b-new", "session-b"), projectPath: "/moved" }),
    });
    const closed = once(wsBOld, "close");
    await identify(wsUrl, "client-b-new");
    const resumed = (await (await fetch(`${base}/agents`)).json()) as RegistryEntry[];
    expect(resumed.map(entry => entry.agentId).sort()).toEqual(["client-a", "client-b-new"]);
    await closed;

    expect(wsA.readyState).toBe(WebSocket.OPEN);
    const agents = (await (await fetch(`${base}/agents`)).json()) as RegistryEntry[];
    expect(agents.map((a) => a.agentId).sort()).toEqual(["client-a", "client-b-new"]);
    expect((await (await fetch(`${base}/health`)).json() as { wsConnections: number }).wsConnections).toBe(2);
  });
});
