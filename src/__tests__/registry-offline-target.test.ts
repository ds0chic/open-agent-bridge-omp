import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { RegistryServer } from "../registry/server.js";
import type { AgentCard } from "../types/a2a.js";
import type { AgentRegistration } from "../types/messages.js";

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

const dirs: string[] = [];
const servers: RegistryServer[] = [];

afterEach(async () => {
  for (const server of servers.splice(0)) await server.stop();
  for (const dir of dirs.splice(0)) rmSync(dir, { recursive: true, force: true });
});

function server(): RegistryServer {
  const dir = mkdtempSync(join(tmpdir(), "oab-reg-"));
  dirs.push(dir);
  const instance = new RegistryServer(0, join(dir, "registry.sqlite"));
  servers.push(instance);
  return instance;
}

function registration(overrides: Partial<AgentRegistration>): AgentRegistration {
  return {
    agentId: "client-a",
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
    ...overrides,
  };
}

function subject(): {
  register: (r: AgentRegistration) => void;
  offline: (id?: string) => string | null;
  markUnhealthy: (id: string) => void;
  mapWs: (id: string) => void;
} {
  const instance = server() as unknown as {
    store: {
      register: (r: AgentRegistration) => unknown;
      markUnhealthy: (id: string) => void;
    };
    agentWsMap: Map<string, unknown>;
    offlineTargetError: (id?: string) => string | null;
  };
  return {
    register: (r) => {
      instance.store.register(r);
    },
    offline: (id) => instance.offlineTargetError(id),
    markUnhealthy: (id) => instance.store.markUnhealthy(id),
    mapWs: (id) => {
      // ws.OPEN === 1; the registry now checks the socket is still usable.
      instance.agentWsMap.set(id, { readyState: 1 });
    },
  };
}

describe("registry pre-store offline check", () => {
  it("rejects an unregistered client target before storing anything", () => {
    expect(subject().offline("client-missing")).toMatch(/offline/i);
  });

  it("accepts a live bound exact session whose WS is identified", () => {
    const s = subject();
    s.register(registration({ session: { client: "claude", id: "session-a" } }));
    s.mapWs("client-a");
    expect(s.offline("client-a")).toBeNull();
  });

  it("rejects a re-registered exact session before its WS identifies", () => {
    const s = subject();
    s.register(registration({ session: { client: "claude", id: "session-a" } }));
    expect(s.offline("client-a")).toMatch(/not connected to this registry yet/i);
    s.mapWs("client-a");
    expect(s.offline("client-a")).toBeNull();
  });

  it("rejects an exact session with no native id", () => {
    const s = subject();
    s.register(registration({ sessionStatus: "unbound" }));
    expect(s.offline("client-a")).toMatch(/no bound native session id/i);
  });

  it("rejects an unhealthy exact session", () => {
    const s = subject();
    s.register(registration({ session: { client: "claude", id: "session-a" } }));
    s.markUnhealthy("client-a");
    expect(s.offline("client-a")).toMatch(/offline/i);
  });

  it("does not reject legacy clients that are not session-bound", () => {
    const s = subject();
    s.register(
      registration({
        agentId: "client-opencode",
        clientInfo: { clientName: "opencode", clientVersion: "2.0.0" },
      }),
    );
    expect(s.offline("client-opencode")).toBeNull();
  });
});
