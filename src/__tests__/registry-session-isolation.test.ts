import { describe, expect, it } from "vitest";
import { AgentStore } from "../registry/store.js";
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

function client(id: string, sessionId: string | undefined, overrides: Partial<AgentRegistration> = {}): AgentRegistration {
  return {
    agentId: id,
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
    ...(sessionId ? { session: { client: "claude", id: sessionId } } : {}),
    ...overrides,
  };
}

describe("same-directory native sessions", () => {
  it("keeps two live sessions in one directory as separate entries", () => {
    const store = new AgentStore();
    store.register(client("c-a", "session-a"));
    store.register(client("c-b", "session-b"));
    expect(store.get("c-a")).toBeDefined();
    expect(store.get("c-b")).toBeDefined();
    expect(store.count()).toBe(2);
  });

  it("replaces the same native session after it resumes in another directory", () => {
    const store = new AgentStore();
    store.register(client("c-old", "session-a"));
    store.register(client("c-resumed", "session-a", { projectPath: "/moved" }));
    expect(store.get("c-old")).toBeUndefined();
    expect(store.get("c-resumed")?.projectPath).toBe("/moved");
  });

  it("does not let a new/forked session evict its same-directory peer", () => {
    const store = new AgentStore();
    store.register(client("c-a", "session-a"));
    store.register(client("c-fork", "session-b"));
    expect(store.get("c-a")).toBeDefined();
    expect(store.get("c-fork")).toBeDefined();
  });

  it("keeps two UNBOUND exact sessions in one directory (no id yet must not evict)", () => {
    const store = new AgentStore();
    store.register(client("c-unbound-a", undefined, { sessionStatus: "unbound" }));
    store.register(client("c-unbound-b", undefined, { sessionStatus: "unbound" }));
    expect(store.get("c-unbound-a")).toBeDefined();
    expect(store.get("c-unbound-b")).toBeDefined();
    expect(store.count()).toBe(2);
  });

  it("keeps the same native id in different identity namespaces distinct", () => {
    const store = new AgentStore();
    store.register(client("c-global", "session-a"));
    store.register(client("c-ticket", "session-a", { identity: "ticket-1", projectPath: "/moved" }));
    expect(store.list().map(entry => entry.agentId).sort()).toEqual(["c-global", "c-ticket"]);
  });

  it("does not replace a legacy client in another project without a native id", () => {
    const store = new AgentStore();
    store.register(client("c-first", undefined));
    store.register(client("c-second", undefined, { projectPath: "/moved" }));
    expect(store.list().map(entry => entry.agentId).sort()).toEqual(["c-first", "c-second"]);
  });

  it("updates metadata on every entry bound to the native id", () => {
    const store = new AgentStore();
    store.register(client("c-a", "session-a"));
    store.register(client("c-bridge", "session-a", {
      clientInfo: { clientName: "codex", clientVersion: "app-server-bridge" },
    }));
    const updated = store.updateSessionMetadata("claude", "session-a", "global", {
      name: "review",
      remarks: "PR duty",
    });
    expect(updated).toBe(2);
    expect(store.get("c-a")?.session).toMatchObject({ name: "review", remarks: "PR duty" });
    // A metadata update for another id touches nothing.
    expect(store.updateSessionMetadata("claude", "session-z", "global", { name: "x" })).toBe(0);
  });
});
