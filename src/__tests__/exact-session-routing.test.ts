import { EventEmitter } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { listenHostInbox } from "../client/host-inbox-socket.js";
import {
  ompSessionBindingPath,
  writeSessionBinding,
  type SessionBinding,
} from "../client/native-session.js";
import { classifyMessageStatus } from "../client/message-status.js";
import { CodexClientProfile } from "../client/profiles/codex-client-profile.js";
import { OmpClientProfile } from "../client/profiles/omp-client-profile.js";
import { buildStableClientAgentId, McpAgentBridge } from "../mcp/adapter.js";
import type { AgentCard } from "../types/a2a.js";
import type { ChannelAck, ChannelMessage, RegistryEntry } from "../types/messages.js";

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

function entry(params: {
  id: string;
  sessionId?: string;
  clientName?: string;
  clientVersion?: string;
  healthy?: boolean;
  project?: string;
}): RegistryEntry {
  return {
    agentId: params.id,
    name: "proj",
    url: "",
    wsUrl: "",
    port: 0,
    projectPath: params.project ?? "/proj",
    projectName: "proj",
    projectType: "node",
    card: CARD,
    registeredAt: Date.now(),
    lastHeartbeat: Date.now(),
    healthy: params.healthy ?? true,
    entryType: "client",
    identity: "global",
    clientInfo: {
      clientName: params.clientName ?? "claude-code",
      clientVersion: params.clientVersion ?? "2.1.319",
    },
    ...(params.sessionId
      ? { session: { client: params.clientName?.includes("codex") ? "codex" : "claude", id: params.sessionId } }
      : {}),
  };
}

function bridgeWith(entries: RegistryEntry[]): McpAgentBridge {
  const bridge = new McpAgentBridge({ auto: false, projectPath: "/proj", identity: "global" });
  (bridge as unknown as { registry: { listAgents: () => Promise<RegistryEntry[]> } }).registry = {
    listAgents: async () => entries,
  };
  return bridge;
}

const runtimeDirs: string[] = [];
const savedRuntime = process.env.XDG_RUNTIME_DIR;

afterEach(() => {
  for (const dir of runtimeDirs.splice(0)) rmSync(dir, { recursive: true, force: true });
  if (savedRuntime === undefined) delete process.env.XDG_RUNTIME_DIR;
  else process.env.XDG_RUNTIME_DIR = savedRuntime;
  vi.unstubAllEnvs();
});

describe("exact target resolution", () => {
  it("resolves each same-directory session by its exact agentId", async () => {
    const a = entry({ id: "client-a", sessionId: "session-a" });
    const b = entry({ id: "client-b", sessionId: "session-b" });
    const bridge = bridgeWith([a, b]) as unknown as {
      resolveClientSession: (p: { clientId?: string }) => Promise<RegistryEntry>;
    };
    await expect(bridge.resolveClientSession({ clientId: "client-a" })).resolves.toMatchObject({ agentId: "client-a" });
    await expect(bridge.resolveClientSession({ clientId: "client-b" })).resolves.toMatchObject({ agentId: "client-b" });
  });

  it("resolves by native session id and prefers the bridge that owns it", async () => {
    const inner = entry({ id: "client-inner", sessionId: "thread-1", clientName: "codex-mcp-client" });
    const bridgeEntry = entry({
      id: "client-bridge",
      sessionId: "thread-1",
      clientName: "codex",
      clientVersion: "app-server-bridge",
    });
    const bridge = bridgeWith([inner, bridgeEntry]) as unknown as {
      resolveClientSession: (p: { sessionId?: string }) => Promise<RegistryEntry>;
    };
    await expect(bridge.resolveClientSession({ sessionId: "thread-1" })).resolves.toMatchObject({
      agentId: "client-bridge",
    });
  });

  it("does NOT resolve an exact session by directory", async () => {
    const bridge = bridgeWith([entry({ id: "client-a", sessionId: "session-a" })]) as unknown as {
      resolveClientSession: (p: { project?: string }) => Promise<RegistryEntry>;
    };
    await expect(bridge.resolveClientSession({ project: "proj" })).rejects.toThrow(/must be addressed exactly/i);
  });

  it("does NOT fall back to a same-directory peer when the exact id is gone", async () => {
    // Only the same-directory peer is live; the addressed session is absent.
    const bridge = bridgeWith([entry({ id: "client-peer", sessionId: "session-peer" })]) as unknown as {
      resolveClientSession: (p: { clientId?: string }) => Promise<RegistryEntry>;
    };
    await expect(bridge.resolveClientSession({ clientId: "client-dead" })).rejects.toThrow(/offline or unknown/i);
  });

  it("rejects an offline exact target instead of storing the message", async () => {
    const bridge = bridgeWith([entry({ id: "client-a", sessionId: "session-a", healthy: false })]) as unknown as {
      resolveClientSession: (p: { clientId?: string }) => Promise<RegistryEntry>;
    };
    await expect(bridge.resolveClientSession({ clientId: "client-a" })).rejects.toThrow(/offline/i);
  });

  it("rejects an exact client with no bound native id", async () => {
    const bridge = bridgeWith([entry({ id: "client-unbound" })]) as unknown as {
      resolveClientSession: (p: { clientId?: string }) => Promise<RegistryEntry>;
    };
    await expect(bridge.resolveClientSession({ clientId: "client-unbound" })).rejects.toThrow(
      /no bound native session id/i,
    );
  });
});

describe("native session rebind", () => {
  it("retires the old address when the host switches session", async () => {
    const runtime = mkdtempSync(join(tmpdir(), "oab-omp-rt-"));
    runtimeDirs.push(runtime);
    process.env.XDG_RUNTIME_DIR = runtime;

    const bridge = new McpAgentBridge({ auto: false, projectPath: "/proj", identity: "global" });
    const subject = bridge as unknown as {
      clientProfile: OmpClientProfile;
      clientAgentId: string | null;
      nativeSession: SessionBinding | null;
      detectedClientName: string;
      detectedClientVersion: string;
      detectedProjectName: string;
      detectedProjectType: string;
      resolvedProjectPath: string;
      retiredAgentIds: Set<string>;
      channelRuntime: { deactivateClient: () => Promise<void>; activateClient: () => Promise<void> };
      syncRegistryToLocalStore: () => Promise<void>;
      refreshNativeSession: () => boolean;
    };
    subject.clientProfile = new OmpClientProfile();
    subject.detectedClientName = "omp-coding-agent";
    subject.detectedClientVersion = "18.16.0";
    subject.detectedProjectName = "proj";
    subject.detectedProjectType = "node";
    subject.resolvedProjectPath = "/proj";

    const oldId = buildStableClientAgentId("omp-coding-agent", "/proj", "global", "session-old");
    subject.clientAgentId = oldId;
    subject.nativeSession = { client: "omp", id: "session-old" };
    subject.channelRuntime = { deactivateClient: vi.fn(async () => {}), activateClient: vi.fn(async () => {}) };
    subject.syncRegistryToLocalStore = vi.fn(async () => {});

    writeSessionBinding(ompSessionBindingPath(process.ppid, process.env), {
      version: 1,
      client: "omp",
      sessionId: "session-new",
      projectPath: "/proj",
      updatedAt: Date.now(),
    });

    expect(subject.refreshNativeSession()).toBe(true);
    await new Promise((resolve) => setTimeout(resolve, 10));

    expect(subject.clientAgentId).not.toBe(oldId);
    expect(subject.clientAgentId).toBe(
      buildStableClientAgentId("omp-coding-agent", "/proj", "global", "session-new"),
    );
    expect(subject.nativeSession?.id).toBe("session-new");
    expect(subject.retiredAgentIds.has(oldId)).toBe(true);

    // Resuming the old session restores its original address; it is no longer
    // a retired target.
    writeSessionBinding(ompSessionBindingPath(process.ppid, process.env), {
      version: 1,
      client: "omp",
      sessionId: "session-old",
      projectPath: "/proj",
      updatedAt: Date.now(),
    });
    expect(subject.refreshNativeSession()).toBe(true);
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(subject.clientAgentId).toBe(oldId);
    expect(subject.retiredAgentIds.has(oldId)).toBe(false);
  });
});

describe("unbound session cleanup", () => {
  it("deregisters the row when the host stops publishing an id", async () => {
    const runtime = mkdtempSync(join(tmpdir(), "oab-omp-rt-"));
    runtimeDirs.push(runtime);
    process.env.XDG_RUNTIME_DIR = runtime;

    const bridge = new McpAgentBridge({ auto: false, projectPath: "/proj", identity: "global" });
    const subject = bridge as unknown as {
      clientProfile: OmpClientProfile;
      clientAgentId: string | null;
      nativeSession: SessionBinding | null;
      detectedClientName: string;
      detectedClientVersion: string;
      detectedProjectName: string;
      detectedProjectType: string;
      resolvedProjectPath: string;
      retiredAgentIds: Set<string>;
      channelRuntime: { deactivateClient: () => Promise<void>; activateClient: () => Promise<void> };
      refreshNativeSession: () => boolean;
    };
    subject.clientProfile = new OmpClientProfile();
    subject.detectedClientName = "omp-coding-agent";
    subject.detectedClientVersion = "18.16.0";
    subject.detectedProjectName = "proj";
    subject.detectedProjectType = "node";
    subject.resolvedProjectPath = "/proj";
    const oldId = buildStableClientAgentId("omp-coding-agent", "/proj", "global", "session-a");
    subject.clientAgentId = oldId;
    subject.nativeSession = { client: "omp", id: "session-a" };
    const deactivate = vi.fn(async () => {});
    subject.channelRuntime = { deactivateClient: deactivate, activateClient: vi.fn(async () => {}) };

    // No sidecar exists: the host no longer publishes this session.
    expect(subject.refreshNativeSession()).toBe(true);
    await new Promise((resolve) => setTimeout(resolve, 10));

    expect(deactivate).toHaveBeenCalled();
    expect(subject.clientAgentId).toBeNull();
    expect(subject.nativeSession).toBeNull();
    expect(subject.retiredAgentIds.has(oldId)).toBe(true);
  });
});

describe("exact delivery observers", () => {
  it.each(["current", "changed"])(
    "does not let a Codex inner mirror overwrite its sibling bridge receipt with a %s binding",
    (bindingState) => {
      const bridge = new McpAgentBridge({ auto: false, projectPath: "/proj", identity: "global" });
      const subject = bridge as unknown as {
        clientProfile: CodexClientProfile;
        clientAgentId: string;
        nativeSession: SessionBinding;
        resolvedProjectPath: string;
        siblingBridgeAgentIds: Set<string>;
        channelRuntime: EventEmitter;
        setupChannelRuntime: () => void;
        deliverChannelMessage: (m: ChannelMessage) => void;
        postChannelAck: (ack: ChannelAck) => Promise<void>;
      };
      subject.clientProfile = new CodexClientProfile();
      subject.clientAgentId = "client-inner";
      subject.nativeSession = { client: "codex", id: "thread-live" };
      subject.resolvedProjectPath = "/proj";
      subject.siblingBridgeAgentIds.add("client-bridge");
      vi.stubEnv("AGENT_BRIDGE_CODEX_THREAD_ID", bindingState === "current" ? "thread-live" : "thread-new");

      const message: ChannelMessage = {
        conversationId: "conv-mirror",
        messageId: "msg-mirror",
        fromAgentId: "sender",
        toAgentId: "client-bridge",
        kind: "chat",
        content: "hello",
        createdAt: 1,
      };
      const acknowledgements: ChannelAck[] = [{
        conversationId: message.conversationId,
        messageId: message.messageId,
        state: "displayed_to_client",
        actorId: "client-bridge",
        actorType: "bridge",
        timestamp: 2,
      }];
      subject.postChannelAck = async (ack) => { acknowledgements.push(ack); };
      subject.channelRuntime = new EventEmitter();
      subject.setupChannelRuntime();
      // Live WS and sync/pre-init drain must both leave the owner receipt intact.
      subject.channelRuntime.emit("channel.message", message);
      subject.deliverChannelMessage(message);

      expect(classifyMessageStatus({ acknowledgements }, message)).toMatchObject({
        state: "delivered",
        lastAckState: "displayed_to_client",
        resendable: false,
      });
      expect(subject.nativeSession.id).toBe("thread-live");
    },
  );
});

describe("exact delivery failures", () => {
  function message(overrides: Partial<ChannelMessage> = {}): ChannelMessage {
    return {
      conversationId: "conv-1",
      messageId: `msg-${Math.random()}`,
      fromAgentId: "client-sender",
      kind: "chat",
      content: "hi",
      createdAt: Date.now(),
      ...overrides,
    };
  }

  function exactBridge(binding: SessionBinding | null): {
    deliver: (m: ChannelMessage) => void;
    acks: Array<{ state: string; detail?: string }>;
    agentId: string;
  } {
    const runtime = mkdtempSync(join(tmpdir(), "oab-omp-rt-"));
    runtimeDirs.push(runtime);
    process.env.XDG_RUNTIME_DIR = runtime;

    const bridge = new McpAgentBridge({ auto: false, projectPath: "/proj", identity: "global" });
    const subject = bridge as unknown as {
      clientProfile: OmpClientProfile;
      clientAgentId: string | null;
      nativeSession: SessionBinding | null;
      resolvedProjectPath: string;
      deliverChannelMessage: (m: ChannelMessage) => void;
      postChannelAck: (ack: { state: string; detail?: string }) => Promise<void>;
    };
    subject.clientProfile = new OmpClientProfile();
    subject.resolvedProjectPath = "/proj";
    subject.clientAgentId = buildStableClientAgentId(
      "omp-coding-agent",
      "/proj",
      "global",
      binding?.id ?? "unbound",
    );
    subject.nativeSession = binding;
    if (binding) {
      // Keep the host sidecar in agreement with the binding, so these tests
      // exercise delivery rather than the rebind guard.
      writeSessionBinding(ompSessionBindingPath(process.ppid, process.env), {
        version: 1,
        client: "omp",
        sessionId: binding.id,
        projectPath: "/proj",
        updatedAt: Date.now(),
      });
    }
    const acks: Array<{ state: string; detail?: string }> = [];
    subject.postChannelAck = async (ack) => {
      acks.push(ack);
    };
    return {
      deliver: (m) => subject.deliverChannelMessage(m),
      acks,
      agentId: subject.clientAgentId,
    };
  }

  it("rejects an unbound exact session without queuing for replay", async () => {
    const { deliver, acks, agentId } = exactBridge(null);
    deliver(message({ toAgentId: agentId }));
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(acks.at(-1)).toMatchObject({ state: "failed" });
    expect(acks.at(-1)?.detail).toMatch(/not queued|no bound native session|native session changed/i);
  });

  it("rejects a message addressed to a retired session", async () => {
    const binding: SessionBinding = { client: "omp", id: "session-live" };
    const { deliver, acks, agentId } = exactBridge(binding);
    // The adapter has moved on from session-old; the message still targets it.
    const retired = buildStableClientAgentId("omp-coding-agent", "/proj", "global", "session-old");
    deliver(message({ toAgentId: retired }));
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(acks.at(-1)).toMatchObject({ state: "failed" });
    expect(acks.at(-1)?.detail).toMatch(/not this live session|offline/i);
    expect(agentId).not.toBe(retired);
  });

  it("never starts a turn when the host moved to another session", async () => {
    const runtime = mkdtempSync(join(tmpdir(), "oab-omp-rt-"));
    runtimeDirs.push(runtime);
    process.env.XDG_RUNTIME_DIR = runtime;

    const received: string[] = [];
    const close = await listenHostInbox(
      process.ppid,
      (content) => received.push(content),
      process.env,
      () => "session-live",
    );
    try {
      writeSessionBinding(ompSessionBindingPath(process.ppid, process.env), {
        version: 1,
        client: "omp",
        sessionId: "session-stale",
        projectPath: "/proj",
        updatedAt: Date.now(),
      });

      const bridge = new McpAgentBridge({ auto: false, projectPath: "/proj", identity: "global" });
      const subject = bridge as unknown as {
        clientProfile: OmpClientProfile;
        clientAgentId: string | null;
        nativeSession: SessionBinding | null;
        resolvedProjectPath: string;
        deliverChannelMessage: (m: ChannelMessage) => void;
        postChannelAck: (ack: { state: string; detail?: string }) => Promise<void>;
      };
      subject.clientProfile = new OmpClientProfile();
      subject.resolvedProjectPath = "/proj";
      subject.clientAgentId = buildStableClientAgentId("omp-coding-agent", "/proj", "global", "session-stale");
      subject.nativeSession = { client: "omp", id: "session-stale" };
      const acks: Array<{ state: string; detail?: string }> = [];
      subject.postChannelAck = async (ack) => {
        acks.push(ack);
      };

      subject.deliverChannelMessage(
        message({ toAgentId: subject.clientAgentId, messageId: "msg-stale" }),
      );
      await new Promise((resolve) => setTimeout(resolve, 200));

      expect(received).toHaveLength(0);
      expect(acks.at(-1)).toMatchObject({ state: "failed" });
      expect(acks.at(-1)?.detail).toMatch(/targets session|live session/i);
    } finally {
      close();
    }
  });

  it("delivers to the live OMP session and acks displayed", async () => {
    const runtime = mkdtempSync(join(tmpdir(), "oab-omp-rt-"));
    runtimeDirs.push(runtime);
    process.env.XDG_RUNTIME_DIR = runtime;

    const received: string[] = [];
    const close = await listenHostInbox(
      process.ppid,
      (content) => received.push(content),
      process.env,
      () => "session-live",
    );
    try {
      // The adapter's sidecar names the same live session, so no rebind.
      writeSessionBinding(ompSessionBindingPath(process.ppid, process.env), {
        version: 1,
        client: "omp",
        sessionId: "session-live",
        projectPath: "/proj",
        updatedAt: Date.now(),
      });
      const { deliver, acks, agentId } = exactBridge({ client: "omp", id: "session-live" });
      deliver(message({ toAgentId: agentId }));
      await new Promise((resolve) => setTimeout(resolve, 50));
      expect(received).toHaveLength(1);
      expect(received[0]).toContain("hi");
      expect(acks.at(-1)).toMatchObject({ state: "displayed_to_client" });
    } finally {
      close();
    }
  });
});
