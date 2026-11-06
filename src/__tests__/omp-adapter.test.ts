import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { DefaultClientProfileResolver } from "../client/client-profile-resolver.js";
import { OmpClientProfile } from "../client/profiles/omp-client-profile.js";
import { deliverViaClaudeInboxSocket } from "../client/claude-inbox-socket.js";
import { hostInboxSocketPath, listenHostInbox, parentHostInboxSocket } from "../client/host-inbox-socket.js";
import { getPeerType, getPeerTypeLabel } from "../mcp/adapter.js";
import { ompAgentDir, ompExtensionPath, ompMcpConfigPath } from "../cli/lib/omp-config.js";
import type { ChannelMessage, RegistryEntry } from "../types/messages.js";

/**
 * OMP's MCP client identifies itself as `omp-coding-agent` (verified against
 * OMP's initialize handshake). These tests pin the wiring that makes that name
 * reach the adapter as an in-host client with its own profile, and the socket
 * path rules OMP shares with the adapter.
 */

const SELF = "client-omp-coding-agent-abc";

function clientEntry(clientName: string): RegistryEntry {
  return {
    agentId: SELF,
    name: "proj",
    url: "",
    wsUrl: "",
    port: 0,
    projectPath: "/tmp/proj",
    projectName: "proj",
    projectType: "unknown",
    card: {
      name: "proj",
      description: "",
      url: "",
      version: "1.0.0",
      protocolVersion: "0.3.0",
      capabilities: { streaming: false, pushNotifications: false, stateTransitionHistory: false },
      defaultInputModes: ["text"],
      defaultOutputModes: ["text"],
      skills: [],
    },
    registeredAt: 0,
    lastHeartbeat: 0,
    healthy: true,
    entryType: "client",
    clientInfo: { clientName, clientVersion: "1.0.0" },
  } as RegistryEntry;
}

function message(overrides: Partial<ChannelMessage> = {}): ChannelMessage {
  return {
    conversationId: "c1",
    messageId: "m1",
    fromAgentId: "client-other",
    kind: "chat",
    content: "hi",
    createdAt: 0,
    ...overrides,
  };
}

describe("OMP client profile", () => {
  it("resolves OMP's MCP client name to its own profile", () => {
    const resolver = new DefaultClientProfileResolver();
    expect(resolver.resolve({ clientName: "omp-coding-agent" }).id).toBe("omp");
    expect(resolver.resolve({ clientName: "omp" }).id).toBe("omp");
    // pi keeps its own profile; OMP must not shadow it.
    expect(resolver.resolve({ clientName: "pi" }).id).toBe("pi");
  });

  it("is an in-host (push) profile with the identity hard wall", () => {
    const profile = new OmpClientProfile();
    expect(profile.deliveryMode).toBe("push");
    expect(profile.acceptsChannelMessage(message({ identity: "ticket-1" }), SELF, { selfIdentity: "ticket-1" })).toBe(
      true,
    );
    expect(profile.acceptsChannelMessage(message({ identity: "ticket-2" }), SELF, { selfIdentity: "ticket-1" })).toBe(
      false,
    );
    expect(profile.acceptsChannelMessage(message({ toAgentId: "client-someone-else" }), SELF)).toBe(false);
  });

  it("maps a channel message to the MCP notification envelope", () => {
    const envelope = new OmpClientProfile().mapChannelMessage(message({ identity: "global" }));
    expect(envelope?.params.data).toMatchObject({
      content: "hi",
      meta: { from_agent: "client-other", conversation_id: "c1", message_id: "m1" },
    });
  });
});

describe("OMP peer type", () => {
  it("labels an OMP session as OMP instead of unknown", () => {
    const entry = clientEntry("omp-coding-agent");
    expect(getPeerType(entry)).toBe("omp-code");
    expect(getPeerTypeLabel(entry)).toBe("OMP");
    // An unrelated client still falls through.
    expect(getPeerType(clientEntry("something-else"))).toBe("unknown");
  });
});

describe("OMP config paths", () => {
  const saved = { ...process.env };
  afterEach(() => {
    for (const key of ["PI_CODING_AGENT_DIR", "PI_CONFIG_DIR", "OMP_PROFILE", "PI_PROFILE"]) {
      if (saved[key] === undefined) delete process.env[key];
      else process.env[key] = saved[key];
    }
  });

  it("installs to the project scope when a project is given", () => {
    const project = join(tmpdir(), "oab-omp-proj");
    expect(ompExtensionPath(project)).toBe(join(project, ".omp", "extensions", "open-agent-bridge.ts"));
    expect(ompMcpConfigPath(project)).toBe(join(project, ".omp", "mcp.json"));
  });

  it("follows PI_CODING_AGENT_DIR, the named-profile dir and PI_CONFIG_DIR", () => {
    const env = { PI_CODING_AGENT_DIR: join(tmpdir(), "agent-dir") } as NodeJS.ProcessEnv;
    expect(ompAgentDir(env)).toBe(join(tmpdir(), "agent-dir"));

    const profiled = { PI_CONFIG_DIR: join(tmpdir(), "cfg"), OMP_PROFILE: "dev" } as NodeJS.ProcessEnv;
    expect(ompAgentDir(profiled)).toBe(join(tmpdir(), "cfg", "profiles", "dev", "agent"));
  });
});

describe("OMP host inbox", () => {
  let close: (() => void) | null = null;
  const runtime = mkdtempSync(join(tmpdir(), "oab-omp-rt-"));
  const env: NodeJS.ProcessEnv = { XDG_RUNTIME_DIR: runtime };

  afterEach(() => {
    close?.();
    close = null;
    rmSync(runtime, { recursive: true, force: true });
  });

  it("uses a named pipe on Windows and a Unix socket elsewhere", () => {
    expect(hostInboxSocketPath(4242, env)).toBe(
      process.platform === "win32"
        ? "\\\\.\\pipe\\open-agent-bridge-inbox-4242"
        : join(runtime, "open-agent-bridge", "inbox-4242.sock"),
    );
  });

  it("delivers a channel message written by the adapter to the OMP process", async () => {
    const received: string[] = [];
    let signal = () => {};
    const delivered = new Promise<void>((resolve) => {
      signal = resolve;
    });
    close = await listenHostInbox(process.ppid, (c) => {
      received.push(c);
      signal();
    }, env);
    expect(parentHostInboxSocket(env)).toBe(hostInboxSocketPath(process.ppid, env));
    const ok = await deliverViaClaudeInboxSocket("hello omp", {
      socketPath: hostInboxSocketPath(process.ppid, env),
      id: "m1",
    });
    expect(ok).toBe(true);
    await delivered;
    expect(received).toEqual(["hello omp"]);
  });
});
