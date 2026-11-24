import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { WebSocket } from "ws";
import { DELIVERY_UNKNOWN, PRE_NATIVE_FAILURE, POST_ACCEPT_FAILURE } from "../client/delivery-status.js";
import { RegistryServer } from "../registry/server.js";
import type { AgentCard } from "../types/a2a.js";
import type { AgentRegistration, ChannelMessage } from "../types/messages.js";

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

async function setup(): Promise<{
  base: string;
  server: RegistryServer;
  identify: (agentId: string) => Promise<WebSocket>;
  register: (agentId: string, sessionId: string) => Promise<void>;
  send: (toAgentId: string, meta?: Record<string, unknown>) => Promise<ChannelMessage>;
  ack: (message: ChannelMessage, state: string) => Promise<void>;
}> {
  const dir = mkdtempSync(join(tmpdir(), "oab-retry-"));
  cleanups.push(() => rmSync(dir, { recursive: true, force: true }));
  const server = new RegistryServer(0, join(dir, "registry.sqlite"));
  cleanups.push(() => server.stop());
  await server.start();
  const port = (server as unknown as { httpServer: { address(): { port: number } } }).httpServer.address().port;
  const base = `http://localhost:${port}`;
  const wsUrl = `ws://localhost:${port}/ws`;
  const sockets: WebSocket[] = [];
  cleanups.push(() => {
    for (const ws of sockets) ws.terminate();
  });

  const register = async (agentId: string, sessionId: string) => {
    const registration: AgentRegistration = {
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
    const res = await fetch(`${base}/agents`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(registration),
    });
    expect(res.status).toBe(201);
  };

  const identify = (agentId: string) =>
    new Promise<WebSocket>((resolve, reject) => {
      const ws = new WebSocket(wsUrl);
      sockets.push(ws);
      const timer = setTimeout(() => reject(new Error("identify timeout")), 3_000);
      ws.on("open", () => ws.send(JSON.stringify({ type: "identify", agentId })));
      ws.on("message", (raw) => {
        if ((JSON.parse(String(raw)) as { type?: string }).type === "identified") {
          clearTimeout(timer);
          resolve(ws);
        }
      });
      ws.on("error", reject);
    });

  const send = async (toAgentId: string, meta?: Record<string, unknown>) => {
    const res = await fetch(`${base}/channel/messages`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        fromAgentId: "client-sender",
        toAgentId,
        kind: "chat",
        content: "hello",
        ...(meta ? { meta } : {}),
      }),
    });
    expect(res.status).toBe(201);
    return (await res.json()) as ChannelMessage;
  };

  const ack = async (message: ChannelMessage, state: string) => {
    await fetch(`${base}/channel/acks`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        conversationId: message.conversationId,
        messageId: message.messageId,
        state,
        actorId: "bridge",
        actorType: "bridge",
        detail:
          state === "failed"
            ? `${PRE_NATIVE_FAILURE} test pre-native failure`
            : `test ${state}`,
      }),
    });
  };

  return { base, server, identify, register, send, ack };
}

function retry(base: string, message: ChannelMessage): Promise<Response> {
  return fetch(
    `${base}/channel/messages/${encodeURIComponent(message.conversationId)}/${encodeURIComponent(message.messageId)}/retry`,
    { method: "POST" },
  );
}

describe("manual resend of an exact-session message", () => {
  it("resends an explicitly failed message to the same live session", async () => {
    const s = await setup();
    await s.register("client-target", "sess-1");
    await s.identify("client-target");
    const message = await s.send("client-target", { targetSessionId: "sess-1" });
    await s.ack(message, "failed");

    const res = await retry(s.base, message);
    expect(res.status).toBe(200);
    const retried = (await res.json()) as ChannelMessage;
    expect(retried.attemptCount).toBe(2);
  });

  it("refuses unknown or post-accept failures", async () => {
    const s = await setup();
    await s.register("client-target", "sess-1");
    await s.identify("client-target");
    const unknown = await s.send("client-target", { targetSessionId: "sess-1" });
    const unknownRes = await retry(s.base, unknown);
    expect(unknownRes.status).toBe(409);
    expect(((await unknownRes.json()) as { error: string }).error).toMatch(/UNKNOWN|no explicit pre-delivery/i);

    await s.ack(unknown, "delivered_to_bridge");
    const bridgeOnly = await retry(s.base, unknown);
    expect(bridgeOnly.status).toBe(409);
    expect(((await bridgeOnly.json()) as { error: string }).error).toMatch(/UNKNOWN|no explicit pre-delivery/i);

    // A turn that was accepted and failed upstream is not safe to re-inject.
    const post = await s.send("client-target", { targetSessionId: "sess-1" });
    await fetch(`${s.base}/channel/acks`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        conversationId: post.conversationId,
        messageId: post.messageId,
        state: "failed",
        actorId: "bridge",
        actorType: "bridge",
        detail: `${POST_ACCEPT_FAILURE} turn failed after acceptance`,
      }),
    });
    const postRes = await retry(s.base, post);
    expect(postRes.status).toBe(409);
    expect(((await postRes.json()) as { error: string }).error).toMatch(/after the native session accepted|no explicit pre-delivery/i);

    const unknownAfterSubmit = await s.send("client-target", { targetSessionId: "sess-1" });
    await fetch(`${s.base}/channel/acks`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        conversationId: unknownAfterSubmit.conversationId,
        messageId: unknownAfterSubmit.messageId,
        state: "failed",
        actorId: "bridge",
        actorType: "bridge",
        detail: `${DELIVERY_UNKNOWN} response lost after submit`,
      }),
    });
    const unknownRes2 = await retry(s.base, unknownAfterSubmit);
    expect(unknownRes2.status).toBe(409);
    expect(((await unknownRes2.json()) as { error: string }).error).toMatch(/UNKNOWN/i);
  });

  it("refuses to duplicate a confirmed delivery", async () => {
    const s = await setup();
    await s.register("client-target", "sess-1");
    await s.identify("client-target");
    const message = await s.send("client-target", { targetSessionId: "sess-1" });
    await s.ack(message, "displayed_to_client");

    const res = await retry(s.base, message);
    expect(res.status).toBe(409);
    expect(((await res.json()) as { error: string }).error).toMatch(/already delivered/i);
  });

  it("refuses when the original native session changed", async () => {
    const s = await setup();
    await s.register("client-target", "sess-1");
    await s.identify("client-target");
    const message = await s.send("client-target", { targetSessionId: "sess-1" });
    await s.ack(message, "failed");

    const store = (s.server as unknown as {
      store: { get(id: string): AgentRegistration & { lastHeartbeat: number; healthy: boolean } | undefined; register(r: unknown): unknown };
    }).store;
    const entry = store.get("client-target");
    if (!entry) throw new Error("target registration missing");
    store.register({ ...entry, session: { client: "claude", id: "sess-2" } });

    const res = await retry(s.base, message);
    expect(res.status).toBe(409);
    expect(((await res.json()) as { error: string }).error).toMatch(/not live|different session/i);
  });

  it("refuses an offline or unconnected original target", async () => {
    const s = await setup();
    await s.register("client-target", "sess-1");
    const ws = await s.identify("client-target");
    const message = await s.send("client-target", { targetSessionId: "sess-1" });
    await s.ack(message, "failed");

    const server = s.server as unknown as { agentWsMap: Map<string, unknown> };
    server.agentWsMap.delete("client-target");
    const unconnected = await retry(s.base, message);
    expect(unconnected.status).toBe(409);
    expect(((await unconnected.json()) as { error: string }).error).toMatch(/not connected/i);

    server.agentWsMap.set("client-target", ws);
    (s.server as unknown as { store: { markUnhealthy(id: string): void } }).store.markUnhealthy("client-target");
    const offline = await retry(s.base, message);
    expect(offline.status).toBe(409);
    expect(((await offline.json()) as { error: string }).error).toMatch(/offline/i);
  });
});
