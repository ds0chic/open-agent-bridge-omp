import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { WebSocket } from "ws";
import { DELIVERY_UNKNOWN, PRE_NATIVE_FAILURE } from "../client/delivery-status.js";
import { RegistryServer } from "../registry/server.js";
import type { AgentCard } from "../types/a2a.js";
import type { MessageStatusView } from "../client/message-status.js";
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

async function setup(): Promise<{ base: string; send: () => Promise<ChannelMessage>; ack: (m: ChannelMessage, state: string, detail?: string) => Promise<void> }> {
  const dir = mkdtempSync(join(tmpdir(), "oab-status-"));
  cleanups.push(() => rmSync(dir, { recursive: true, force: true }));
  const server = new RegistryServer(0, join(dir, "registry.sqlite"));
  cleanups.push(() => server.stop());
  await server.start();
  const port = (server as unknown as { httpServer: { address(): { port: number } } }).httpServer.address().port;
  const base = `http://localhost:${port}`;
  const registration = (agentId: string, sessionId: string, identity: string): AgentRegistration => ({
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
    identity,
    clientInfo: { clientName: "claude-code", clientVersion: "2.1.319" },
    session: { client: "claude", id: sessionId },
  });
  for (const [id, session, identity] of [
    ["client-target", "sess-1", "global"],
    ["client-other", "sess-2", "ticket-other"],
  ]) {
    await fetch(`${base}/agents`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(registration(id, session, identity)),
    });
  }
  const ws = new WebSocket(`ws://localhost:${port}/ws`);
  cleanups.push(() => ws.terminate());
  await new Promise<void>((resolve, reject) => {
    ws.on("open", () => ws.send(JSON.stringify({ type: "identify", agentId: "client-target" })));
    ws.on("message", (raw) => {
      if ((JSON.parse(String(raw)) as { type?: string }).type === "identified") resolve();
    });
    ws.on("error", reject);
  });
  const send = async () => {
    const res = await fetch(`${base}/channel/messages`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        fromAgentId: "client-sender",
        toAgentId: "client-target",
        kind: "chat",
        content: "hello",
        meta: { targetSessionId: "sess-1" },
      }),
    });
    expect(res.status).toBe(201);
    return (await res.json()) as ChannelMessage;
  };
  const ack = async (message: ChannelMessage, state: string, detail?: string) => {
    await fetch(`${base}/channel/acks`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        conversationId: message.conversationId,
        messageId: message.messageId,
        state,
        actorId: "bridge",
        actorType: "bridge",
        attemptCount: message.attemptCount ?? 1,
        ...(detail ? { detail } : {}),
      }),
    });
  };
  return { base, send, ack };
}

async function status(base: string, message: ChannelMessage): Promise<Response> {
  return fetch(
    `${base}/channel/messages/${encodeURIComponent(message.conversationId)}/${encodeURIComponent(message.messageId)}/status`,
  );
}

describe("GET /channel/messages/:cid/:mid/status", () => {
  it("returns the shared delivered/failed/unknown view and never duplicates", async () => {
    const s = await setup();
    const message = await s.send();

    const unknown = (await (await status(s.base, message)).json()) as MessageStatusView;
    expect(unknown).toMatchObject({ state: "unknown", resendable: false, targetLive: true });
    expect(unknown.resendBlockReason).toMatch(/UNKNOWN/i);

    await s.ack(message, "failed", `${PRE_NATIVE_FAILURE} rejected before native`);
    const failed = (await (await status(s.base, message)).json()) as MessageStatusView;
    expect(failed).toMatchObject({ state: "failed", resendable: true, targetLive: true });
    expect(failed).not.toHaveProperty("resendBlockReason");

    await s.ack(message, "displayed_to_client", "accepted");
    const delivered = (await (await status(s.base, message)).json()) as MessageStatusView;
    expect(delivered).toMatchObject({ state: "delivered", resendable: false, deliveredEarlier: true });
  });

  it("marks submitted-loss as unknown even though the ack is failed", async () => {
    const s = await setup();
    const message = await s.send();
    await s.ack(message, "failed", `${DELIVERY_UNKNOWN} response lost`);
    const view = (await (await status(s.base, message)).json()) as MessageStatusView;
    expect(view).toMatchObject({ state: "unknown", resendable: false });
  });

  it("404s for an unknown message and filters GET /agents by identity", async () => {
    const s = await setup();
    const missing = await fetch(`${s.base}/channel/messages/conv/nope/status`);
    expect(missing.status).toBe(404);

    const all = (await (await fetch(`${s.base}/agents`)).json()) as Array<{ agentId: string }>;
    expect(all.map((a) => a.agentId).sort()).toEqual(["client-other", "client-target"]);
    const filtered = (await (await fetch(`${s.base}/agents?identity=ticket-other`)).json()) as Array<{ agentId: string }>;
    expect(filtered.map((a) => a.agentId)).toEqual(["client-other"]);
  });
});
