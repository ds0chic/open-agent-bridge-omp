import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { WebSocket } from "ws";
import { PRE_NATIVE_FAILURE } from "../client/delivery-status.js";
import { RegistryServer } from "../registry/server.js";
import type { AgentCard } from "../types/a2a.js";
import type { ChannelConversationSnapshot, ChannelMessage } from "../types/messages.js";
import { reserveTcpPort } from "./helpers/mcp-test-harness.js";

/**
 * R-ACK-ATTEMPT (D-03): the registry sweeper's terminal `failed` ack must be
 * bound to the expired message's CURRENT attemptCount. A failure stamped as
 * attempt 1 must not poison a retried attempt 2, and a sweep after the retry
 * must be visible to that attempt instead of being filed under attempt 1.
 *
 * Delivered/answered messages must still be skipped by the sweeper.
 */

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

const JSON_HEADERS = { "content-type": "application/json" };
const cleanups: Array<() => Promise<void> | void> = [];

afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

async function setup(): Promise<{ base: string; server: RegistryServer }> {
  const dir = mkdtempSync(join(tmpdir(), "oab-ack-attempt-"));
  cleanups.push(() => rmSync(dir, { recursive: true, force: true }));
  const port = await reserveTcpPort();
  const server = new RegistryServer(port, join(dir, "registry.sqlite"));
  cleanups.push(() => server.stop());
  await server.start();
  const base = `http://localhost:${port}`;

  await fetch(`${base}/agents`, {
    method: "POST",
    headers: JSON_HEADERS,
    body: JSON.stringify({
      agentId: "client-target",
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
      session: { client: "claude", id: "sess-1" },
    }),
  });

  const ws = new WebSocket(`ws://localhost:${port}/ws`);
  cleanups.push(() => ws.terminate());
  const identified = Promise.withResolvers<void>();
  ws.on("open", () => ws.send(JSON.stringify({ type: "identify", agentId: "client-target" })));
  ws.on("message", (raw) => {
    if ((JSON.parse(String(raw)) as { type?: string }).type === "identified") identified.resolve();
  });
  ws.on("error", identified.reject);
  await identified.promise;

  return { base, server };
}

async function send(base: string, content = "synthetic expired probe"): Promise<ChannelMessage> {
  const response = await fetch(`${base}/channel/messages`, {
    method: "POST",
    headers: JSON_HEADERS,
    body: JSON.stringify({
      fromAgentId: "client-sender",
      toAgentId: "client-target",
      kind: "chat",
      content,
      expectsResponse: true,
      expiresAt: Date.now() - 1_000,
      meta: { targetSessionId: "sess-1" },
    }),
  });
  expect(response.status).toBe(201);
  return (await response.json()) as ChannelMessage;
}

async function ack(
  base: string,
  message: ChannelMessage,
  state: string,
  attemptCount: number,
  detail?: string,
): Promise<void> {
  const response = await fetch(`${base}/channel/acks`, {
    method: "POST",
    headers: JSON_HEADERS,
    body: JSON.stringify({
      conversationId: message.conversationId,
      messageId: message.messageId,
      state,
      actorId: "bridge",
      actorType: "bridge",
      attemptCount,
      ...(detail ? { detail } : {}),
    }),
  });
  expect(response.status).toBe(201);
}

async function status(base: string, message: ChannelMessage) {
  const response = await fetch(
    `${base}/channel/messages/${encodeURIComponent(message.conversationId)}/${encodeURIComponent(message.messageId)}/status`,
  );
  expect(response.status).toBe(200);
  return (await response.json()) as { state: string; attemptCount: number };
}

async function snapshot(base: string, message: ChannelMessage): Promise<ChannelConversationSnapshot> {
  const response = await fetch(
    `${base}/channel/conversations/${encodeURIComponent(message.conversationId)}`,
  );
  expect(response.status).toBe(200);
  return (await response.json()) as ChannelConversationSnapshot;
}

describe("ack sweeper attempt binding", () => {
  it("binds the sweep failure to the current attempt and ignores the stale one", async () => {
    const { base, server } = await setup();
    const message = await send(base);

    await ack(base, message, "failed", 1, `${PRE_NATIVE_FAILURE} stale first attempt`);
    expect(await status(base, message)).toMatchObject({ state: "failed", attemptCount: 1 });

    const retry = await fetch(
      `${base}/channel/messages/${encodeURIComponent(message.conversationId)}/${encodeURIComponent(message.messageId)}/retry`,
      { method: "POST" },
    );
    expect(retry.status).toBe(200);
    const retried = (await retry.json()) as ChannelMessage;
    expect(retried.attemptCount).toBe(2);

    // The attempt-1 failure must not describe the retried attempt.
    expect(await status(base, message)).toMatchObject({ state: "unknown", attemptCount: 2 });

    const sweeper = server as unknown as { sweepExpiredAcks(): void };
    sweeper.sweepExpiredAcks();

    // The sweep must fail the CURRENT attempt, not file its ack under attempt 1.
    expect(await status(base, message)).toMatchObject({ state: "failed", attemptCount: 2 });
    const swept = (await snapshot(base, message)).acknowledgements.filter(
      (candidate) => candidate.messageId === message.messageId && candidate.state === "failed",
    );
    expect(swept.at(-1)?.attemptCount).toBe(2);
  }, 30_000);

  it("still leaves answered messages untouched", async () => {
    const { base, server } = await setup();
    const message = await send(base, "synthetic answered probe");
    await ack(base, message, "answered", 1);

    const sweeper = server as unknown as { sweepExpiredAcks(): void };
    sweeper.sweepExpiredAcks();

    expect(await status(base, message)).toMatchObject({ state: "delivered", attemptCount: 1 });
    const swept = (await snapshot(base, message)).acknowledgements.filter(
      (candidate) => candidate.messageId === message.messageId && candidate.state === "failed",
    );
    expect(swept).toHaveLength(0);
  }, 30_000);
});
