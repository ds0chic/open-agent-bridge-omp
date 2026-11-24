import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { WebSocket } from "ws";
import { RegistryServer } from "../registry/server.js";
import type { ChannelAck, ChannelConversationSnapshot } from "../types/messages.js";
import { reserveTcpPort } from "./helpers/mcp-test-harness.js";

/**
 * R-ACK-IDEMPOTENT (D-09): a terminal ACK POST whose HTTP response was lost is
 * retried by the sender. The registry must persist one semantic ACK for the
 * same (messageId, state, attemptCount, actor) and broadcast it once — not
 * append a duplicate row or re-broadcast on every retry.
 *
 * Distinct states, attempts and actors are different semantics and must each
 * produce their own durable ACK.
 */

const JSON_HEADERS = { "content-type": "application/json" };
const cleanups: Array<() => Promise<void> | void> = [];

afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

async function setup(): Promise<{ base: string; events: ChannelAck[] }> {
  const dir = mkdtempSync(join(tmpdir(), "oab-ack-idem-"));
  cleanups.push(() => rmSync(dir, { recursive: true, force: true }));
  const port = await reserveTcpPort();
  const server = new RegistryServer(port, join(dir, "registry.sqlite"));
  cleanups.push(() => server.stop());
  await server.start();
  const base = `http://localhost:${port}`;

  const sent = await fetch(`${base}/channel/messages`, {
    method: "POST",
    headers: JSON_HEADERS,
    body: JSON.stringify({
      conversationId: "conv-idem",
      messageId: "msg-idem",
      fromAgentId: "client-sender",
      kind: "chat",
      content: "synthetic lost-response probe",
      identity: "global",
    }),
  });
  expect(sent.status).toBe(201);

  const events: ChannelAck[] = [];
  const ws = new WebSocket(`ws://localhost:${port}/ws`);
  cleanups.push(() => ws.terminate());
  const identified = Promise.withResolvers<void>();
  ws.on("message", (raw) => {
    const event = JSON.parse(String(raw)) as { type?: string; data?: ChannelAck };
    if (event.type === "channel.ack" && event.data) events.push(event.data);
    if (event.type === "identified") identified.resolve();
  });
  ws.on("error", identified.reject);
  ws.on("open", () => ws.send(JSON.stringify({ type: "identify", agentId: "observer" })));
  await identified.promise;

  return { base, events };
}

function ackPayload(overrides: Partial<ChannelAck> = {}): Omit<ChannelAck, "timestamp"> {
  return {
    conversationId: "conv-idem",
    messageId: "msg-idem",
    state: "failed",
    actorId: "bridge-a",
    actorType: "bridge",
    attemptCount: 1,
    detail: "lost response retry",
    ...overrides,
  };
}

async function postAck(base: string, payload: Omit<ChannelAck, "timestamp">): Promise<Response> {
  return fetch(`${base}/channel/acks`, {
    method: "POST",
    headers: JSON_HEADERS,
    body: JSON.stringify({ ...payload, timestamp: Date.now() }),
  });
}

async function durableAcks(base: string): Promise<ChannelAck[]> {
  const response = await fetch(`${base}/channel/conversations/conv-idem`);
  expect(response.status).toBe(200);
  const snapshot = (await response.json()) as ChannelConversationSnapshot;
  return snapshot.acknowledgements.filter((ack) => ack.messageId === "msg-idem");
}

function semanticKey(ack: ChannelAck): string {
  return `${ack.state}|${ack.attemptCount ?? 1}|${ack.actorId}|${ack.actorType}`;
}

describe("terminal channel ack idempotency", () => {
  it("persists one durable ACK when the same POST is retried", async () => {
    const { base } = await setup();
    const payload = ackPayload();

    expect([200, 201]).toContain((await postAck(base, payload)).status);
    expect([200, 201]).toContain((await postAck(base, payload)).status);

    const durable = await durableAcks(base);
    expect(durable).toHaveLength(1);
    expect(new Set(durable.map(semanticKey)).size).toBe(1);
  }, 30_000);

  it("broadcasts a retried terminal ACK only once", async () => {
    const { base, events } = await setup();
    const payload = ackPayload();

    expect([200, 201]).toContain((await postAck(base, payload)).status);
    expect([200, 201]).toContain((await postAck(base, payload)).status);

    await expect.poll(
      () => events.filter((event) => event.messageId === "msg-idem").length,
    ).toBe(1);
  }, 30_000);

  it("keeps distinct states, attempts and actors as separate ACKs", async () => {
    const { base, events } = await setup();

    expect([200, 201]).toContain((await postAck(base, ackPayload())).status);
    expect([200, 201]).toContain(
      (await postAck(base, ackPayload({ actorId: "bridge-b" }))).status,
    );
    expect([200, 201]).toContain(
      (await postAck(base, ackPayload({ state: "answered" }))).status,
    );
    expect([200, 201]).toContain(
      (await postAck(base, ackPayload({ attemptCount: 2 }))).status,
    );

    const durable = await durableAcks(base);
    expect(durable).toHaveLength(4);
    expect(new Set(durable.map(semanticKey)).size).toBe(4);

    await expect.poll(
      () => events.filter((event) => event.messageId === "msg-idem").length,
    ).toBe(4);
  }, 30_000);
});
