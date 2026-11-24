import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { McpAgentBridge } from "../mcp/adapter.js";
import { RegistryServer } from "../registry/server.js";
import type { ChannelConversationSnapshot } from "../types/messages.js";
import { createMcpTestHarness, reserveTcpPort } from "./helpers/mcp-test-harness.js";

/**
 * R-STATUS (L-1): `message_status` with only a messageId must reach a message
 * whose conversation is older than the latest 200 conversations. The old
 * implementation scanned `listChannelConversations().slice(0, 200)`, so any
 * older thread reported "not found".
 *
 * The frozen contract is:
 *   RegistryClient.getChannelMessage(messageId) -> snapshot | null
 *   GET /channel/messages/:messageId -> containing unsuppressed snapshot, 404 -> null
 *
 * The adapter must also keep its identity scope: a message from another
 * namespace is not this session's message.
 */

const JSON_HEADERS = { "content-type": "application/json" };
const cleanups: Array<() => Promise<void> | void> = [];

afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

async function postMessage(
  base: string,
  input: { conversationId: string; messageId: string; createdAt: number; identity: string },
): Promise<void> {
  const response = await fetch(`${base}/channel/messages`, {
    method: "POST",
    headers: JSON_HEADERS,
    body: JSON.stringify({
      conversationId: input.conversationId,
      messageId: input.messageId,
      fromAgentId: "client-sender",
      kind: "chat",
      content: `synthetic ${input.messageId}`,
      createdAt: input.createdAt,
      identity: input.identity,
    }),
  });
  expect(response.status).toBe(201);
}

async function setup(): Promise<{ base: string }> {
  const dir = mkdtempSync(join(tmpdir(), "oab-status-old-"));
  cleanups.push(() => rmSync(dir, { recursive: true, force: true }));
  const port = await reserveTcpPort();
  const server = new RegistryServer(port, join(dir, "registry.sqlite"));
  cleanups.push(() => server.stop());
  await server.start();
  const base = `http://localhost:${port}`;

  // Target and a foreign-identity message are the OLDEST conversations.
  await postMessage(base, {
    conversationId: "conv-old",
    messageId: "msg-old",
    createdAt: 1,
    identity: "global",
  });
  await postMessage(base, {
    conversationId: "conv-other",
    messageId: "msg-other",
    createdAt: 2,
    identity: "tenant-other",
  });
  for (let i = 0; i < 205; i++) {
    await postMessage(base, {
      conversationId: `conv-new-${i}`,
      messageId: `msg-new-${i}`,
      createdAt: 1_000 + i,
      identity: "global",
    });
  }
  return { base };
}

describe("message_status id-only lookup beyond the latest 200 conversations", () => {
  it("registry id route returns the containing snapshot and hides suppressed threads", async () => {
    const { base } = await setup();

    const direct = await fetch(`${base}/channel/messages/msg-old`);
    expect(direct.status).toBe(200);
    const snapshot = (await direct.json()) as ChannelConversationSnapshot;
    expect(snapshot.conversationId).toBe("conv-old");
    expect(snapshot.messages.map((message) => message.messageId)).toContain("msg-old");

    expect((await fetch(`${base}/channel/messages/msg-missing`)).status).toBe(404);

    expect(
      (await fetch(`${base}/channel/conversations/conv-old/suppress`, { method: "POST" })).status,
    ).toBe(200);
    expect((await fetch(`${base}/channel/messages/msg-old`)).status).toBe(404);
  }, 30_000);

  it("message_status finds an older message and keeps identity scope", async () => {
    const { base } = await setup();
    const bridge = new McpAgentBridge({
      registryUrl: base,
      auto: false,
      projectPath: "/proj",
      identity: "global",
    });
    const harness = await createMcpTestHarness(bridge);
    cleanups.push(() => harness.close());

    const old = await harness.callTool("message_status", { messageId: "msg-old" });
    expect(old.isError).not.toBe(true);
    expect(JSON.parse(String(harness.textOf(old)))).toMatchObject({
      conversationId: "conv-old",
      messageId: "msg-old",
      state: "unknown",
      attemptCount: 1,
    });

    // Explicit conversationId keeps working.
    const explicit = await harness.callTool("message_status", {
      messageId: "msg-old",
      conversationId: "conv-old",
    });
    expect(explicit.isError).not.toBe(true);

    // The same id in another namespace is not visible to this session.
    const other = await harness.callTool("message_status", { messageId: "msg-other" });
    expect(other.isError).toBe(true);
  }, 30_000);
});
