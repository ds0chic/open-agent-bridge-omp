import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import type { ConversationService } from "../client/conversation-service.js";
import { OmpClientProfile } from "../client/profiles/omp-client-profile.js";
import { McpAgentBridge } from "../mcp/adapter.js";
import { RegistryServer } from "../registry/server.js";
import type { AgentCard } from "../types/a2a.js";
import { createMcpTestHarness, reserveTcpPort } from "./helpers/mcp-test-harness.js";

/**
 * R-CLEAR (L-A): `channel_clear` may drop the local conversation and count it
 * as cleared only after the authoritative registry suppression succeeds.
 *
 * A failed suppression must keep the local conversation (so a retry can
 * recover) and report the failed id/error instead of silently claiming success.
 * Pending threads stay protected from bulk clear.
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
const SELF = "client-self";
const cleanups: Array<() => Promise<void> | void> = [];

afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

async function send(
  base: string,
  input: { conversationId: string; messageId: string; fromAgentId: string },
): Promise<void> {
  const response = await fetch(`${base}/channel/messages`, {
    method: "POST",
    headers: JSON_HEADERS,
    body: JSON.stringify({
      ...input,
      toAgentId: SELF,
      kind: "chat",
      content: `synthetic ${input.messageId}`,
      expectsResponse: true,
      expiresAt: Date.now() + 3_600_000,
      identity: "global",
    }),
  });
  expect(response.status).toBe(201);
}

describe("channel_clear suppression failure", () => {
  it("keeps local state on registry failure and clears it after the retry succeeds", async () => {
    const dir = mkdtempSync(join(tmpdir(), "oab-clear-fail-"));
    cleanups.push(() => rmSync(dir, { recursive: true, force: true }));
    const port = await reserveTcpPort();
    const server = new RegistryServer(port, join(dir, "registry.sqlite"));
    cleanups.push(() => server.stop());
    await server.start();
    const base = `http://localhost:${port}`;

    // SELF is a plain agent row: this test exercises the clear path, not the
    // exact-session delivery path.
    const registered = await fetch(`${base}/agents`, {
      method: "POST",
      headers: JSON_HEADERS,
      body: JSON.stringify({
        agentId: SELF,
        name: "proj",
        url: "",
        wsUrl: "",
        port: 0,
        projectPath: "/proj",
        projectName: "proj",
        projectType: "node",
        card: CARD,
        registeredAt: Date.now(),
        entryType: "agent",
        identity: "global",
      }),
    });
    expect(registered.status).toBe(201);

    await send(base, {
      conversationId: "conv-answered",
      messageId: "msg-answered",
      fromAgentId: "client-other",
    });
    expect(
      (
        await fetch(`${base}/channel/acks`, {
          method: "POST",
          headers: JSON_HEADERS,
          body: JSON.stringify({
            conversationId: "conv-answered",
            messageId: "msg-answered",
            state: "answered",
            actorId: SELF,
            actorType: "client",
            attemptCount: 1,
          }),
        })
      ).status,
    ).toBe(201);

    await send(base, {
      conversationId: "conv-pending",
      messageId: "msg-pending",
      fromAgentId: "client-other",
    });

    const bridge = new McpAgentBridge({
      registryUrl: base,
      auto: false,
      projectPath: "/proj",
      identity: "global",
    });
    const internals = bridge as unknown as {
      clientAgentId: string | null;
      clientProfile: OmpClientProfile;
      conversationService: ConversationService;
    };
    internals.clientAgentId = SELF;
    internals.clientProfile = new OmpClientProfile();
    const harness = await createMcpTestHarness(bridge);
    cleanups.push(() => harness.close());

    // Named casts for the two private seams: the server's store and the
    // adapter's local conversation store. The HTTP suppress call is real.
    const serverInternals = server as unknown as {
      channelStore: { suppressConversation(conversationId: string): boolean };
    };
    const channelStore = serverInternals.channelStore;
    const originalSuppress = channelStore.suppressConversation.bind(channelStore);
    let suppressCalls = 0;
    channelStore.suppressConversation = (conversationId: string) => {
      suppressCalls++;
      if (suppressCalls === 1) throw new Error("synthetic registry suppress outage");
      return originalSuppress(conversationId);
    };

    const localIds = () =>
      internals.conversationService
        .listRecentSnapshots(1_000)
        .map((snapshot) => snapshot.conversation.conversationId);

    const first = await harness.callTool("channel_clear", { scope: "all" });
    const firstText = String(harness.textOf(first));
    expect(firstText).not.toMatch(/Cleared 1 conversation/);
    expect(firstText).toContain("conv-answered");
    expect(firstText).toMatch(/fail/i);

    const afterFailure = localIds();
    expect(afterFailure).toContain("conv-answered");
    expect(afterFailure).toContain("conv-pending");
    expect((await fetch(`${base}/channel/conversations/conv-answered`)).status).toBe(200);
    expect((await fetch(`${base}/channel/conversations/conv-pending`)).status).toBe(200);

    const second = await harness.callTool("channel_clear", { scope: "all" });
    expect(harness.textOf(second)).toMatch(/Cleared 1 conversation/);

    const afterSuccess = localIds();
    expect(afterSuccess).not.toContain("conv-answered");
    expect(afterSuccess).toContain("conv-pending");
    expect((await fetch(`${base}/channel/conversations/conv-answered`)).status).toBe(404);
    expect((await fetch(`${base}/channel/conversations/conv-pending`)).status).toBe(200);
  }, 30_000);
});
