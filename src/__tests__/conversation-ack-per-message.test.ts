import { describe, expect, it } from "vitest";
import { ConversationService } from "../client/conversation-service.js";
import { ConversationSessionStore } from "../client/conversation-session-store.js";
import type { ChannelClientRuntime } from "../client/channel-client-runtime.js";
import type { ChannelAck, ChannelMessage } from "../types/messages.js";

function message(id: string, overrides: Partial<ChannelMessage> = {}): ChannelMessage {
  return {
    conversationId: "conv-1",
    messageId: id,
    fromAgentId: "sender",
    toAgentId: "target",
    kind: "chat",
    content: "hi",
    createdAt: Date.now(),
    expectsResponse: true,
    ...overrides,
  };
}

function ack(messageId: string, state: ChannelAck["state"], attemptCount?: number): ChannelAck {
  return {
    conversationId: "conv-1",
    messageId,
    state,
    actorId: "bridge",
    actorType: "bridge",
    timestamp: Date.now(),
    ...(attemptCount !== undefined ? { attemptCount } : {}),
  };
}

function serviceFor(store: ConversationSessionStore): ConversationService {
  const runtime = {
    getConversation: (id: string) => store.getConversation(id),
    listConversationMessages: (id: string) => store.listMessages(id),
    listPendingConversationMessages: (id: string) => store.listPendingMessages(id),
  } as unknown as ChannelClientRuntime;
  return new ConversationService(runtime);
}

describe("waitForAcknowledgement is per message/attempt", () => {
  it("does not return another message's displayed ack", async () => {
    const store = new ConversationSessionStore();
    store.trackMessage(message("previous"));
    store.trackAck(ack("previous", "displayed_to_client"));
    store.trackMessage(message("current"));
    const service = serviceFor(store);

    await expect(
      service.waitForAcknowledgement("conv-1", "current", { timeoutMs: 30, pollIntervalMs: 5 }),
    ).resolves.toBeUndefined();
  });

  it("returns the ack for the requested message and ignores an older attempt", async () => {
    const store = new ConversationSessionStore();
    store.trackMessage(message("current", { attemptCount: 1 }));
    store.trackAck(ack("current", "displayed_to_client", 1));
    const service = serviceFor(store);

    await expect(
      service.waitForAcknowledgement("conv-1", "current", { timeoutMs: 30, pollIntervalMs: 5, attemptCount: 2 }),
    ).resolves.toBeUndefined();

    // A manual resend (attempt 2) starts without the attempt-1 ack.
    store.trackMessage(message("current", { attemptCount: 2 }));
    await expect(
      service.waitForAcknowledgement("conv-1", "current", { timeoutMs: 30, pollIntervalMs: 5, attemptCount: 2 }),
    ).resolves.toBeUndefined();

    store.trackAck(ack("current", "failed", 2));
    await expect(
      service.waitForAcknowledgement("conv-1", "current", { timeoutMs: 30, pollIntervalMs: 5, attemptCount: 2 }),
    ).resolves.toBe("failed");
  });
});
