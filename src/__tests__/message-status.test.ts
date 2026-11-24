import { describe, expect, it } from "vitest";
import { DELIVERY_UNKNOWN, POST_ACCEPT_FAILURE, PRE_NATIVE_FAILURE } from "../client/delivery-status.js";
import { classifyMessageStatus } from "../client/message-status.js";
import { McpAgentBridge } from "../mcp/adapter.js";
import type { ChannelAck, ChannelConversationSnapshot, ChannelMessage } from "../types/messages.js";

function message(overrides: Partial<ChannelMessage> = {}): ChannelMessage {
  return {
    conversationId: "conv-1",
    messageId: "msg-1",
    fromAgentId: "client-sender",
    toAgentId: "client-target",
    kind: "chat",
    content: "hello",
    createdAt: 1,
    identity: "global",
    ...overrides,
  };
}

function ack(state: ChannelAck["state"], overrides: Partial<ChannelAck> = {}): ChannelAck {
  return {
    conversationId: "conv-1",
    messageId: "msg-1",
    state,
    actorId: "bridge",
    actorType: "bridge",
    timestamp: 1,
    ...overrides,
  };
}

function snapshot(msg: ChannelMessage, acknowledgements: ChannelAck[]): ChannelConversationSnapshot {
  return { conversationId: msg.conversationId, messages: [msg], acknowledgements };
}

function bridge(): McpAgentBridge {
  return new McpAgentBridge({ auto: false, projectPath: "/proj", identity: "global" });
}

type StatusSubject = {
  findChannelMessage: (params: { messageId: string; conversationId?: string }) => Promise<unknown>;
};

describe("message_status classification", () => {
  it("distinguishes unknown, failed and delivered", () => {
    const msg = message();

    expect(classifyMessageStatus(snapshot(msg, []), msg)).toMatchObject({
      state: "unknown",
      resendable: false,
    });
    expect(classifyMessageStatus(snapshot(msg, [ack("delivered_to_bridge")]), msg)).toMatchObject({
      state: "unknown",
      lastAckState: "delivered_to_bridge",
      resendable: false,
    });
    expect(
      classifyMessageStatus(
        snapshot(msg, [ack("failed", { detail: `${PRE_NATIVE_FAILURE} offline` })]),
        msg,
      ),
    ).toMatchObject({
      state: "failed",
      resendable: true,
    });
    expect(
      classifyMessageStatus(
        snapshot(msg, [ack("failed", { detail: `${POST_ACCEPT_FAILURE} upstream` })]),
        msg,
      ),
    ).toMatchObject({
      state: "failed",
      resendable: false,
    });
    expect(classifyMessageStatus(snapshot(msg, [ack("failed", { detail: "generic" })]), msg)).toMatchObject({
      state: "failed",
      resendable: false,
    });
    expect(
      classifyMessageStatus(
        snapshot(msg, [ack("failed", { detail: `${DELIVERY_UNKNOWN} response lost after submit` })]),
        msg,
      ),
    ).toMatchObject({ state: "unknown", resendable: false });
    expect(classifyMessageStatus(snapshot(msg, [ack("displayed_to_client")]), msg)).toMatchObject({
      state: "delivered",
      resendable: false,
    });
    expect(classifyMessageStatus(snapshot(msg, [ack("answered")]), msg)).toMatchObject({
      state: "delivered",
      resendable: false,
    });
    // A post-accept failure after the accepted ack is visible as failed but is
    // still not safe to re-inject.
    expect(
      classifyMessageStatus(
        snapshot(msg, [
          ack("displayed_to_client"),
          ack("failed", { detail: `${POST_ACCEPT_FAILURE} turn failed upstream` }),
        ]),
        msg,
      ),
    ).toMatchObject({ state: "failed", resendable: false });
  });

  it("does not expose a message from another identity namespace", async () => {
    const subject = bridge() as unknown as StatusSubject & {
      registry: {
        getChannelMessage: (messageId: string) => Promise<ChannelConversationSnapshot | null>;
      };
    };
    subject.registry = {
      // Id-only lookup uses the frozen getChannelMessage contract; the adapter
      // still owns the identity/namespace filter.
      getChannelMessage: async () => snapshot(message({ identity: "ticket-other" }), []),
    };
    await expect(subject.findChannelMessage({ messageId: "msg-1" })).resolves.toBeNull();
  });
});
