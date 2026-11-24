/**
 * Single per-message delivery-status classifier shared by the MCP
 * `message_status` tool, the HTTP status route and the registry retry guard.
 * Keeping one implementation avoids the panel/tool/retry diverging.
 */
import type { ChannelAck, ChannelConversationSnapshot, ChannelMessage } from "../types/messages.js";
import { isResendableFailure, isUnknownFailure } from "./delivery-status.js";

export type MessageDeliveryStatus = "delivered" | "failed" | "unknown";

export interface MessageStatusView {
  conversationId: string;
  messageId: string;
  state: MessageDeliveryStatus;
  lastAckState?: ChannelAck["state"];
  lastAckDetail?: string;
  lastAckAt?: number;
  fromAgentId: string;
  toAgentId?: string;
  targetSessionId?: string;
  attemptCount: number;
  createdAt: number;
  expiresAt?: number;
  contentPreview: string;
  /** An accepted delivery at any attempt is terminal: never resend. */
  deliveredEarlier: boolean;
  targetLive?: boolean;
  resendable: boolean;
  resendBlockReason?: string;
  acks: Array<{
    state: ChannelAck["state"];
    actorId: string;
    detail?: string;
    timestamp: number;
    attemptCount?: number;
  }>;
}

export function classifyMessageStatus(
  snapshot: Pick<ChannelConversationSnapshot, "acknowledgements">,
  message: ChannelMessage,
  options: { targetLive?: boolean; targetReason?: string } = {},
): MessageStatusView {
  const acks = snapshot.acknowledgements.filter((ack) => ack.messageId === message.messageId);
  const attempt = message.attemptCount ?? 1;
  const attemptAcks = acks.filter((ack) => (ack.attemptCount ?? 1) === attempt);
  const last = attemptAcks.at(-1);
  const deliveredEarlier = acks.some(
    (ack) => ack.state === "answered" || ack.state === "displayed_to_client",
  );

  const state: MessageDeliveryStatus =
    last?.state === "failed"
      ? isUnknownFailure(last.detail)
        ? "unknown"
        : "failed"
      : last?.state === "displayed_to_client" || last?.state === "answered" || deliveredEarlier
        ? "delivered"
        : "unknown";

  const preNativeFailure = state === "failed" && isResendableFailure(last?.detail);
  const resendBlockReason = deliveredEarlier
    ? "Message was already delivered; re-injection is forbidden."
    : state === "unknown"
      ? "Delivery outcome is UNKNOWN; query again instead of resending."
      : state === "failed" && !preNativeFailure
        ? "Failure happened after the native session accepted the turn; not resendable."
        : !message.toAgentId
          ? "Broadcast message has no single target."
          : options.targetLive === false
            ? options.targetReason ?? "Original target is not live."
            : undefined;

  return {
    conversationId: message.conversationId,
    messageId: message.messageId,
    state,
    ...(last?.state ? { lastAckState: last.state } : {}),
    ...(last?.detail ? { lastAckDetail: last.detail } : {}),
    ...(last?.timestamp !== undefined ? { lastAckAt: last.timestamp } : {}),
    fromAgentId: message.fromAgentId,
    ...(message.toAgentId ? { toAgentId: message.toAgentId } : {}),
    ...(typeof message.meta?.targetSessionId === "string"
      ? { targetSessionId: message.meta.targetSessionId }
      : {}),
    attemptCount: attempt,
    createdAt: message.createdAt,
    ...(message.expiresAt !== undefined ? { expiresAt: message.expiresAt } : {}),
    contentPreview: message.content.slice(0, 200),
    deliveredEarlier,
    ...(options.targetLive !== undefined ? { targetLive: options.targetLive } : {}),
    resendable:
      state === "failed" &&
      !deliveredEarlier &&
      preNativeFailure &&
      Boolean(message.toAgentId) &&
      options.targetLive !== false,
    ...(resendBlockReason ? { resendBlockReason } : {}),
    acks: acks.slice(-5).map((ack) => ({
      state: ack.state,
      actorId: ack.actorId,
      ...(ack.detail ? { detail: ack.detail } : {}),
      timestamp: ack.timestamp,
      ...(ack.attemptCount !== undefined ? { attemptCount: ack.attemptCount } : {}),
    })),
  };
}
