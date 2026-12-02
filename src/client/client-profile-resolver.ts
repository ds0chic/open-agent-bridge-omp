import type { AgentMessage, ChannelMessage } from "../types/messages.js";
import { AntigravityClientProfile } from "./profiles/antigravity-client-profile.js";
import { ClaudeClientProfile } from "./profiles/claude-client-profile.js";
import { CodexClientProfile } from "./profiles/codex-client-profile.js";
import { GrokClientProfile } from "./profiles/grok-client-profile.js";
import { OpenCodeClientProfile } from "./profiles/opencode-client-profile.js";
import { OmpClientProfile } from "./profiles/omp-client-profile.js";

export interface ClientNotificationEnvelope {
  method: string;
  params: Record<string, unknown>;
}

export interface LegacyNotifyPayload {
  agentId?: string;
  agentName?: string;
  content: string;
  meta?: Record<string, unknown>;
  conversationId?: string;
  messageId?: string;
}

export interface AcceptsChannelMessageContext {
  /**
   * Set of agentIds belonging to bridge daemons that share the same project as
   * the inner MCP client. When the adapter rewrites `toAgentId` to a sibling
   * bridge via auto-redirect, the inner client must still accept the message
   * locally so it can surface in `channel_inbox(pendingOnly=true)`.
   */
  siblingBridgeAgentIds?: ReadonlySet<string>;
  /** The channel namespace of the receiving session. A message is only accepted
   *  when its `identity` matches this (both default to "global"). */
  selfIdentity?: string;
}

export interface ClientBehaviorProfile {
  id: string;
  deliveryMode: "push" | "inbox-first";
  acceptsChannelMessage(
    message: ChannelMessage,
    selfAgentId: string | null,
    ctx?: AcceptsChannelMessageContext,
  ): boolean;
  mapChannelMessage(message: ChannelMessage): ClientNotificationEnvelope | null;
  mapLegacyNotify(payload: LegacyNotifyPayload): ClientNotificationEnvelope | null;
  mapTaskRequestMessage(message: AgentMessage): ClientNotificationEnvelope | null;
}

export interface ResolveClientProfileInput {
  clientName: string;
}

export interface ClientProfileResolver {
  /** Resolve a known client family; throws for an unrecognized client name. */
  resolve(input: ResolveClientProfileInput): ClientBehaviorProfile;
}

export class DefaultClientProfileResolver implements ClientProfileResolver {
  private readonly claudeProfile = new ClaudeClientProfile();
  private readonly codexProfile = new CodexClientProfile();
  private readonly antigravityProfile = new AntigravityClientProfile();
  private readonly opencodeProfile = new OpenCodeClientProfile();
  private readonly ompProfile = new OmpClientProfile();
  private readonly grokProfile = new GrokClientProfile();

  resolve(input: ResolveClientProfileInput): ClientBehaviorProfile {
    const normalized = input.clientName.toLowerCase();

    if (normalized === "claude-code" || normalized === "claude") {
      return this.claudeProfile;
    }

    if (
      normalized === "antigravity" ||
      normalized === "antigravity-cli" ||
      normalized === "agy" ||
      normalized.includes("antigravity")
    ) {
      return this.antigravityProfile;
    }

    if (normalized === "codex" || normalized === "codex-cli" || normalized.includes("codex")) {
      return this.codexProfile;
    }

    if (normalized === "opencode" || normalized.includes("opencode")) {
      return this.opencodeProfile;
    }

    // OMP's MCP client identifies itself as "omp-coding-agent".
    if (normalized === "omp" || normalized.startsWith("omp-") || normalized.includes("oh-my-pi")) {
      return this.ompProfile;
    }

    // Grok Build's MCP client identifies itself as "grok-shell-<server name>".
    if (normalized === "grok" || normalized.startsWith("grok-shell-")) {
      return this.grokProfile;
    }

    // Fail closed: an unrecognized client must not silently inherit Codex's
    // exact-session/push semantics. Callers that classify foreign registry
    // peers handle this error explicitly.
    throw new Error(
      `Unsupported MCP client "${input.clientName}". ` +
        "Supported: claude-code/claude, codex/codex-cli, opencode, antigravity/agy, omp, grok.",
    );
  }
}
