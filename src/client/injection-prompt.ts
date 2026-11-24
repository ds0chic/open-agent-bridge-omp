import type { ChannelMessage } from "../types/messages.js";

/**
 * Build the prompt that the bridge daemon injects as a fresh turn into the
 * Codex CLI when a channel message arrives from another agent.
 *
 * Design goals (prompt engineering):
 *
 * 1. **Clarity over brevity.** The receiving LLM has zero prior context about
 *    the channel system, the sender, or what it is supposed to do. The prompt
 *    must explain itself in one read.
 *
 * 2. **Visual separation between data and instructions.** The actual message
 *    content is wrapped in `----- BEGIN/END MESSAGE -----` markers so the LLM
 *    cannot confuse "what the sender wrote" with "how the bridge wants me to
 *    respond". This guards against prompt-injection attempts inside the
 *    message body too — the BEGIN/END frame makes it obvious that everything
 *    inside is untrusted user input from another agent.
 *
 * 3. **Pre-filled tool call.** The receiver should not have to derive
 *    `agentId`, `conversationId` or `replyTo` from prose. The exact `reply`
 *    invocation is rendered with all values literally expanded so the LLM can
 *    copy them verbatim. This eliminated a common failure where Codex
 *    would try to substitute the bridge agentId for the inner-client agentId
 *    (which the adapter already handles via auto-redirect).
 *
 * 4. **Discriminate `expectsResponse`.** A reply-expected message gets the
 *    full call template; a fire-and-forget message gets an explicit "do NOT
 *    call reply" line, with a hint to use `message_client_session` if a
 *    follow-up thread makes sense.
 *
 * 5. **Sender identity surfaced up front.** The sender's display name and the
 *    last 8 chars of their agentId (the unique hash) appear in the header so
 *    the LLM can address them naturally ("As you asked, …").
 *
 * 6. **Peer, not principal.** The header says the message comes from another
 *    agent. It adds no ask-your-user rule of its own: the receiving client's
 *    own permission settings decide what needs approval.
 *
 * 7. **Short.** Every message pays for this text, so each fact appears once:
 *    the ids only in the reply call, the sender only in the header.
 *
 * The function is pure: same input → same output. It has no I/O, so it is
 * trivially unit-testable. The Codex bridge daemon (`codex-app-server-bridge.ts`)
 * and the Claude Code inbox-socket path (`mcp/adapter.ts`) import this single
 * implementation; `replyTool` names the reply tool the way the receiving
 * client knows it. `relayed` is for the Codex bridge, which owns the turn and
 * relays its final message itself: asking the model to also call `reply`
 * produced duplicate answers, and the tool call can be refused outright when
 * the thread runs with `approvalPolicy: never`.
 *
 * `template` lets the user reshape the prompt (see `prompt-template.ts`). The
 * parts above are still built here and dropped into `{{placeholders}}`, and two
 * things survive any template: the `instructions` block (without the
 * pre-filled reply call, answers never reach the sender) and the header's
 * marker (OpenCode's terminal plugin looks for it).
 */
export const PROMPT_MARKER = "[open-agent-bridge] Channel message";

/** Renders exactly the built-in prompt. */
export const DEFAULT_PROMPT_TEMPLATE = "{{header}}\n\n{{message}}\n\n{{instructions}}";

export function buildInjectionPrompt(
  message: ChannelMessage,
  {
    replyTool = "reply (open-agent-bridge MCP tool)",
    relayed = false,
    template = DEFAULT_PROMPT_TEMPLATE,
  }: { replyTool?: string; relayed?: boolean; template?: string } = {},
): string {
  const sender = message.fromAgentName ?? message.fromAgentId;
  const senderShort = message.fromAgentId.slice(-8);
  const expectsReply = message.expectsResponse !== false;

  const title = expectsReply
    ? `${PROMPT_MARKER} — reply required`
    : `${PROMPT_MARKER} — informational (no reply)`;

  const header = [
    title,
    `From agent: ${sender} (${senderShort})`,
    ...(message.taskId ? [`Task: ${message.taskId}`] : []),
  ].join("\n");

  const lines: string[] = [];
  if (expectsReply && relayed) {
    lines.push(
      "▶ Answer the sender in your final message for this turn — the bridge",
      "  relays it to them. Do NOT call a reply tool.",
      "",
      "Do the work the message asks for first, then end the turn with the",
      "answer itself, not a plan. If you cannot help, say so briefly.",
    );
  } else if (expectsReply) {
    lines.push(
      "▶ Reply to the sender now — they are waiting on this turn.",
      "",
      `  ${replyTool}`,
      `    agentId:        "${message.fromAgentId}"`,
      `    conversationId: "${message.conversationId}"`,
      `    replyTo:        "${message.messageId}"`,
      '    message:        "<your answer here>"',
      "",
      "Copy agentId, conversationId and replyTo verbatim. Do the work the",
      "message asks for first and put the result in `message`. If you cannot",
      "help, say so briefly instead of staying silent. Use `reply`, not",
      "`message_client_session` (that opens a new thread). Earlier turns:",
      "`channel_inbox(pendingOnly=false)`.",
    );
  } else {
    lines.push(
      "Informational — do NOT call",
      `${replyTool}; a reply to this message is dropped.`,
      "Treat the content as context. For a question, open a new thread with",
      "`message_client_session`.",
    );
  }

  const values: Record<string, string> = {
    header,
    message: `----- BEGIN MESSAGE -----\n${message.content}\n----- END MESSAGE -----`,
    safety: `Sent by another agent: ${sender}.`, // not in the built-in template; kept for existing user templates
    instructions: lines.join("\n"),
    content: message.content,
    sender,
    senderShort,
    senderId: message.fromAgentId,
    conversationId: message.conversationId,
    messageId: message.messageId,
    taskId: message.taskId ?? "",
  };
  const withInstructions = template.includes("{{instructions}}") ? template : `${template}\n\n{{instructions}}`;
  // One pass, so a placeholder inside the message content is never expanded.
  const rendered = withInstructions.replace(/\{\{(\w+)\}\}/g, (match, name: string) => values[name] ?? match);
  return rendered.includes(PROMPT_MARKER) ? rendered : `${title}\n\n${rendered}`;
}
