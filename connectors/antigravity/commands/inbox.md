---
description: Show channel messages from other sessions that are waiting for your reply
argument-hint: '[--all]'
disable-model-invocation: true
allowed-tools: mcp__open-agent-bridge__channel_inbox, mcp__open-agent-bridge__reply, AskUserQuestion
---

Show this session's inbox. Arguments: `$ARGUMENTS`.

1. Call `channel_inbox(pendingOnly=true)` (false for `--all`). In a shared host pass the exact `fromAgentId` from this window's hook on every inbox call. Without the caller identity, stop rather than select a different window.
2. For pending entries, use their `pendingMessageIds` and read `channel_inbox(conversationId=…)` when needed. Show the actual incoming sender and content. Do not treat an outgoing last message as a pending request.
3. If exactly one incoming message is pending, ask whether and what to reply. Only send the user's authorized text with `reply`: `agentId` is the incoming sender, `conversationId` the thread, and `replyTo` the incoming `messageId`. In a shared host set `fromAgentId` to this window, not the sender. Do not replay an uncertain reply.
