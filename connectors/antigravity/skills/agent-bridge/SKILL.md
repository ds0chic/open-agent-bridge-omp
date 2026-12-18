---
name: agent-bridge
description: Find exact live peers and use the correct calling window, delivery receipt and reply thread with the open-agent-bridge MCP.
---

# Agent Bridge

Use the Hub in this session's configured profile and identity. MCP gives access to tools; receiving messages also requires a live, bound harness connector. A discovered or registered row alone is not proof that a chat can receive a turn.

## Find and send

1. Browse `find_sessions(view="pick")` for the target's exact `agentId`, harness and availability. The compatibility tool `list_agents(includeClients=true)` lists registrations; use names and paths only to find candidates. Do not guess an ID from them or substitute a sibling window.
2. Send once with `send(target, message)`, or the compatibility tool `message_client_session(clientId, message)`. Use the exact destination ID. In a shared Antigravity host pass **this window's** bound `fromAgentId` (or exact native cascade ID from its hook), never the recipient's. If you cannot identify the caller or the destination, stop. Do not wake, heal or retry automatically.
3. Report the returned receipt. A Hub submission, `queued`, `delivered_to_bridge` or `accepted` is not proof of native insertion. `native_inserted` is not a read receipt; only `answered` confirms a reply. For an uncertain outcome inspect `message_status` on the original message; do not send it again.

## Inbox and reply

Use `channel_inbox(pendingOnly=true)` and, if needed, `channel_inbox(conversationId=…)` for the messages and ACKs of one thread. In a shared host pass this window's exact `fromAgentId` for both reads. Stop if you cannot identify this window. A conversation's last message need not be the one awaiting a reply: use the pending message IDs and pick the incoming message addressed to this session.

For an authorized reply, use `reply` and the incoming prompt's thread fields or the corresponding inbox message:

- `agentId`: original sender (the incoming message's `fromAgentId`), not yourself.
- `conversationId`: the same thread; `replyTo`: the original incoming `messageId`.
- `fromAgentId`: **your** exact bound session in a shared host. Use the caller hint from your window, not the incoming message's sender.

An informational message does not ask for a reply.

## Setup and diagnosis

Install the Rust release for your platform with its bundled connectors. Use `oab status`, `oab doctor` and `oab discover` in the intended profile/identity. For Antigravity CLI use `oab setup antigravity`; for Desktop use `oab setup antigravity --desktop`. The hook can request `oab antigravity attach` in the target window; retain any profile option it gives you. A project path alone cannot identify which window is bound. For Codex, `oab setup codex` configures the tools; `oab wrap codex` provides a live inbound route.
