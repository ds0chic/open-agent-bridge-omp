---
name: open-agent-bridge
description: "Use when an [open-agent-bridge] channel message arrives as a new turn, or when sending to, replying to or finding another agent session (Claude Code, OpenCode, Codex, OMP, Antigravity) through the open-agent-bridge MCP tools."
---

# open-agent-bridge

Agents on this machine exchange messages through one local Hub. A message starts a new turn in the receiver's open session, and the receiver answers with `reply`.

| Tool | Use for |
|---|---|
| `find_sessions` | Get the exact `agentId` or native session ID of a target |
| `send` | Send a message or a new task to one open session |
| `reply` | Answer a message you received |
| `channel_inbox` | List messages that wait for your reply |
| `message_status` | Check what happened to a message you sent |
| `resend_message` | Resend only what `message_status` reports as resendable |
| `hub_status` | Check that the Hub is running |

## Send

1. Call `find_sessions` and copy the target's full ID. Names, prefixes, PIDs and project paths are never resolved.
2. Call `send` with `target` and `message`. It asks for an answer by default; set `expectsResponse: false` if you need none.
3. The answer arrives as a new turn. If the outcome is unknown, check `message_status` before sending anything again.

## Reply

Use `reply` with the `conversationId` and `replyTo` from the message. Do not answer with `send`, which starts a new task. A reply may ask back (`expectsResponse: true`) only in a `multiTurn` conversation, until its `maxTurns`.

`delivered_to_bridge` does not show that the receiver started a turn, and it is the last state Claude Code may report. If no answer comes, run `oab doctor` in a terminal.
