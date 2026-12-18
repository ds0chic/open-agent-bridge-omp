---
name: agent-bridge
description: Find an OAB session, send a message, inspect its receipt, or reply to a conversation.
---

Use the tools exposed by the open-agent-bridge MCP server. The plugin supplies
tool access; waking an idle session also requires its live harness connector.
For Codex CLI this requires a wrapper bound to the intended thread.

- Use `find_sessions` with `view: pick` to select an exact session ID.
  A name or project is a search hint, not a send target.
- Use `send` for the selected target. A recorded message is not proof of
  display or a reply. For an uncertain result, inspect the original
  `messageId` with `message_status`; do not send it again automatically.
- Use `channel_inbox` to find a conversation. Read it by `conversationId`
  before using `reply`; never infer the addressee from the project directory.
- Use `hub_status` for the configured Hub and `manage_connectors` with
  `action: doctor` for connector information. Neither proves a specific
  session can receive a message.
