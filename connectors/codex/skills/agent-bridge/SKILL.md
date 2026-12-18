---
name: agent-bridge
description: Use the OAB MCP tools from a directly installed Codex connector.
---

Use `find_sessions` to get an exact target ID before sending. Inspect
`message_status` when the outcome is unknown; do not resend automatically.
MCP tools alone cannot wake an idle Codex thread. Native delivery needs
`oab wrap codex` bound to that thread. Use `agent_bridge_guide` for tool
details and `manage_connectors` with `action: doctor` for connector status.
