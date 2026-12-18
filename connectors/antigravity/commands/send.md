---
description: Send a message to another local agent session and report the delivery state
argument-hint: '<peer> <message>'
allowed-tools: mcp__open-agent-bridge__list_agents, mcp__open-agent-bridge__message_client_session, AskUserQuestion
---

Send the user's message to one local peer. Arguments: `$ARGUMENTS`.

1. Separate the peer hint and message. If the message is missing, ask for it.
2. Use `list_agents(includeClients=true)` to match the hint to a live, bound registration. Use its exact `agentId`; the name or project is only a search hint. If several match, ask the user to choose. If none match, stop.
3. Call `message_client_session` once with that ID as `clientId` and the user's unchanged text as `message`. In a shared host pass this window's exact bound `fromAgentId` from its hook. If that identity is unknown, stop; do not use the recipient's ID.
4. Report the receipt as returned. Recorded or accepted is not read or answered. Report uncertainty or failure; do not poll, retry or promise a reply.
