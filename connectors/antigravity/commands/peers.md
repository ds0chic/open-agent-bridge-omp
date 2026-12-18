---
description: List the other local agent sessions you can message
disable-model-invocation: true
allowed-tools: mcp__open-agent-bridge__list_agents
---

Call only `list_agents(includeClients=true)`. Show registered peers in the configured identity, using the returned session/client, name, project, exact `agentId` and availability where present. Exclude this window only if its exact identity is known. Do not merge distinct sessions by project, manufacture peer labels or imply every registration can receive messages. If there are no peers, say so.
