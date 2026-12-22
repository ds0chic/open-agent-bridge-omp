---
description: List the other local agent sessions you can message
disable-model-invocation: true
allowed-tools: mcp__open-agent-bridge__find_sessions
---

Call only `find_sessions(view="pick", includeDropped=false)`. Show the returned sessions of the configured identity with their name, harness, project, exact `agentId`, `bridgeState` and lifecycle. Exclude this window only if its exact identity is known. Do not merge distinct sessions by project, manufacture peer labels or imply every registration can receive messages. If there are no peers, say so.
