---
description: List local OAB sessions and their availability
disable-model-invocation: true
---

Call the OAB `find_sessions` tool with `view: pick` and `includeDropped: false`.
Show each returned session's name, exact agentId, harness and routing state.
Omit the current session if its exact ID is known. An empty list means no
matching sessions were found in this scope, not that the Hub is down.
