---
description: Show conversations in this OAB inbox
argument-hint: '[--all]'
disable-model-invocation: true
---

Arguments: `$ARGUMENTS`

Call `channel_inbox` with `pendingOnly: true`, or `pendingOnly: false` for
`--all`. Show the returned conversations; read a selected conversation by
its exact `conversationId` to display its messages. Report an empty result
as empty and an error as an error. Do not reply unless the user chooses a
message and supplies or approves the reply text. Use that conversation's
returned IDs, not guessed IDs.
