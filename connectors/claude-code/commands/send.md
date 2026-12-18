---
description: Send a user-specified message to one OAB session
argument-hint: '<peer> <message>'
disable-model-invocation: true
---

Arguments: `$ARGUMENTS`

Ask for missing message text. Resolve the peer with `find_sessions`
(`query`, `view: pick`); ask the user if more than one session matches.
With one unambiguous active target, call `send` once using its full
`agentId` and the user's message unchanged. Do not substitute a broadcast,
wake another session, or retry automatically.

Report the receipt actually returned. A recorded submission is not proof
of native delivery or a reply. If the outcome is uncertain and the
`messageId` is known, check it with `message_status` rather than resending.
