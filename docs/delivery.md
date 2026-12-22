# Message delivery

How a message reaches another session, and what its state proves. For routes, retry keys and the multi-turn limit see the [API contract](api-contract.md).

## From send to reply

1. **Address.** `send` takes a full `agentId` or a full native session ID, inside one `identity`. Names, prefixes, PIDs and project paths are never resolved. If two registered sessions share the ID, the Hub refuses to guess.
2. **Check.** The target must be connected and bound to that session. Otherwise the call fails (HTTP 409, or an MCP error) and nothing is stored. A target that is connected but [asleep](session-lifecycle.md) is reactivated first.
3. **Record.** The Hub writes the message to SQLite. A successful `send` means only this.
4. **Hand over.** The Hub passes the message to that session's own connection. The [harness connector](harness-connectors.md) starts a new turn in the open session, or queues it behind the current one.
5. **Answer.** The receiver calls `reply` with the `conversationId` and `replyTo` from the message. Only the addressed session can answer, and the answer goes to the original sender.

`send` expects an answer unless `expectsResponse` is `false`. A message that expects none cannot be answered with `reply`. The obligation to answer expires after five minutes. That closes the pending entry; it says nothing about delivery.

There is no mailbox for offline sessions. Nothing is replayed on reconnect or wake, and nothing is redirected to another session in the same directory. After `/new`, `/clear` or a fork, the client has a new ID.

## States

`message_status` returns `state`. The stored receipts (`lastAckState`, `acks`) use the names in parentheses.

| State | What it proves |
| :--- | :--- |
| `queued` | The Hub recorded the message. No receipt yet. |
| `dispatched` (`delivered_to_bridge`) | The Hub handed it to the session's bridge. The client may not have started a turn. |
| `accepted` | The receiving adapter or host took it. Not proof that it was shown. |
| `native_inserted` | The message was seen in the session's own history. Only OMP reports this. |
| `displayed` (`displayed_to_client`) | An older client reported display. |
| `answered` | A reply was recorded. This is the only proof of an answer. |
| `failed` | Delivery was refused, or it failed after the client had accepted it. `lastAckDetail` says why. |
| `unknown` | The message may have arrived. Do not send it again. |

Claude Code never confirms a turn. Its messages stay at `accepted`, or at `delivered_to_bridge` when the Hub itself serves the session, until the reply arrives.

## When the outcome is unclear

- Read `message_status` for the original `messageId`. Do not start with a second `send`.
- Call `resend_message` only when the status says `resendable: true`. That needs proof that the last attempt never reached the client, and the same target online. The message keeps its ID and gets a higher attempt number.
- After a timeout or lost connection, look at the original conversation first. A caller that must retry safely sends a [client message key](api-contract.md#v4-sessions-and-request-retries).
- For a target that dropped, open its client again, or see [troubleshooting](cli.md#troubleshooting).
