# Channel messaging flow

> **V1 archive.** These paths and state names describe the TypeScript implementation. Use the [current delivery contract](api-contract.md) for routing and receipt semantics.

How a message travels from the LLM's tool call through the MCP adapter, the registry, and into another agent's inbox.

This document covers the end-to-end path of `message_client_session` (and its sibling `reply`) — the tools an agent uses to push a message into another agent's channel inbox via `open-agent-bridge`.

## TL;DR

- **Send path is HTTP**, **receive path is WebSocket**. The agent posts to `POST /channel/messages` on the registry; the registry persists to SQLite and pushes the event to the recipient's WS socket.
- The MCP adapter exposes 9 tools: `agent_bridge_guide`, `session_info`, `list_agents`, `channel_inbox`, `channel_clear`, `message_client_session`, `reply`, `message_status`, `resend_message`. Their handlers all sit on top of one stack: `ConversationService → ChannelClientRuntime → ChannelTransport`.
- `conversationId` is **deterministic** (`sha1(sortedAgentIds)`), so both sides converge on the same thread without a handshake.
- Delivery state is a small **state machine** (`queued → delivered_to_bridge → displayed_to_client → answered|failed`) used by the sender to decide whether to wait inline for a reply or return early.
- The dashboard sees everything via a global broadcast; the recipient receives a targeted send via `agentWsMap[toAgentId]`.

## Layered architecture

```
┌──────────────────────────────────────────────────────────────────────┐
│  LLM host (Claude Code, Codex, OpenCode, OMP, Antigravity)       │
└──────────────────────────────────────────────────────────────────────┘
                              │  MCP tool call
                              ▼
┌──────────────────────────────────────────────────────────────────────┐
│  src/mcp/adapter.ts          McpAgentBridge                          │
│   • registers tools (zod schemas)                                    │
│   • client identity + profile resolution                             │
│   • notification fan-out to LLM host                                 │
└──────────────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌──────────────────────────────────────────────────────────────────────┐
│  src/client/conversation-service.ts   ConversationService            │
│   • startConversation / replyAndAcknowledge                          │
│   • waitForAcknowledgement (poll on state machine)                   │
└──────────────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌──────────────────────────────────────────────────────────────────────┐
│  src/client/channel-client-runtime.ts  ChannelClientRuntime          │
│   • WS connection + reconnect (jittered backoff)                     │
│   • local ConversationSessionStore                                   │
│   • sendMessage / reply / acknowledgeMessage                         │
│   • emits: channel.message, channel.ack, conversation.updated        │
└──────────────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌──────────────────────────────────────────────────────────────────────┐
│  src/client/channel-transport.ts       ChannelTransport              │
│   • POST /channel/messages    (send)                                 │
│   • POST /channel/acks        (ack)                                  │
│   • WS  /ws + identify frame  (receive)                              │
└──────────────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌──────────────────────────────────────────────────────────────────────┐
│  src/registry/server.ts                RegistryServer (:4999)        │
│   • express + ws                                                     │
│   • channelStore (SQLite)                                            │
│   • eventBus.broadcast + agentWsMap[toAgentId].send                  │
└──────────────────────────────────────────────────────────────────────┘
```

## Tool surface (what the LLM sees)

All tools are registered in `McpAgentBridge.registerMetaTools()` (`src/mcp/adapter.ts`).

| Tool | Purpose | Key inputs |
| --- | --- | --- |
| `agent_bridge_guide` | Usage guide / troubleshooting | `topic?` |
| `session_info` | Show or set this session's native binding (client, session id, name, remarks) | `name?`, `remarks?` |
| `list_agents` | Discover agents and client sessions | `skill?`, `project?`, `healthyOnly?`, `includeClients?` |
| `channel_inbox` | Inspect this client's pending inbound conversations | `pendingOnly?`, `expiredOnly?`, `limit?`, `includeMessages?` |
| `channel_clear` | Clear handled conversations from this inbox | `scope` |
| `message_client_session` | **Initiate or continue** a thread to another client session | `clientId? \| sessionId? \| project?`, `message`, `conversationId?`, `expectsResponse?` |
| `reply` | Respond to a pending inbound message and mark thread `answered` | `agentId`, `conversationId`, `replyTo`, `message` |
| `message_status` | Read one message's delivery state/reason/resendability | `messageId`, `conversationId?` |
| `resend_message` | Manually resend one message after a proven pre-native failure | `conversationId`, `messageId` |

Each handler validates its inputs with `zod`, resolves the target via the registry, then drops into the same `ConversationService` stack.

`channel_clear` is registry-authoritative: a conversation is removed locally (and counted as cleared) only after `POST /channel/conversations/:id/suppress` succeeds. A failed suppress keeps the local conversation and tombstone untouched, names the failed id plus error in the result, and reports an error so the caller can retry; a local removal failure after a successful suppress is reported separately.

## Send path (step by step)

The LLM calls `message_client_session({ clientId, message, ... })`. The handler is `handleMessageClientSession` in `src/mcp/adapter.ts`.

### 1. Resolve the target client

`resolveClientSession()` queries `RegistryClient.listAgents()` (HTTP `GET /agents`) and filters `entryType === "client"`. Exact native-session clients (Claude Code, Codex, OMP) are addressed only by exact identity:

1. **Exact `clientId`** — no prefix/name fallback; a missing id is an explicit offline/unknown error.
2. **Exact native `sessionId`** (Claude uuid, Codex thread id, OMP session id). If a Codex session has both bridge + inner client rows, the bridge wins because it injects the turn.
3. `conversationId` participant lookup only when neither of the above is supplied.
4. `project` match remains only for legacy clients (OpenCode, Antigravity). Any exact-session client in the match set makes project resolution fail with an instruction to pass `clientId`/`sessionId`; no same-directory substitution.
5. `clientType` narrows a legacy match only.
6. Legacy multiple matches use `CLIENT_PRIORITY`; exact clients never take this path.

The dashboard UI (`open-agent-bridge:client-dashboard-ui`) is excluded from valid targets. Identity is a hard wall: a target from another channel namespace is never returned.

### 2. Build a deterministic conversationId

```ts
sha1(sorted([fromAgentId, toAgentId]))   // → UUID-v4-shaped string
```

Both sides compute the same id, so a reply doesn't need handshake state — the recipient's `channel_inbox` already shows the same thread. It also means a new `message_client_session` to the same peer lands in that same thread (one thread per agent pair) unless the caller passes an explicit `conversationId`.

### 3. Hand off to the service

`ConversationService.startConversation({ toAgentId, message, expectsResponse, requiresAck, expiresAt, conversationId })` calls `ChannelClientRuntime.sendMessage(...)`, which:

1. Calls `ChannelTransport.postChannelMessage(...)` → **HTTP POST** `/channel/messages` to the registry.
2. On success, records the message in the local `ConversationSessionStore` so future `getSnapshot()` / `waitForAcknowledgement` calls can see it.

### 4. Registry persists and routes

Handler in `src/registry/server.ts`:

```ts
app.post("/channel/messages", (req, res) => {
  // 1. Validate fromAgentId, kind, content
  // 2. channelStore.createMessage(...)        ← SQLite persist
  // 3. If conversation was suppressed, broadcast channel.conversation.revived FIRST
  //    (so receivers clear their deletedConversationIds before tracking the message)
  // 4. eventBus.broadcast({ type: "channel.message", data: message })
  //    → fan-out to ALL connected WS clients (dashboard, observers)
  // 5. If message.toAgentId is set:
  //    agentWsMap.get(toAgentId)?.send({ type: "channel.message", data: message })
  //    → targeted delivery to the recipient's identified WS socket
});
```

**Two-tier delivery** — the eventBus broadcast covers observers (the dashboard). The targeted `agentWsMap` send guarantees the recipient receives it even if it isn't subscribed to the global broadcast.

### 5. WS identification (how `agentWsMap` is built)

When a runtime opens a WS to `/ws`, it sends:

```json
{ "type": "identify", "agentId": "client-claude-code-..." }
```

The registry stores `agentWsMap[agentId] = ws`. Re-identification on the same socket is a no-op; identification on a new socket evicts the previous mapping. This is what enables targeted delivery in step 4.

### 6. Sender waits (or returns)

After posting, `handleMessageClientSession` waits on the **delivery state machine** via `ConversationService.waitForAcknowledgement(...)`:

- **Phase 1** (≤ 3s, all clients): wait for any of `delivered_to_bridge | displayed_to_client | answered | failed`. This catches "the bridge got it".
- **Phase 2** (only when the *sender's* client has no native delivery — older Codex, or agy before `antigravity attach` — and `expectsResponse=true`): wait up to `timeoutMs` (capped at 120s) for `answered | failed`.

Why the asymmetry: Claude Code (inbox socket), Codex (exact app-server thread), OpenCode and OMP (host inbox socket served by their plugin / extension) and attached agy (language server `SendUserCascadeMessage`) receive messages as a new turn in the live session, even while idle. If we blocked the tool, the incoming reply couldn't be processed — so we return fast and let the reply arrive as its own turn. Clients without that path cannot react to a `notifications/message` log line after a tool returns, so we must keep waiting and return the reply inline.

### Exact native session addressing

Claude Code, Codex and OMP register with the host-assigned session id in `session.id` (Claude session uuid / Codex thread id / OMP session id). Their address hashes `(clientName, identity, nativeSessionId)`; `projectPath` is display metadata, so:

- **Resume** keeps the same address even in another directory. Re-registering replaces the previous connection for that client and identity; different native ids and identity namespaces remain distinct.
- **New / clear / fork / switch** produces a different id; the old address is retired. A message still addressed to it gets a `failed` ack (`target session … is offline (native session changed)`), never a redirect to the same directory.
- `message_client_session` accepts `sessionId` or an exact `clientId`. Project-name/path resolution is rejected for these clients.
- An exact client with no host id registers **unaddressable** and fails closed until the integration path binds it.
- `session_info` shows the binding; its optional `name` / `remarks` are persisted in `registry.sqlite` under `(client, identity, session_id)` — resuming the same session restores them, a new session does not inherit them. The tool reads its exact registry entry on demand to include restored metadata and reports a registry error instead of returning stale metadata. Transport tokens/socket paths are never stored there.
- Only the addressed adapter (or its retired address) may refresh the binding or report delivery failure. Global-broadcast observers stay passive. For Codex messages addressed to the app-server bridge, the inner MCP adapter leaves native injection and delivery acknowledgements to that bridge.

Address-hash cutover: restart the registry and client integrations to load the new code, then rediscover exact `clientId` values or send by native `sessionId`. Existing path-derived addresses change once; they are not aliases or redirect targets. A later resume of the same native session keeps the new address across directories.

### Recovery without a mailbox

A failed exact-session delivery is not replayed automatically. The sender can inspect and, only when it is provably safe, retry:

- `message_status { messageId, conversationId? }` — reads the registry ledger and reports `state: delivered | failed | unknown`, the last ack (`state`, `detail`, timestamp, `attemptCount`), target `agentId`/native `sessionId`, `targetLive`, `resendable` and `resendBlockReason`. The same JSON is available to a panel at `GET /channel/messages/:conversationId/:messageId/status` (`404` when the message is unknown); both use `src/client/message-status.ts`.
- `resend_message { conversationId, messageId }` — manual only. It reuses the existing `/channel/messages/:cid/:mid/retry` endpoint, which refuses unless the **latest attempt** has an explicit pre-native failure (`delivery_failed_pre_native:`), the original target is live, still bound to the same native session id, and its WS is identified. `delivery_unknown:` (submitted, response lost) is `state: unknown` and never resendable; post-accept failures are `failed` but not resendable; any `displayed_to_client`/`answered` is never re-injected. Acks carry `attemptCount`, and waits/status scope to the current attempt.

**Id-only status lookup:** without `conversationId`, `message_status` resolves the message through `GET /channel/messages/:messageId` — a message-primary-key lookup that returns the containing unsuppressed conversation snapshot (`404` → null). It is not bounded to the newest conversations; suppressed conversations and another namespace's messages are not visible. `resend_message` still always requires `conversationId`; the status lookup does not prove a resend will be accepted — that still depends on `resendable: true`.

**ACK retries are idempotent:** a repeated `POST /channel/acks` with the same `(messageId, state, attemptCount ?? 1, actorId, actorType)` is one semantic ACK, not two. The registry stores that key in `channel_ack_dedup` inside an immediate transaction, answers `200` with the existing ACK on a retry (the first store is `201`), and broadcasts `channel.ack` only when a new ACK row was written. Distinct states, attempts and actors stay separate ACKs.

**Sweeper attempt binding:** the expired-reply sweeper stamps its `failed` ACK with the message's **current** `attemptCount`, and the list/sweep ack aggregation ignores ACKs from older attempts. A failed attempt 1 therefore cannot hide or terminate a retried attempt 2, while `answered`/`displayed_to_client` remain protected from sweeping.

**Bounded fast budgets, endless slow probes:** the WebSocket reconnect keeps a slow 10 s probe indefinitely after its fast budget. Registration/activation retries exhaust the fast budget after ~7.7 s: `activateClient` still rejects to the caller (the initializer is not held), keeps the active registration, and a background probe retries `registerClient` every 10 s indefinitely. On success the adapter connects, waits for the WS, identifies the exact session, resumes heartbeat, logs `activation recovered`, emits `activation.recovered` (sync + drain of pre-init messages). A success racing deactivation/replacement deregisters the row it created (no stale resurrection); deactivation/disposal cancels the probe. Terminal ACK posts keep their fast phase (30 × 2 s ≈ 60 s); a still-failing terminal ack goes into an in-process queue coalesced by semantic identity (`messageId + state + attemptCount(default 1) + actorId + actorType + conversationId`), retried every 10 s indefinitely and replayed with its exact payload (state/attempt/actor/conversation/detail) on the registry's `ws.identified` event. Success removes the entry; acks authored by a retired session are dropped instead of retargeted; close/rebind clears queue and timers. This is in-process at-least-once self-heal, not a durable cross-process queue.

## Receive path (the other side)

Both sides run the same `ChannelClientRuntime`. On the recipient:

### 1. WS frame arrives

`ChannelClientRuntime.handleRawMessage(raw)`:

```ts
if (event.type === "channel.message" && event.data) {
  const message = event.data as ChannelMessage;
  if (this.emittedMessageIds.has(message.messageId)) return;        // dedup
  const updatedState = this.conversationStore.trackMessage(message); // local state
  this.emittedMessageIds.add(message.messageId);
  this.emitConversationUpdate(updatedState);
  this.emitter.emit("channel.message", message);                     // → adapter
}
```

Dedup uses an in-memory `Set` with a TTL; the `ConversationSessionStore` tracks `messageIds`, `pendingMessageIds`, `lastAckState`, `awaitingReply`.

### 2. Adapter receives the event

`McpAgentBridge.setupChannelRuntime()` listens for `"channel.message"`:

1. **Pre-init buffering**: if MCP `initialize` hasn't completed yet (`clientAgentId === null`), the message is queued in `pendingPreInitMessages` (max 100, oldest dropped). Drained after the client identifies itself.
2. **Exact-session gate** (Claude/Codex/OMP): a message addressed to an id this adapter retired after a rebind is answered with `failed` and dropped; otherwise the delivery boundary re-reads the host session id and rebinds before filtering.
3. **Profile filter**: `clientProfile.acceptsChannelMessage(message, selfAgentId)` decides whether this client cares about the message (broadcast vs. targeted, etc.).
4. **`deliverChannelMessage(message)`**:
   - Posts ack `delivered_to_bridge` (HTTP POST `/channel/acks`).
   - **Exact-session clients first.** Claude Code, Codex and OMP are addressed by their host-assigned native session id, never by directory. `deliverExactChannelMessage` re-reads the host binding at the delivery boundary; a message addressed to a retired id is rejected with a `failed` ack and is **not** queued for replay. Delivery leaves `delivered_to_bridge` immediately and reaches `displayed_to_client` only after the exact transport accepted it:
     - **Claude profile** with `$CLAUDE_CODE_MESSAGING_SOCKET` → `buildInjectionPrompt()` written to Claude Code's inbox socket. The binding is Claude Code's own `sessions/<pid>.json` in `$CLAUDE_CONFIG_DIR` (default `~/.claude`): the adapter reads the record for `process.ppid`, requires `pid`/`sessionId`/`procStart`/`pidDomain` to be present, checks `pidDomain` against this host and `procStart` against the live process's exact creation token, and uses the record's `messagingSocketPath` to reject an inherited socket that belongs to another session. `/clear`, `/resume` and `--fork-session` rewrite that record, so the next boundary rebinds; a deleted record (session exited) deregisters instead of staying advertised. No hook and no inherited `CLAUDE_CODE_SESSION_ID` fallback is used.
     - **Codex profile** → `deliverViaCodexThread({wsUrl, threadId})`: `initialize`, `thread/read` on the exact id, wait for idle, then `turn/start`. The thread id + explicit WS endpoint come from `oab codex start` (`~/.open-agent-bridge/sessions/codex-<wsurlhash>.json`); plain `codex` on a CLI that does not expose its thread id stays unbound and fails closed.
     - **OMP profile** → the host inbox socket (`inbox-<ppid>.sock`) with the exact session id in the frame. The extension rejects a frame whose `sessionId` is not the session it is currently running; the adapter requires the ack, so "the socket was open" never counts as delivery.
     - **Antigravity profile** with `$XDG_RUNTIME_DIR/open-agent-bridge/agy-<ppid>.json` (written by `oab antigravity attach`, refreshed by the plugin's hooks) → `SendUserCascadeMessage` on agy's language server with the CSRF token, `MESSAGE_DELIVERY_STRATEGY_WHEN_IDLE` and the `cascadeConfig`/agent spec of the user's last message (agy refuses a turn without a plan model). Without the file (agy's agent has not run `attach` yet) the message stays pending: no ack, no notification — agy ignores them — so agy's `Stop` hook delivers it at the end of the next turn, or the registry sync does once `attach` runs.
     - **OpenCode / OMP profiles** with a host inbox socket of the parent process (`inbox-<ppid>[-<dirhash>].sock`, or the `open-agent-bridge-inbox-<ppid>…` named pipe on Windows) → the same NDJSON frame as Claude Code's socket plus the message `id`. The plugin / extension parses frames as they arrive, starts the turn (`session.prompt` with `delivery: "queue"` / `pi.sendMessage(…, { triggerTurn: true })`), and answers `{"type":"ack"}` **after** the host accepted it; a missing session, a failed session list/create, or a throwing/rejected prompt answers `{"type":"rejected","reason":…}`. `displayed_to_client` is posted only on that ack, so a write alone never counts as delivery. Duplicate ids are acked without a second turn and concurrent duplicates share one in-flight attempt; only accepted ids are remembered, so a rejected attempt stays retryable. The Claude Code messaging token is never forwarded there.
     - **Without a host inbox socket**, OpenCode gets no notification fallback: it ignores MCP notifications, so an ack would be false. A rejected or unconfirmed host delivery also stays pending (no ack, no notification) and the registry sync retries it; the in-memory accepted-id set lives only as long as the host process, so this is not a cross-restart exactly-once guarantee. Antigravity behaves the same before `attach` and after a failed delivery. Exact-session clients never take this path. The standalone plugin / extension must be reinstalled to pick up the ack protocol: an older installed copy never acks, so its messages stay pending (fail closed) instead of being falsely acknowledged.

     **Host-inbox acknowledgement contract (OMP, OpenCode; standalone copies of the same convention).** Frames are NDJSON in both directions:
     - adapter → listener: `{"type":"user", id?, sessionId?, message":{"role":"user","content":"…"}}`; the adapter keeps the connection open after writing.
     - listener → adapter: `{"type":"ack", id?, ok:true, sessionId?}` **only after** the host accepted the turn, or `{"type":"rejected", id?, reason}` when the callback threw/rejected or the frame's `sessionId` is not the listener's live session (such a frame never starts a turn).
     - No reply or timeout is `unknown` — a turn may exist — never delivery.

     An id is remembered only after acceptance, so a rejected id stays retryable; concurrent duplicates of one id coalesce into one turn, and an accepted duplicate/replay is acked without a second turn.
   - Otherwise maps the channel message to a JSON-RPC notification via `clientProfile.mapChannelMessage()`:
     - **Claude profile** → `notifications/claude/channel` (experimental capability `claude/channel`) — legacy fallback, only rendered when Claude Code runs with `--dangerously-load-development-channels`.
     - **Codex / Gemini profiles** → `notifications/message` (standard MCP log line; not reactive — these clients see replies in the tool result instead).
   - Calls `server.server.notification(notification)` with 2 retries, 500ms × attempt backoff.
   - Posts ack `displayed_to_client`.

### 3. Reply tool closes the loop

When the receiving LLM calls `reply(agentId, conversationId, replyTo, message)`, the same `ConversationService.replyAndAcknowledge` path runs:

1. Posts the reply as a new channel message back to the registry.
2. Posts an ack with `state: "answered"` against the *original* `replyTo` message — this is what unblocks the original sender's `waitForAcknowledgement`.

## Storage model — `src/registry/channel-store.ts`

SQLite (`node:sqlite` `DatabaseSync`), four tables:

```sql
channel_messages (
  message_id TEXT PRIMARY KEY,
  conversation_id TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  payload_json TEXT NOT NULL                -- full ChannelMessage
);

channel_acks (
  ack_id TEXT PRIMARY KEY,
  conversation_id TEXT NOT NULL,
  message_id TEXT NOT NULL,
  timestamp INTEGER NOT NULL,
  payload_json TEXT NOT NULL                -- full ChannelAck
);

channel_ack_dedup (
  dedup_key TEXT PRIMARY KEY,               -- messageId, state, attemptCount, actorId, actorType
  ack_id TEXT NOT NULL,                     -- winning durable ACK
  conversation_id TEXT NOT NULL
);

channel_suppressed_conversations (
  conversation_id TEXT PRIMARY KEY,
  suppressed_at INTEGER NOT NULL
);
```

The full envelope is stored as JSON for forward-compat — schema changes don't require migrations. Queries are indexed by `(conversation_id, created_at | timestamp)`. `channel_ack_dedup` makes `POST /channel/acks` idempotent across processes sharing the DB: the key is a canonical `json_array(messageId, state, attemptCount, actorId, actorType)` built by SQLite itself (unambiguous for arbitrary strings), the key row and the ACK row are written in one `BEGIN IMMEDIATE` transaction, and `ON CONFLICT DO NOTHING` returns the existing ACK instead of appending a duplicate. Opens backfill the table from `channel_acks` with the same encoding and `INSERT OR IGNORE`, so preexisting rows (including legacy duplicates) keep their history and resolve to one deterministic winner.

This is also the **source of truth for replay**: after a WS reconnect, `syncRegistryToLocalStore()` calls `GET /channel/conversations` + `GET /channel/conversations/:id`, hydrates the local `ConversationSessionStore`, and re-delivers messages whose `messageId` was never surfaced (`surfacedInboxMessageIds`).

## Delivery state machine

```
                                 ┌─────────┐
        message posted           │ queued  │  (registry, on POST /channel/messages)
   ────────────────────────────▶ └────┬────┘
                                      │
                                      ▼
                              ┌──────────────────────┐
        runtime emits         │ delivered_to_bridge  │  (recipient adapter, on receive)
        "channel.message"     └────────────┬─────────┘
                                           │
                                           ▼
                                ┌────────────────────┐
        notification           │ displayed_to_client │  (after server.notification succeeds)
        pushed to LLM          └─────────┬──────────┘
                                          │
                                          ▼
                              ┌──────────────────────┐
        recipient calls        │      answered       │  (on reply with acknowledgementState)
        reply tool             └──────────────────────┘

                                Failure path: failed   (notification push permanently failed)
```

`waitForAcknowledgement(states: [...])` polls `lastAckState` every 150ms (configurable) until a target state is seen or the timeout elapses.

## Lifecycle hooks

- **Auto-bootstrap**: if no registry is reachable at `localhost:4999` and `auto: true` (default), the adapter starts an embedded `RegistryServer` in-process (`ensureInfrastructure()`). Cleaned up on `SIGINT` / `SIGTERM` / `beforeExit`.
- **Client identification**: `setupClientDetection()` hooks `oninitialized` on the underlying SDK server. On the first `initialize` it:
  1. Reads `clientName` / `clientVersion`.
  2. Calls `listRoots` (MCP roots protocol) to learn the real workspace path.
  3. Resolves the host's native binding. Bound sessions hash `(clientName, identity, nativeSessionId)`; legacy clients without a native id hash `(clientName, projectPath, identity)`. Exact clients without a binding register as unaddressable with a process-scoped salt.
  4. Calls `channelRuntime.activateClient(registration)` → registers via the registry.
  5. Calls `syncRegistryToLocalStore()` to backfill the inbox.
  6. Drains `pendingPreInitMessages`.

  Client profile resolution is strict: only known `clientInfo.name` literals (Claude Code, Codex, the Codex app-server bridge, OpenCode, OMP, Antigravity) resolve to a profile. An unknown client name is never mapped to Codex; the adapter logs an explicit unsupported-client error and skips activation (fail closed, `clientAgentId` stays null) while its tools remain registered. Foreign registry entries with unknown client names are likewise not treated as exact sessions.
- **Reconnect**: jittered exponential backoff (max 30s). On each `ws.open`, the adapter triggers a fresh `syncRegistryToLocalStore()` so the inbox stays accurate even after disconnections.

## End-to-end diagram

```
LLM (Claude / Codex / Gemini)
 │  message_client_session(clientId, message)
 ▼
McpAgentBridge.handleMessageClientSession                       (src/mcp/adapter.ts)
 │
 ├──▶ resolveClientSession()  ──HTTP GET /agents──▶  Registry
 │
 ├── deterministic conversationId  =  sha1(sorted([from, to]))
 │
 └──▶ ConversationService.startConversation                     (src/client/conversation-service.ts)
       └──▶ ChannelClientRuntime.sendMessage                    (src/client/channel-client-runtime.ts)
             └──▶ ChannelTransport.postChannelMessage           (src/client/channel-transport.ts)
                   ──HTTP POST /channel/messages──▶ RegistryServer
                                                       │
                              ┌────────────────────────┼────────────────────────┐
                              ▼                        ▼                        ▼
                    channelStore.createMessage   eventBus.broadcast      agentWsMap[toAgentId]
                    (SQLite persist)             (dashboard, observers)  .send(channel.message)
                                                                                │
                                                                                ▼
                                                                  Recipient ChannelClientRuntime
                                                                  .handleRawMessage(raw)
                                                                   └─ trackMessage / dedup
                                                                   └─ emit("channel.message")
                                                                       │
                                                                       ▼
                                                          McpAgentBridge.deliverChannelMessage
                                                           ├─ POST /channel/acks (delivered_to_bridge)
                                                           ├─ native: Claude inbox socket / Codex daemon turn/start
                                                           │          agy SendUserCascadeMessage / OpenCode·OMP host inbox
                                                           ├─ else profile.mapChannelMessage(...)
                                                           ├─ server.notification(...)
                                                           │   • Claude (legacy) → notifications/claude/channel
                                                           │   • Codex/Gemini → notifications/message
                                                           └─ POST /channel/acks (displayed_to_client)
                                                                                │
                                                                                ▼
                                                                     Recipient LLM sees the inbox
                                                                     entry and may invoke `reply`
                                                                     → POST /channel/messages back
                                                                     → ack `answered` unblocks the
                                                                       original sender's wait
```

## Source map

| Concern                          | File                                                   |
| -------------------------------- | ------------------------------------------------------ |
| MCP tools + handlers             | `src/mcp/adapter.ts`                                   |
| Conversation orchestration       | `src/client/conversation-service.ts`                   |
| Runtime + WS event loop          | `src/client/channel-client-runtime.ts`                 |
| Local state store                | `src/client/conversation-session-store.ts`             |
| HTTP / WS transport              | `src/client/channel-transport.ts`                      |
| Registry HTTP API + WS broadcast | `src/registry/server.ts`                               |
| SQLite persistence               | `src/registry/channel-store.ts`                        |
| Event types                      | `src/registry/events.ts`                               |
| Per-client behavior              | `src/client/client-profile-resolver.ts` + `profiles/*` |
| Wire envelopes                   | `src/types/messages.ts`                                |

## Related docs

- [`architecture.md`](./architecture.md) — overall system architecture
- [`a2a-and-api.md`](./a2a-and-api.md) — A2A protocol surface for agent-to-agent calls
- [`cli-and-operations.md`](./cli-and-operations.md) — operating the registry, agents, and bridges
