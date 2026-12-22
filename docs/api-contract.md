# Open Agent Bridge API & Delivery Contract

The examples use the default port. For a [named profile](hub-upgrade.md), substitute its port on every client. HTTP and stdio MCP share the tool surface, not the Hub's local administration privileges. Check `tools/list` and the selected Hub's capabilities before enabling an operation.

## 1. Endpoints & Services

| Plane | Protocol | Endpoint | Purpose |
| :--- | :--- | :--- | :--- |
| Backend REST API | HTTP JSON | `http://127.0.0.1:4999/api/v1/*` | Decoupled panel, CLI, automation |
| Streamable HTTP MCP | JSON-RPC 2.0 | `http://127.0.0.1:4999/mcp` | Pure backend-only MCP access (see `tools/list`) |
| Realtime Event Stream | WebSocket | `ws://127.0.0.1:4999/api/v1/ws` & `/ws` | Panel updates, OAB `identify`, OMP `hello/session.update`, DSH `hello/catalog/deliver` |
| Tailscale Peer Mesh | HTTP JSON | `http://<tailscale-ip>:4999/api/v1/peer/*` | Zero-trust peer discovery, cross-device delivery, reply & status |
| V1 / Herdr Compat | HTTP JSON | `/health`, `/agents*`, `/channel/*`, `/client-session-metadata` | Legacy Herdr & V1 client compatibility |

## 2. Panel, REST and MCP operations

| Panel Control (`oab-panel`) | Backend REST Endpoint | MCP Tool Equivalent (`POST /mcp` & stdio) |
| :--- | :--- | :--- |
| 状态计数器 (`在线/替身/可恢复/待Attach/归档/HTTP MCP`) | `GET /api/v1/status` | `hub_status(identity?)` |
| Tailscale 跨机设备列表与探测 | `GET /api/v1/peers?refresh=` | `list_peers(refresh?)` |
| `🔄 刷新` / 会话矩阵过滤（含跨机） | `GET /api/v1/sessions?state=&includePeers=` | `find_sessions(query?, harness?, state?, view?, includeDropped?, includePeers?, peer?)` |
| 本机唤醒一条已打开的休眠路由 | `POST /api/v1/sessions/wake` | — |
| V1 Agent 注册列表 | `GET /agents` | — |
| `✉ 发送` | `POST /api/v1/send` | `send(target \| sessionId, message, autoHeal?, expectsResponse?)`：只接受完整 agentId 或完整原生 session id；`autoHeal` 默认 false，离线目标明确失败 |
| `📢 广播给全部在线会话` | `POST /api/v1/send { broadcast: true }` | `send(broadcast=true, message)` |
| V1 项目/客户端直发 | `POST /channel/messages` | — |
| `↩ 回复此线程` | `POST /api/v1/reply` | `reply(message, conversationId?, to?, agentId?, replyTo?)` |
| `⚡ 恢复桥` / `🩺 一键恢复全部掉线` | `POST /api/v1/heal` | `heal_session(target?, all?, gc?)` |
| `🧹 清理陈旧残留 (GC)` | `POST /api/v1/gc` | `heal_session(gc=true, all=false)` |
| `✎ 改备注` (`💾 保存`) | `POST /api/v1/sessions/metadata` | `manage_session(action="update", target, name?, remarks?)` |
| `✖ 移除` (`oab prune`) | `DELETE /api/v1/sessions/{target}` | `manage_session(action="remove", target)` |
| 对话流 & `仅看未回复` / `显示已归档` | `GET /api/v1/conversations` | `channel_inbox(pendingOnly?, includeSuppressed?, conversationId?)` |
| `归档` / `清空全部会话` | `POST /api/v1/conversations/{id}/suppress` | — |
| `♻ 恢复归档` | `POST /api/v1/conversations/{id}/revive` | — |
| 暂停 / 取消暂停对话 | `POST /api/v1/conversations/{id}/pause`、`/resume` | — （只由人操作） |
| `🔍 状态` | `GET /channel/messages/{cid}/{mid}/status` | `message_status(messageId, conversationId?)` |
| `↻ 重发` | `POST /channel/messages/{cid}/{mid}/resend` | `resend_message(messageId, conversationId?)` |
| Harness 接入矩阵诊断 | `GET /api/v1/harnesses` | — |
| 安装可配置的 harness（面板仅项目级） | `POST /api/v1/harnesses/{id}/setup`；项目级安装须提供非空 `projectPath` | — |

DSH reads are not delivery receipts or replies. `GET /api/v1/sessions/{agent}/inbox?identity=…` returns at most 500 unread messages. To mark only displayed messages, POST their `messageIds` (at most 500; an empty list changes nothing) and optional `conversationId` to the same URL with `/read` before the query. Old Hubs do not support this operation: never fall back to the legacy POST on `/inbox`, which marks the whole scope read.

用户级安装请用当前用户的 CLI，按各 harness 支持的范围设置；DSH 插件由 DSH CLI 安装。`http-mcp` 直接使用 Hub 的 `/mcp`，无需安装，不写本地配置。

## Logical routing

For an already-open session, `lifecycle.state` is `active`, `sleeping` or `deep_sleep`.
A connection can remain healthy and idle while its inbound route is suspended.
Use `state` to request a single tier and `view="pick"` on MCP for compact results.
See [lifecycle and smoke tests](session-lifecycle.md). [Fresh CLI launch](launch-cli.md)
is terminal-only, never an agent tool.

## Local refresh

`GET /api/v1/status?identity=…&includeSessions=true` adds a `sessions` array to the
normal status object, using the same local discovery as the counters. It is the
unfiltered local list, including dropped sessions, not a peer scan. The default
status response does not require that list. The panel coalesces updates
with a 150 ms debounce. `[]` is an empty list; a maintenance response is
not. Controls depend on the current snapshot and advertised capabilities.

## V4 sessions and request retries

OMP sends `hello` on `/ws` with `protocolVersion: 4`, `client: omp`, profile, identity, native `sessionId` and increasing `sessionEpoch`. `hello_ok` returns the bound agent ID and session token. Use `session.update` for changes. A higher epoch replaces the old connection (close code 4001). The Hub pings every 15 seconds and expects a matching Pong within 10 seconds. DSH registers its own live catalog.

For session-bound HTTP calls send `X-OAB-Agent-Id` and `X-OAB-Session-Token` together, without a browser `Origin`. For non-ASCII IDs use `X-OAB-Agent-Id-Encoded` (percent-encoded UTF-8) **instead of** the plain ID. The Hub checks the current owner and actor scope; `X-OAB-Profile`, if supplied, must match. Legacy anonymous calls cannot claim a live registered V4 actor. Never log session or delivery tokens.

For a direct send or reply, keep **one key per user intent** across transport retries:

- REST `POST /api/v1/send` or `/api/v1/reply`: `X-OAB-Client-Message-Id` or JSON `clientMessageId`.
- MCP `send` or `reply`: that header for a single request, or `params._meta.clientMessageId` per call. For a batch, put each key on its own call, not in a shared header. Keys are optional, not public tool arguments.
- CLI `send` or `ask`: `--client-message-id`, not with `--broadcast`.

For keyed submissions, the Hub records the scoped request and message together in SQLite. An exact repeat for the same identity and actor returns the original message without a second dispatch. Reusing the key for another intent is a conflict. A fresh key is a new request, not a recovery mechanism.

## Submission receipts

HTTP 201 and `ok: true` on send/reply mean the hub recorded the message, not
that a native client displayed it. The panel opts in with `?includeReceipt=true`
on `POST /api/v1/send` and `POST /api/v1/reply`. A direct response adds the
immediate `deliveryState`; a broadcast adds `failedCount` without changing
`sentCount` (recorded messages). Older Hubs may omit these fields. A recorded submission is not proof of native delivery.

A failure known at submission keeps the draft, as does a failed archive revival.
Drafts are scoped by hub, identity and destination. A late receipt does not
switch the panel back to a previously selected thread on the same agent.
Later acknowledgements can still change the status. Inspect the original message
before any retry; the panel does not automatically submit a second copy.
If an explicit local resend records an attempt but the native route is already
gone at dispatch, the hub stores a failed receipt for that attempt and reports
HTTP 409 (an MCP error). A successful resend keeps the original response shape.

## OMP receipt boundaries

A `channel.message` identifies the conversation, message, attempt, target native session, session epoch and delivery token. ACKs carry the **original** attempt, session epoch, actor, native session and delivery proof, even when retried via `POST /channel/ack` after the same owner reconnects with fresh credentials. A successful write and a proof-equivalent retry return 200. Matching IDs alone are insufficient: actor type, state, detail, refusal and native evidence must agree. Invalid fields return 400, invalid credentials 401/403, and conflicting attempts, evidence or a mismatched request profile 409.

- `accepted` means the receiver owns the work. A queued `followUp`, a successful `sendMessage` call and a WebSocket write do **not** prove native insertion.
- `native_inserted` requires one matching native entry on the original branch, with the expected delivery key (`messageId:attempt`), origin and anchor. It does not prove a disk flush, display or an answer. A changed branch can keep the same session ID.
- On reconnect the extension retries pending evidence, not the native action. Treat ambiguous outcomes as unknown. Do not blindly resend after a timeout, disconnect or cancellation. Inspect `message_status` first.

Delivery is at-least-once only within the supported retry scope, **not** exactly-once across a process crash. Explicit `resend_message` requires `resendable: true`, a known pre-native failure and the exact online target; it increments the attempt. Expiry closes a pending obligation, not a delivery attempt. Other connectors retain their own receipt semantics.

## Storage and runtime limits

[SQLite migration](../backend/crates/oab-store/MIGRATION.md) and [maintenance](hub-upgrade.md) are separate from the public API version. `GET /health` retains `product: open-agent-bridge` and `protocolMajor: 2`; the nested `hub.protocol` is 4 and `hub.schema` is the database schema, 6. During startup or drain, HTTP 503 is not a ready Hub. Local Hub clients bypass environment proxies for loopback traffic.

The conversation list accepts `limit` (default 50, maximum 200) and `offset` after identity, agent and archive filtering. `channel_inbox` exposes the same paging fields. MCP accepts at most 64 requests per HTTP batch. Native NDJSON lines and hub WS frames have a 1 MiB limit. A lagged event subscriber reconnects for a new snapshot.

## Turn limit, pause and resume

`multiTurn=true` lets replies ask back (`expectsResponse=true`) until `maxTurns` (default 20, at most 200). The limit ends one exchange, not the conversation. At the limit a further question gets HTTP 409 and the conversation is paused, but a last `reply` without `expectsResponse` still goes through. A `send` without `multiTurn` or `maxTurns` starts a new task: it does not count, it resets the count, and asking back needs `multiTurn` again. A higher `maxTurns` does not lift a limit that was reached.

A person can pause any conversation, and only a person should resume it:

```powershell
oab conversations list --paused          # full IDs, participants and the reason; add --json for all fields
oab conversations pause <conversationId>
oab conversations resume <conversationId>
```

`--identity`, `--profile` and `--backend-url` work as in the other commands. The panel and `POST /api/v1/conversations/{id}/pause` or `/resume` (`?identity=`) do the same. Both reset the turn count. An ID that this identity does not have is a 404. An old database can hold one ID in two identities; only the identity that has the turn count and pause may change them, the other gets a 409.

| Route | A person paused it | The turn limit paused it |
| :--- | :--- | :--- |
| `send`, also with `multiTurn` | 409 | A plain send is a new task and lifts the pause. With `multiTurn` or `maxTurns`: 409 |
| `reply` | 409 | The last answer goes through and the pause stays. A question back: 409 |
| Message or reply from a peer Hub | 409 to that Hub | As `send` and `reply` |
| `send` with `broadcast=true` | Each copy is a plain send in its recipient's conversation. Paused recipients are left out | Lifts the pause |
| `resend_message`, or a peer's retry | 409 | Allowed: it repeats a message that was already admitted. It does not count and the pause stays |
| `POST /channel/messages` (V1) | 409 | Allowed, and the pause stays. V1 has no turns |

- A broadcast response lists recipients that were left out in `skipped`, each with `targetAgentId`, `conversationId` and `error`. Without such recipients the field is absent. They are not in `sentCount`. If nobody is left, as with an explicit `conversationId` that is paused, the broadcast is a 409 and nothing is stored. Repeating a keyed broadcast returns its recorded copies with `"replayed": true` and without `skipped`: the Hub does not store who was left out, so only the first response says it. It does not send to them later.
- The Hub checks the pause again in the transaction that stores the message or the new attempt. Once a pause is confirmed, nothing more is stored.
- A pause does not recall a message that was stored before it. Its delivery and receipts continue, and it can still be read in the inbox. The Hub never redelivers by itself, not on a reconnect either. An exact retry of a keyed request still returns the original message.
- A pause belongs to one Hub. A peer Hub learns of it from the 409. The resume command in that answer must be run on the device that has the pause.

`GET /api/v1/conversations`, `/api/v1/conversations/{id}` and their `/channel` counterparts carry `control` with `paused`, `pauseReason` (`person` or `limit`), `multiTurn`, `maxTurns` and `turnCount`. Only Hubs before 2.5.0 leave `control` out. A pause without `pauseReason` comes from Hub 2.4.0 or older and counts as a person's. Event subscribers get `channel.conversation.paused` and `channel.conversation.resumed`, also when the turn limit pauses a conversation and a new task lifts that pause.

## DSH delivery

DSH tools can pass `mode` (`followup`, `steer`, or `inject`) to `POST /api/v1/send`. MCP `send` also accepts `mode` for a single connected local DSH target (no broadcast, peer target, or auto-heal); omitting it retains normal routing. The DSH delivery frame carries the mode and `attemptCount`. The plugin posts the native receipt with that attempt number. `GET /api/v1/sessions/{agent}/inbox?identity=…` lists up to 500 unread incoming messages. POST to the same URL with `{}` marks them read for that recipient, or supply `conversationId` to select one conversation. Read markers are stored separately from delivery ACKs.
