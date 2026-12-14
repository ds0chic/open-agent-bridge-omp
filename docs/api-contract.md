# Open Agent Bridge V2 API & Parity Contract

All `oab-panel` UI buttons call `backend` HTTP `/api/v1/*` routes and map **1:1** to Agent-callable tools on both Streamable HTTP MCP (`POST /mcp`) and stdio MCP (`oab mcp start`).

## 1. Endpoints & Services

| Plane | Protocol | Endpoint | Purpose |
| :--- | :--- | :--- | :--- |
| Backend REST API | HTTP JSON | `http://127.0.0.1:4999/api/v1/*` | Decoupled panel, CLI, automation |
| Streamable HTTP MCP | JSON-RPC 2.0 | `http://127.0.0.1:4999/mcp` | Pure backend-only MCP access (see `tools/list`) |
| Realtime Event Stream | WebSocket | `ws://127.0.0.1:4999/api/v1/ws` & `/ws` | Panel updates, OAB `identify`, DSH `hello/catalog/deliver` |
| Tailscale Peer Mesh | HTTP JSON | `http://<tailscale-ip>:4999/api/v1/peer/*` | Zero-trust peer discovery, cross-device delivery, reply & status |
| V1 / Herdr Compat | HTTP JSON | `/health`, `/agents*`, `/channel/*`, `/client-session-metadata` | Legacy Herdr & V1 client compatibility |

## 2. Frontend <-> Backend <-> Agent 1:1 Parity Matrix

| Panel Control (`oab-panel`) | Backend REST Endpoint | MCP Tool Equivalent (`POST /mcp` & stdio) |
| :--- | :--- | :--- |
| 状态计数器 (`在线/替身/可恢复/待Attach/归档/HTTP MCP`) | `GET /api/v1/status` | `hub_status(identity?)` |
| Tailscale 跨机设备列表与探测 | `GET /api/v1/peers?refresh=` | `list_peers(refresh?)` |
| `🔄 刷新` / 会话矩阵过滤（含跨机） | `GET /api/v1/sessions?state=&includePeers=` | `find_sessions(query?, harness?, state?, view?, includeDropped?, includePeers?, peer?)` |
| 本机唤醒一条已打开的休眠路由 | `POST /api/v1/sessions/wake` | `wake_session(target, identity?)` (exact agentId, no process launch) |
| V1 Agent 注册列表 | `GET /agents` | `list_agents(skill?, project?, healthyOnly?, includeClients?)` |
| `✉ 发送` | `POST /api/v1/send` | `send(target \| sessionId, message, autoHeal?, expectsResponse?)`：只接受完整 agentId 或完整原生 session id；`autoHeal` 默认 false，离线目标明确失败 |
| `📢 广播给全部在线会话` | `POST /api/v1/send { broadcast: true }` | `send(broadcast=true, message)` |
| V1 项目/客户端直发 | `POST /channel/messages` | `message_client_session(clientId\|target\|project, message)` |
| `↩ 回复此线程` | `POST /api/v1/reply` | `reply(message, conversationId?, to?, agentId?, replyTo?)` |
| `⚡ 恢复桥` / `🩺 一键恢复全部掉线` | `POST /api/v1/heal` | `heal_session(target?, all?, gc?)` |
| `🧹 清理陈旧残留 (GC)` | `POST /api/v1/gc` | `heal_session(gc=true, all=false)` |
| `✎ 改备注` (`💾 保存`) | `POST /api/v1/sessions/metadata` | `manage_session(action="update", target, name?, remarks?)` |
| `✖ 移除` (`oab prune`) | `DELETE /api/v1/sessions/{target}` | `manage_session(action="remove", target)` |
| 本会话信息自改 (`stdio` / `HTTP`) | `POST /api/v1/sessions/metadata` | `session_info(name?, remarks?)` |
| 对话流 & `仅看未回复` / `显示已归档` | `GET /api/v1/conversations` | `channel_inbox(pendingOnly?, includeSuppressed?, conversationId?)` |
| `归档` / `清空全部会话` | `POST /api/v1/conversations/{id}/suppress` | `channel_clear(conversationId?, all?)` |
| `♻ 恢复归档` | `POST /api/v1/conversations/{id}/revive` | `channel_clear(conversationId, revive=true)` |
| `🔍 状态` | `GET /channel/messages/{cid}/{mid}/status` | `message_status(messageId, conversationId?)` |
| `↻ 重发` | `POST /channel/messages/{cid}/{mid}/resend` | `resend_message(messageId, conversationId?)` |
| Harness 接入矩阵诊断 | `GET /api/v1/harnesses` | `manage_connectors(action="list" \| "doctor")` |
| `⚡ 一键安装接入配置` | `POST /api/v1/harnesses/{id}/setup` | `manage_connectors(action="setup", harness, projectPath?, desktop?)` |
| 架构与精确寻址说明 | — | `agent_bridge_guide(topic?)` |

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
status response and `hub_status` are unchanged. The panel falls back to the
separate sessions request only if an older hub omits the field; `[]` is a real
empty result.

## Submission receipts

HTTP 201 and `ok: true` on send/reply mean the hub recorded the message, not
that a native client displayed it. The panel opts in with `?includeReceipt=true`
on `POST /api/v1/send` and `POST /api/v1/reply`. A direct response adds the
immediate `deliveryState`; a broadcast adds `failedCount` without changing
`sentCount` (recorded messages). Without this option, REST and MCP keep their
existing response shape. Older hubs may omit both receipt fields.

A failure known at submission keeps the draft, as does a failed archive revival.
Drafts are scoped by hub, identity and destination. A late receipt does not
switch the panel back to a previously selected thread on the same agent.
Later acknowledgements can still change the status. Inspect the original message
before any retry; the panel does not automatically submit a second copy.
If an explicit local resend records an attempt but the native route is already
gone at dispatch, the hub stores a failed receipt for that attempt and reports
HTTP 409 (an MCP error). A successful resend keeps the original response shape.

## Storage and runtime limits

V2 keeps its SQLite database in `registry-v2.sqlite` under `AGENT_BRIDGE_STATE_DIR` (default `~/.open-agent-bridge`). Leave V1's `registry.sqlite` in place. To migrate older records, stop the source writer, make a consistent SQLite backup to a separate V2 file and pass that file with `--db`. Opening schema version 0 builds conversation and expiry indexes and backfills ACK deduplication keys in one transaction. Newer unknown `user_version` values are rejected.

The CLI, stdio MCP adapter and panel resolve the backend from an explicit URL, then `OAB_BACKEND_URL`, then `AGENT_BRIDGE_REGISTRY_URL`, then the default loopback URL. `/health` identifies the Rust backend with `product = open-agent-bridge` and `protocolMajor = 2`. The optional DSH standalone daemon advertises a different product.

The conversation list accepts `limit` (default 50, maximum 200) and `offset` after identity, agent and archive filtering. `channel_inbox` exposes the same paging fields. MCP accepts at most 64 requests per HTTP batch. Native NDJSON lines and hub WS frames have a 1 MiB limit. A lagged event subscriber reconnects for a new snapshot. A resend requires a known pre-delivery failure on the original attempt and an online exact target.

DSH tools can pass `mode` (`followup`, `steer`, or `inject`) to `POST /api/v1/send`. The DSH delivery frame carries the mode and `attemptCount`. The plugin posts the native receipt with that attempt number. `GET /api/v1/sessions/{agent}/inbox?identity=…` lists up to 500 unread incoming messages. POST to the same URL with `{}` marks them read for that recipient, or supply `conversationId` to select one conversation. Schema version 2 stores these markers separately from delivery ACKs and upgrades existing version 1 databases in place.
