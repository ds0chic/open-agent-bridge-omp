# dsh-open-agent-bridge

Cross-process messaging for **DeepSeek Harness** (DSH): MCP tools, WebSocket
routing, delivery receipts and SQLite persistence.

The DSH plugin connects to the Rust OAB Hub by default. The existing settings value `v2` selects this API for both V2 and V4. It shares the backend and identity used by the other OAB clients. Each connected DSH process advertises its sessions over WebSocket. The Hub delivers to an exact loaded session on a live connection. Disconnected recipients are refused. V4 reconnects re-report pending receipts, not native messages.

Choose `backend: standalone` for a separate DSH-only deployment. The included `dsh-bridge` CLI and stdio adapter target this Node service, which supports offline queuing and detailed DSH inbox transitions.

## Install

```sh
# in the DSH profile that should join the bridge
dsh plugin --profile web add /path/to/open-agent-bridge/dsh
# or: dsh plugin --profile web add github:<owner>/open-agent-bridge#dsh  (after publishing)
```

The plugin self-registers through `cordis.patch.yml`. Restart the profile after installing. With `autoStart` enabled, a missing local backend starts on first use. V2 launches `OAB_SERVER_BIN` or `oab-server` from PATH. Standalone mode launches the bundled Node daemon. The profile reaps the child it started when it exits.

Settings (`Settings → Plugin configuration`) or environment variables:

| Setting | Env | Default |
| :--- | :--- | :--- |
| `backend` | `DSH_BRIDGE_BACKEND` | `v2` |
| `registryUrl` | V2 checks `OAB_BACKEND_URL`, `AGENT_BRIDGE_REGISTRY_URL`, then `DSH_BRIDGE_URL`. Standalone uses `DSH_BRIDGE_URL`. | V2 `http://127.0.0.1:4999`, standalone `http://127.0.0.1:7517` |
| `identity` | `DSH_BRIDGE_IDENTITY`, then `AGENT_BRIDGE_IDENTITY` | `global` |
| `profile` | `OAB_PROFILE` (Rust Hub) | `default`. Named profiles require an explicit `registryUrl` or backend URL. |
| `autoStart` | — | `true` for a local hub |
| `autoResumeOffline` | — | `true` (resume an unloaded target before delivery) |

An explicit `registryUrl` overrides the environment. The plugin checks the selected product and protocol at `/health`. Standalone stores data in `~/.dsh-open-agent-bridge/bridge.sqlite` by default. Each service has its own sessions, messages and database.

### Standalone MCP client config

```json
{
	"mcpServers": {
		"dsh-open-agent-bridge": {
			"command": "node",
			"args": ["<repo>/dsh/bin/dsh-bridge.js", "mcp"],
			"env": { "DSH_BRIDGE_URL": "http://127.0.0.1:7517" }
		}
	}
}
```

Add the same block to `.mcp.json` (Claude Code), `.omp/mcp.json` (OMP) or
`~/.codex/config.toml` (`codex mcp add`). The adapter registers itself as
`mcp-<pid>`, so DSH agents can message it and it can message them.

## Standalone CLI

```sh
dsh-bridge serve [--host 127.0.0.1] [--port 7517] [--db <path>]
dsh-bridge status | agents
dsh-bridge send <to> <message> [--from <id>] [--mode followup|steer|inject]
dsh-bridge inbox <agentId> [--limit 25]
dsh-bridge read <agentId> [conversationId]
dsh-bridge receipts <messageId>
```

## DSH tools

| Tool | Purpose |
| :--- | :--- |
| `bridge_list_agents` | Sessions on the hub with runtime status (live/idle/offline), including MCP clients. |
| `bridge_send_agent_message` | Send to another session. `mode` defaults to `followup`; `steer`/`inject` only on a running target, otherwise downgraded (and the receipt says so). |
| `bridge_inbox` | Unread conversations for the calling session, each with `replyWith`. |
| `bridge_reply` | Answer an inbound message in its conversation. |
| `bridge_receipts` | Full receipt trail for one message. |
| `bridge_clear` | Mark displayed message IDs read (V2), or clear a conversation / inbox. |

The host supplies the calling session through `exec.agent`. In V2, `expectsResponse` defaults to true. `bridge_clear` marks existing messages read for that recipient. Pass the displayed `messageIds` to leave later arrivals and messages outside the displayed page unread. Omit IDs only to clear the entire selected scope. Read is not a reply or delivery receipt.

## Receipts

V4 records `accepted` only after the host call accepts the message. This does not prove display, persistence or a reply. Ambiguous invocation outcomes are `unknown` and are not automatically resent. A repeated DSH tool call with the same `callId` carries the same client message key; a new call ID is a new intent. If the result was lost, check the original conversation before sending another message.

Legacy V2 writes `displayed_to_client` after the native DSH call accepts the message. An actual reply adds `answered`. A delivery error adds `failed` for the matching attempt. Read markers are stored separately. The following states belong to the standalone service.

| State | Meaning |
| :--- | :--- |
| `queued` | Stored in SQLite; no live session/process can take it yet. |
| `routed` | Pushed to the owning DSH process (or parked in an MCP client's inbox). |
| `accepted` | The plugin called `followup`/`steer`/`inject`; the native message id is in the detail. |
| `claimed` | The target's inbox log shows the message removed by a splice (a turn took it). |
| `settled` | The target agent reached quiescence (`agent.whenIdle()`). |
| `read` | The inbox view consumed it. |
| `failed` / `discarded` | Native delivery rejected, or the inbox cancelled it. |

`claimed`/`accepted` are transport evidence — they do not prove the agent read,
answered, or finished the task. `settled` means the agent went idle, not that the
answer was good.

## Protocol (WebSocket)

Server → client: `{type:"deliver", sessionId, message:{messageId, conversationId, fromAgentId, fromAgentName, content, kind, mode, identity, createdAt, meta}}`. V2 also includes `attemptCount` so a delayed receipt stays associated with its delivery attempt.

Client → server: `hello` supplies the PID, identity, live session IDs, resumable catalog, names and projects. V4 requires the current `welcome` to confirm a live session before a delivery, send, reply or ACK. The local HTTP requests use the socket’s session token, actor ID and profile. A catalog entry alone does not grant ownership. After observing V4, the plugin waits for upgrades to finish rather than starting a competing Hub. The plugin posts Rust Hub receipts to `POST /channel/ack` and standalone receipts to `POST /channel/acks`.

## Verify

```sh
cd dsh
pnpm install --ignore-workspace
node --test test/
```

The suite covers the SQLite store, ranking of receipts, WS routing/queueing,
identity isolation, the delivery helpers (`followup`/`steer`/`inject`, inbox
folding, `whenIdle`), the plugin against a fake DSH context (including offline
resume), and a spawned MCP adapter driven over stdio.

## Limits

- Sessions are addressed by DSH `SessionId`; archived sessions and subagents are
  rejected by the host, not by this bridge.
- `steer`/`inject` need a running target; the bridge downgrades instead of
  failing a remote sender.
- Resume uses the default model, like `dsh-agent-message`.
- One hub is a single local process with no authentication: bind `127.0.0.1`
  unless every peer is trusted.
- Same-pair rate limiting is left to the host (`dsh-agent-message` enforces
  10/min per pair in-process); the bridge does not add a second window.


In V2, `bridge_list_agents` distinguishes transport (`bridgeState`) from logical
`lifecycle` and includes `sendable`. Use `includeOffline: false` to show only
sendable sessions; the default also shows sleeping, deep-sleep, and unavailable
entries.
A sleeping session can still have an online transport, but listing and sending
do not wake it.
