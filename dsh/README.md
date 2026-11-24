# dsh-open-agent-bridge

Cross-process messaging for **DeepSeek Harness** (DSH): MCP tools, WebSocket
routing, delivery receipts and SQLite persistence.

`dsh-agent-message` already lets sessions inside **one** DSH process message each
other. This package makes the same thing work **across processes** (two `dsh`
windows, a web profile plus a CLI session, several machines sharing a hub) and
exposes the network to non-DSH agents over MCP.

```
   Claude Code / OMP / Codex ──MCP stdio──┐
                                          v
   DSH process A ──WS──►  dsh-bridge hub :7517  ◄──WS── DSH process B
     session 1                HTTP + WS                 session 3
     session 2               SQLite + ACKs              session 4
                                    ▲
                                    └── dsh-bridge CLI (send / inbox / receipts)
```

## What it provides

| Requirement | How |
| :--- | :--- |
| **MCP** | `dsh-bridge mcp` is a stdio MCP server with `agent_bridge_guide`, `list_agents`, `message_client_session`, `channel_inbox`, `reply`, `channel_receipts`, `channel_clear`. Zero SDK dependency, newline-delimited JSON-RPC. |
| **WebSocket routing** | Every DSH process holds one socket. A message goes to the live session, else to a process whose catalog contains that session (which resumes it), else it waits. Broadcast reaches every other session in the same identity. |
| **Message receipts** | `queued → routed → accepted → claimed → settled`, plus `read`, `failed`, `discarded`. Each hop is one append-only row; `dsh-bridge receipts <id>` shows the trail. |
| **SQLite persistence** | `node:sqlite` (Node 24 built-in): sessions, conversations, messages, acks. A message for an offline session survives restarts and is delivered when a process that can resume it connects. |
| **Native session control** | `agent.followup()` (default), `agent.steer()` and `agent.inject()` on a running target; `agent.whenIdle()` marks the delivery settled. |

## Install

```sh
# in the DSH profile that should join the bridge
dsh plugin --profile web add /path/to/open-agent-bridge/dsh
# or: dsh plugin --profile web add github:<owner>/open-agent-bridge#dsh  (after publishing)
```

The plugin self-registers through `cordis.patch.yml`. It starts the hub on first
use (`127.0.0.1:7517`) unless one is already healthy, then every live session
joins automatically. A hub it starts is owned by that profile: the plugin stops
and reaps it when the plugin is disposed (profile exit), while an already-healthy
external/standalone hub is never stopped. With `autoStart: false` the plugin
never spawns one. Restart the profile after installing.

Settings (`Settings → Plugin configuration`) or environment variables:

| Setting | Env | Default |
| :--- | :--- | :--- |
| `registryUrl` | `DSH_BRIDGE_URL` | `http://127.0.0.1:7517` |
| `identity` | `DSH_BRIDGE_IDENTITY` | `global` |
| `autoStart` | — | `true` (spawn the hub when it is down) |
| `autoResumeOffline` | — | `true` (resume an unloaded target before delivery) |

### Hub isolation (operational consequence)

`dsh-bridge` runs its **own** hub, separate from the root `open-agent-bridge`
registry: default `http://127.0.0.1:7517` (override with `--registry-url` /
`DSH_BRIDGE_URL` or the plugin's `registryUrl` setting) and SQLite at
`~/.dsh-open-agent-bridge/bridge.sqlite` (override `serve --db <path>`). The root
hub's `:4999` registry, identities, agent lists and channel receipts are **not
shared** with this one, and messages do not cross between them. Point every peer
— DSH plugins, MCP clients and the CLI — at the same service, and never run two
hubs against one database. There is no silent dual-registry or pretend
interoperability: configure the bridge you intend to use.

### MCP client config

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

## CLI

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
| `bridge_clear` | Mark conversations read (all, or one). |

The calling session always comes from `exec.agent`, never from a parameter, so a
session cannot spoof another sender.

## Receipts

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

Server → client: `{type:"deliver", sessionId, message:{messageId, conversationId,
fromAgentId, fromAgentName, content, kind, mode, identity, createdAt, meta}}`,
`{type:"ping"}`, `{type:"welcome"}`.

Client → server: `hello` (pid, identity, `sessions` = live ids, `catalog` = every
session this process can resume, names/projects), `catalog` updates, `ack`
(`messageId`, `state`, `detail`), `pong`.

Identity is a hard wall: routing, inbox and receipts are all scoped by it.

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
