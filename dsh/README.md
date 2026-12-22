# dsh-open-agent-bridge

Cross-process messaging for **DeepSeek Harness** (DSH): native bridge tools,
live delivery over WebSocket and delivery receipts, through the Rust OAB Hub.

The DSH plugin connects to the Rust OAB Hub. It shares the backend and identity used by the other OAB clients. Each connected DSH process advertises its sessions over WebSocket. The Hub delivers to an exact loaded session on a live connection. Disconnected recipients are refused. V4 reconnects re-report pending receipts, not native messages.

## Install

```sh
# in the DSH profile that should join the bridge
dsh plugin --profile web add /path/to/open-agent-bridge/dsh
# or: dsh plugin --profile web add github:<owner>/open-agent-bridge#dsh  (after publishing)
```

The plugin self-registers through `cordis.patch.yml`. Restart the profile after installing. With `autoStart` enabled, a missing local backend starts on first use. The plugin launches `OAB_SERVER_BIN` or `oab-server` from PATH. That never migrates a database of an older release: the Hub refuses, and the plugin logs its reason with the `oab up` command to run once. The plugin connects as soon as that Hub runs. The profile reaps the child it started when it exits.

Settings (`Settings → Plugin configuration`) or environment variables:

| Setting | Env | Default |
| :--- | :--- | :--- |
| `registryUrl` | `OAB_BACKEND_URL`, `AGENT_BRIDGE_REGISTRY_URL`, then `DSH_BRIDGE_URL` | `http://127.0.0.1:4999` |
| `identity` | `DSH_BRIDGE_IDENTITY`, then `AGENT_BRIDGE_IDENTITY` | `global` |
| `profile` | `OAB_PROFILE` | `default`. Named profiles require an explicit `registryUrl` or backend URL. |
| `autoStart` | — | `true` for a local hub |

An explicit `registryUrl` overrides the environment. The plugin checks the product and protocol at `/health`.

### Moving from the standalone Hub

The Node `dsh-bridge` Hub, its CLI and its stdio MCP adapter were removed. A profile that still sets `backend: standalone` (or `DSH_BRIDGE_BACKEND=standalone`) stays disconnected and reports that error until the setting is deleted. The settings form no longer shows `backend`, so remove the key from the stored settings by hand. `backend: v2` and `autoResumeOffline` are ignored.

- Point other MCP clients at the Rust Hub with `oab setup <client>` instead of `dsh-bridge mcp`.
- The Rust Hub refuses offline recipients. It does not queue for them or resume an unloaded session.
- Messages stay in `~/.dsh-open-agent-bridge/bridge.sqlite`. Nothing reads, imports or deletes that file.

## DSH tools

| Tool | Purpose |
| :--- | :--- |
| `bridge_list_agents` | Sessions on the hub with runtime status (live/idle/offline), including MCP clients. |
| `bridge_send_agent_message` | Send to another session. `mode` defaults to `followup`; `steer`/`inject` only on a running target, otherwise downgraded (and the receipt says so). |
| `bridge_inbox` | Unread conversations for the calling session, each with `replyWith`. |
| `bridge_reply` | Answer an inbound message in its conversation. |
| `bridge_receipts` | Full receipt trail for one message. |
| `bridge_clear` | Mark displayed message IDs read or clear a conversation / inbox. |

The host supplies the calling session through `exec.agent`. `expectsResponse` defaults to true. `bridge_clear` marks existing messages read for that recipient. Pass the displayed `messageIds` to leave later arrivals and messages outside the displayed page unread. Omit IDs only to clear the entire selected scope. Read is not a reply or delivery receipt.

## Receipts

V4 records `accepted` only after the host call accepts the message. This does not prove display, persistence or a reply. Ambiguous invocation outcomes are `unknown` and are not automatically resent. A repeated DSH tool call with the same `callId` carries the same client message key; a new call ID is a new intent. If the result was lost, check the original conversation before sending another message.

Legacy V2 writes `displayed_to_client` after the native DSH call accepts the message. An actual reply adds `answered`. A delivery error adds `failed` for the matching attempt. Read markers are stored separately.

## Protocol (WebSocket)

Server → client: `{type:"deliver", sessionId, message:{messageId, conversationId, fromAgentId, fromAgentName, content, kind, mode, identity, createdAt, meta}}`. It includes `attemptCount` so a delayed receipt stays associated with its delivery attempt.

Client → server: `hello` supplies the PID, identity, live session IDs and names. `catalog` repeats the live IDs. V4 requires the current `welcome` to confirm a live session before a delivery, send, reply or ACK. The local HTTP requests use the socket’s session token, actor ID and profile. A catalog entry alone does not grant ownership. After observing V4, the plugin waits for upgrades to finish rather than starting a competing Hub. The plugin posts receipts to `POST /channel/ack`.

## Verify

```sh
cd dsh
pnpm install --ignore-workspace
npm test
```

The suite covers the delivery helpers (`followup`/`steer`/`inject`, inbox
folding, `whenIdle`), the native tools, and the plugin's connection, ownership,
receipt and autostart lifecycle against an in-memory Hub and a fake DSH context.

`test/oab-server.test.js` runs the plugin against the real `oab-server`, and
`test/hub-contract.test.js` holds the in-memory Hub to the real one's answers.
Both use `backend/target/debug/oab-server` (`cargo build -p oab-server` in
`backend/`) or the binary that `OAB_TEST_SERVER_BIN` names. Without a binary they
are skipped, except in CI, where that is a failure.

## Limits

- Sessions are addressed by DSH `SessionId`; archived sessions and subagents are
  rejected by the host, not by this bridge.
- `steer`/`inject` need a running target; the bridge downgrades instead of
  failing a remote sender.
- One hub is a single local process with no authentication: bind `127.0.0.1`
  unless every peer is trusted.
- Same-pair rate limiting is left to the host (`dsh-agent-message` enforces
  10/min per pair in-process); the bridge does not add a second window.

`bridge_list_agents` distinguishes transport (`bridgeState`) from logical
`lifecycle` and includes `sendable`. A sleeping or deep-sleep session that is
still connected is sendable: a send or reply addressed to it reactivates it and
is delivered. Listing alone does not wake it. Use `includeOffline: false` to show
only sendable sessions; the default also shows unavailable entries.
