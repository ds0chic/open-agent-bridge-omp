# Harness Connectors: Why OAB Is Not an Ordinary MCP Server

Standard MCP servers run **passively**: the LLM client calls a tool and reads a response. When a coding agent finishes a turn and sits idle, an ordinary stdio or HTTP MCP server has no protocol hook to wake that model up and inject an incoming peer message.

Open Agent Bridge therefore separates:
- **Tool Plane**: Shared MCP surface (`POST /mcp` on `oab-server`, plus `oab mcp start` stdio bridge).
- **Wake & Session-Binding Plane**: Each Harness uses its own native wake channel modeled by `HarnessConnector`.

## Connector Modes Matrix

| Harness ID | Display Name | Mode (`ConnectorMode`) | Pure MCP Sufficient? | Wake & Binding Mechanism | Setup / Entry Command |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `http-mcp` | Direct Backend HTTP MCP | `backend_http_mcp_only` | **Yes (Orchestrators)** | Headless backend `POST /mcp`; active controllers/scripts call tools without a local wake pipe | Connect client to `http://127.0.0.1:4999/mcp` |
| `claude` | Claude Code | `child_env_socket` | No | Reads `CLAUDE_CODE_MESSAGING_SOCKET` + `<pid>.json` sidecar; wakes idle session via Windows Named Pipe / UDS | `oab setup claude --project <dir>` |
| `omp` | OMP (`oh-my-pi`) | `direct_ws_plugin` | No | Extension registers the live session on `/ws`, calls `/mcp` directly and submits `followUp` via `sendMessage` with `triggerTurn` | `oab setup omp` |
| `opencode` | OpenCode | `host_plugin_pipe` | No | Host plugin opens a project-scoped `open-agent-bridge-inbox-<pid>-<hash>` pipe and calls `session.prompt` (2.x) or `session.promptAsync` (1.x) | `oab setup opencode` |
| `antigravity` | Antigravity (`agy`) | `hook_handshake_rpc` | No | `SessionStart`/`Stop` hooks and one `antigravity attach` per process; wakes via `SendUserCascadeMessage`. See [below](#antigravity) | `oab setup antigravity` (CLI) or `oab setup antigravity --desktop` |
| `codex` | Codex CLI | `daemon_wrapper_ws` | No | Starts `codex app-server --listen ws://...`, binds exact `threadId` (`codex-<sha>.json`), wakes via WS `turn/start` | `oab setup codex --project <dir>`, then `oab wrap codex` |
| `grok` | Grok CLI | `leader_acp_stdio` | No | Reads `GROK_SESSION_ID` and sends ACP `session/prompt` through the shared leader. Without `use_leader = true` delivery fails | `oab setup grok` (turns leader mode on), then restart Grok |
| `dsh` | DSH | `direct_ws_plugin` | No | Connects directly to `ws://127.0.0.1:4999/ws` with `hello` / `catalog`, accepts live `deliver` frames. Offline delivery is refused and reconnecting does not replay messages | Enable the bridge plugin; see [`dsh/README.md`](../dsh/README.md) |

The OMP extension reads `mcp.json` from the directory containing its installed `extensions/` folder. `oab setup omp --project <dir>` pairs a project extension with that project's HTTP configuration. The entry is disabled for OMP's native loader (`enabled: false`, `disabled: true`); the extension uses the URL, profile and optional identity itself. It starts no MCP child. Reinstall once in the same scope and restart OMP when converting an old configuration. See [profile selection](hub-upgrade.md) and [receipt semantics](api-contract.md).

## Claude Code and Codex

Claude Code needs no hooks. The stdio server reads `sessions/<pid>.json` in the Claude configuration directory, checks the process identity, and follows `/clear`, `/resume` and forks from there.

Codex receives messages only through `oab wrap codex`, which runs the app-server and binds the exact thread. See [Codex launch](launch-codex.md). The wrapper passes the profile and Hub URL to the thread, not `AGENT_BRIDGE_IDENTITY`. Set another namespace with `oab setup codex --project <dir> --identity <name>`, or start a new thread with `oab launch codex --identity <name>`.

## Antigravity

The language server starts a turn only for a caller with its CSRF token, and Antigravity gives that token only to commands its own agent runs. So the agent must run the attach command once:

1. `oab setup antigravity` installs the plugin for the `agy` CLI. Add `--desktop` for the desktop app. Restart Antigravity.
2. At the start of a conversation the `SessionStart` hook asks the agent to run `open-agent-bridge antigravity attach`. For a named profile, use the exact command the hook shows.
3. One attach covers the whole Antigravity process. The hooks then record each further conversation under its own `cascadeId`, and earlier ones stay online.
4. After a restart, attach again. The `Stop` hook also asks for it once, and it reminds the agent of messages that still wait for an answer.

Subagent conversations are not registered. When several conversations are open, each one passes its own ID as `fromAgentId`; the hook tells the agent which ID that is.

The runtime directory holds `agy-ls-<pid>.json` (address and token) and `agy-session-<pid>-<id>.json` (one per conversation). Treat them as secrets.

## Pluggable Extensibility

Adding a new coding agent harness requires implementing a single `HarnessConnector` trait module in `backend/crates/oab-connectors/src/` and registering it in `ConnectorRegistry::new()`. The REST harness catalog, `oab doctor`, and the panel expose the descriptor. Setup uses the CLI or, for supported project installs, the panel; no MCP tool installs connectors.
