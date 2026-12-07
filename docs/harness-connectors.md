# Harness Connectors: Why OAB Is Not an Ordinary MCP Server

Standard MCP servers run **passively**: the LLM client calls a tool and reads a response. When a coding agent finishes a turn and sits idle, an ordinary stdio or HTTP MCP server has no protocol hook to wake that model up and inject an incoming peer message.

Open Agent Bridge V2 therefore separates:
- **Tool Plane**: Unified 15-tool MCP surface (`POST /mcp` on `oab-server`, plus `oab mcp start` stdio bridge).
- **Wake & Session-Binding Plane**: Each Harness uses its own native wake channel modeled by `HarnessConnector`.

## Connector Modes Matrix

| Harness ID | Display Name | Mode (`ConnectorMode`) | Pure MCP Sufficient? | Wake & Binding Mechanism | Setup / Entry Command |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `http-mcp` | Direct Backend HTTP MCP | `backend_http_mcp_only` | **Yes (Orchestrators)** | Headless backend `POST /mcp`; active controllers/scripts call tools without a local wake pipe | Connect client to `http://127.0.0.1:4999/mcp` |
| `claude` | Claude Code | `child_env_socket` | No | Reads `CLAUDE_CODE_MESSAGING_SOCKET` + `<pid>.json` sidecar; wakes idle session via Windows Named Pipe / UDS | `oab setup claude --project <dir>` |
| `omp` | OMP (`oh-my-pi`) | `host_plugin_pipe` | No | Host TS extension opens `open-agent-bridge-inbox-<pid>` pipe, tracks `omp-session-<pid>.json`, injects turns via `sendMessage` with `triggerTurn` | `oab setup omp` |
| `opencode` | OpenCode | `host_plugin_pipe` | No | Host plugin opens a project-scoped `open-agent-bridge-inbox-<pid>-<hash>` pipe and uses `session.promptAsync` | `oab setup opencode` |
| `antigravity` | Antigravity (`agy`) | `hook_handshake_rpc` | No | `SessionStart`/`Stop` hooks + `oab antigravity attach` capture dynamic `language_server` port & CSRF (`agy-<pid>.json`) for `SendUserCascadeMessage` | `oab setup antigravity --desktop` |
| `codex` | Codex CLI | `daemon_wrapper_ws` | No | Starts `codex app-server --listen ws://...`, binds exact `threadId` (`codex-<sha>.json`), wakes via WS `turn/start` | `oab setup codex && oab wrap codex` |
| `grok` | Grok CLI | `leader_acp_stdio` | No | Reads `GROK_SESSION_ID` + leader metadata (`GROK_HOME` leader metadata) and routes ACP `session/prompt` | `oab setup grok --project <dir>` |
| `dsh` | DSH Daemon | `direct_ws_plugin` | No | Connects directly to `ws://127.0.0.1:4999/ws` with `hello` / `catalog`, accepts live `deliver` frames. Offline delivery is refused and reconnecting does not replay messages | Enable the bridge plugin with `backend: v2` (default). Select `standalone` explicitly for the DSH-only daemon |

The OMP extension reads `mcp.json` from the directory containing its installed `extensions/` folder. Global installation uses the profile's command and working directory for every project. `oab setup omp --project <dir>` pairs a project extension with that project's configuration. The child receives the active workspace in `AGENT_BRIDGE_PROJECT`.

## Pluggable Extensibility

Adding a new coding agent harness requires implementing a single `HarnessConnector` trait module in `backend/crates/oab-connectors/src/` and registering it in `ConnectorRegistry::new()`. The backend API, HTTP MCP `manage_connectors`, `oab doctor`, `oab setup`, and `oab-panel` Tab 3 automatically surface the new harness descriptor, limitations, setup button, and self-healing logic.
