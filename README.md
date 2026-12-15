# Open Agent Bridge V2

Unified, frontend/backend-separated Rust multi-agent bridge, self-healing hub, and multi-harness MCP gateway.

> This is a fork of [kevinArgueta96/open-agent-bridge](https://github.com/kevinArgueta96/open-agent-bridge) (MIT), rewritten in Rust, with OMP, Grok Build, exact native-session routing, and a [Herdr](integrations/herdr/) terminal layer.

## Key Capabilities

1. **Strict Backend / Frontend Separation (Backend-Only Mode Supported)**:
   - `backend/` (`oab-server.exe`, `oab.exe`, `open-agent-bridge.exe`) compiles with **zero GUI dependencies**.
   - Run `oab-server.exe --headless --port 4999` (or `oab up`) on servers, headless terminals, or orchestrators to expose REST `/api/v1/*`, V1/Herdr compat, WebSocket `/ws`, and **Streamable HTTP MCP (`POST /mcp`)**.
   - `frontend/` (`oab-panel.exe`) is a standalone `egui` desktop panel communicating solely via HTTP/WS and can switch target backend URLs at runtime (`--backend-url`).
2. **100% Frontend <-> Backend <-> Agent Parity**:
   - Every control and button in `oab-panel` maps 1:1 to an `/api/v1/*` backend route and an Agent-callable MCP tool on both `POST /mcp` and `oab mcp start` (`hub_status`, `find_sessions`, `wake_session`, `send`, `reply`, `heal_session`, `manage_session`, `channel_inbox`, `channel_clear`, `message_status`, `resend_message`, `manage_connectors`).
3. **Explicit Tool Plane vs. Wake Plane Across 7 Harnesses + Pure HTTP MCP**:
   - Supports `claude`, `omp`, `opencode`, `antigravity`, `codex`, `grok`, `dsh`, plus `http-mcp` for pure backend orchestration.
   - Prevents Windows PID reuse false positives via OS process creation timestamps (`FILETIME`) and host executable validation.

## Already-open sessions and fresh CLI launches

[Routing lifecycle](docs/session-lifecycle.md): after 180 minutes without observable OAB activity an open session sleeps; after 7 days it enters deep sleep. Use `oab discover --state sleeping` (or `deep_sleep`), then `oab wake <exact-agentId>`. MCP: `find_sessions(state="sleeping", view="pick")` → `wake_session(target="<agentId>")` → explicit `send`. No replay, history restore or native process termination.

[New CLI](docs/launch-cli.md): `oab launch claude`, `oab launch codex` or `oab launch omp` from a local operator terminal. OpenCode V2 requires explicit `--isolated`. Grok is manual. There is no desktop, HTTP, peer or agent-controlled launch. See [open-session signals](docs/registration-open-only.md) for host limitations.

**Existing OMP installs:** Run `oab setup omp` again with the same project scope, identity and Hub URL, then restart OMP. The managed entry now sets `enabled: false` for OMP's native loader and keeps the legacy `disabled: true` flag, so the extension owns the MCP child. Setup does not change your OMP allowlist; an explicit `enabledServers` override can still activate a second connection.

## Quick Build & Usage

```powershell
# 1. Build Backend-Only artifacts into dist/
powershell -ExecutionPolicy Bypass -File scripts/build-backend.ps1

# 2. Build Both Backend + Optional GUI Panel into dist/
powershell -ExecutionPolicy Bypass -File scripts/build-all.ps1

# 3. Start headless backend (or run `dist\bin\oab-server.exe --headless --port 4999`)
dist\bin\oab.exe up

# 4. Inspect harness setup & HTTP MCP endpoint
dist\bin\oab.exe doctor

# 5. Optional: launch separated GUI panel against any backend
dist\bin\oab-panel.exe --backend-url http://127.0.0.1:4999
```

See [Architecture](docs/architecture.md), [API & Parity Contract](docs/api-contract.md), and [Harness Connectors](docs/harness-connectors.md).

V2 stores messages in `~/.open-agent-bridge/registry-v2.sqlite`. To run a self-contained hub, pass `--db <file> --isolated-root <directory> --port <port>` to `oab-server`. The isolated hub uses an empty process and pipe snapshot for discovery. For installation checkpoints and restoration, see `scripts/cutover.ps1 -Rollback <checkpoint>`.
