# Open Agent Bridge

A headless Rust Hub, optional desktop panel and multi-harness MCP gateway.

**Upgrading?** [V4 Hub enrollment and replacement](docs/hub-upgrade.md) requires one offline migration from V2/V3. Only compatible V4 Hubs can switch in place. V4 refers to the Hub control protocol and SQLite schema, not a release tag.

> This is a fork of [kevinArgueta96/open-agent-bridge](https://github.com/kevinArgueta96/open-agent-bridge) (MIT), rewritten in Rust, with OMP, Grok Build, exact native-session routing, and a [Herdr](integrations/herdr/) terminal layer.

## Key Capabilities

1. **Strict Backend / Frontend Separation (Backend-Only Mode Supported)**:
   - `backend/` (`oab-server.exe`, `oab.exe`, `open-agent-bridge.exe`) compiles with **zero GUI dependencies**.
   - Use `oab up` with the intended profile and port on servers, headless terminals, or orchestrators to expose REST `/api/v1/*`, V1/Herdr compat, WebSocket `/ws`, and **Streamable HTTP MCP (`POST /mcp`)**.
   - `frontend/` (`oab-panel.exe`) is a standalone desktop panel (built with Rune) that uses HTTP/WS. Select its Hub with `--profile` and `--backend-url`.
2. **Panel, CLI and MCP**:
   - Both MCP transports (`POST /mcp` and `oab mcp start`) publish the same tools via `tools/list`. See the [REST/MCP operation map](docs/api-contract.md#2-panel-rest-and-mcp-operations).
3. **Explicit Tool Plane vs. Wake Plane Across 7 Harnesses + Pure HTTP MCP**:
   - Supports `claude`, `omp`, `opencode`, `antigravity`, `codex`, `grok`, `dsh`, plus `http-mcp` for pure backend orchestration.
   - Checks Windows process creation timestamps (`FILETIME`) and executable identity rather than trusting a reused PID.

## Already-open sessions and fresh CLI launches

[Routing lifecycle](docs/session-lifecycle.md): after 180 minutes without observable OAB activity an open session sleeps; after 7 days it enters deep sleep. Use `oab discover --state sleeping` (or `deep_sleep`), then `oab wake <exact-agentId>`. MCP: discover with `find_sessions`; to explicitly wake a local route, use the CLI or REST. No replay, history restore or native process termination.

[New CLI](docs/launch-cli.md): `oab launch claude`, `oab launch codex` or `oab launch omp` from a local operator terminal. OpenCode V2 requires explicit `--isolated`. Grok is manual. There is no desktop, HTTP, peer or agent-controlled launch. See [open-session signals](docs/registration-open-only.md) for host limitations.

**Existing OMP installs:** After enrollment, rerun `oab setup omp` with the intended profile, project scope, identity and Hub URL, then restart OMP once. The [extension](docs/harness-connectors.md) now registers directly over WebSocket and calls HTTP MCP without a child process. Don't force-enable the same server in OMP's native loader.

## Quick Build & Usage

For a fresh local run, choose an unused profile and loopback port. This example leaves the default Hub on 4999 alone. Use matching settings on every client.

```powershell
# 1. Choose a build: backend only
powershell -ExecutionPolicy Bypass -File scripts/build-backend.ps1

# ...or backend and optional panel
powershell -ExecutionPolicy Bypass -File scripts/build-all.ps1

# 2. Start and inspect this profile only
dist\bin\oab.exe up --profile dev --port 5002 --no-migrate
dist\bin\oab.exe status --profile dev --backend-url http://127.0.0.1:5002

# 3. Optional desktop panel
dist\bin\oab-panel.exe --profile dev --backend-url http://127.0.0.1:5002
```

See [Architecture](docs/architecture.md), [API & receipts](docs/api-contract.md), [Harness Connectors](docs/harness-connectors.md) and [SQLite backup & restore](backend/crates/oab-store/MIGRATION.md).
