# Open Agent Bridge V2 Architecture

Open Agent Bridge V2 is a strictly separated backend/frontend Rust multi-agent orchestration and session-healing system designed around **two explicit planes**.

## 1. Strict Backend / Frontend Separation

```text
open-agent-bridge-v2/
├── backend/                     # Independent Cargo workspace (0 GUI crates)
│   └── crates/
│       ├── oab-protocol/        # Shared DTOs: API, V1/Herdr compat, MCP tool schemas
│       ├── oab-sys/             # Win32 process tree, PID creation token, Named Pipes
│       ├── oab-store/           # SQLite WAL persistence (messages, ACKs, archive, metadata)
│       ├── oab-connectors/      # Pluggable HarnessConnector trait + 7 harness drivers
│       ├── oab-server/          # Headless Axum server: REST + WS + Streamable HTTP /mcp
│       └── oab-cli/             # `oab` / `open-agent-bridge` CLI + stdio MCP + wrappers
│
├── frontend/                    # Independent Cargo workspace (0 DB / Axum / Win32 deps)
│   └── src/
│       ├── api_client.rs        # Pure reqwest + tokio-tungstenite HTTP/WS client
│       ├── state.rs             # Panel state & filter/parity helpers
│       └── ui/                  # egui tabs (Sessions, Conversations, Harness Center)
│
├── connectors/                  # Connector assets copied beside backend binaries
├── dsh/                         # DSH Electron/Node bridge client
└── integrations/herdr/          # Herdr workspace-status mod (V1 HTTP compat)
```

### Verification of Isolation
- `backend/` never pulls `eframe`, `egui`, or windowing crates; `oab-server.exe` runs headless (`--headless`, `--port 4999`) for servers, orchestrators, CI, and CLI-only users (**"可以只接后端"**).
- `frontend/` depends solely on `oab-protocol` for shared DTOs and talks to any `oab-server` URL over HTTP/WS, configurable at startup (`--backend-url`) or live in the panel top bar.

## 2. Why Two Planes? (Tool Plane vs. Wake Plane)

1. **Tool Plane (`POST /mcp` or `oab mcp start`)**:
   Exposes agent operations (`hub_status`, `find_sessions`, `wake_session`, `send`, `reply`, `heal_session`, `manage_session`, `channel_inbox`, `channel_clear`, `message_status`, `resend_message`, `manage_connectors`, etc.).
   - An orchestrator or script connecting *only* to `POST http://127.0.0.1:4999/mcp` can inspect sessions, route messages, manage metadata, archive/revive threads, and install connectors without any GUI or local stdio wrapper.
2. **Wake & Session-Binding Plane (`HarnessConnector`)**:
   Standard MCP is strictly request/response initiated by the client; an idle Coding Agent sleeps between user turns and never polls MCP unprompted. Each Harness therefore requires its own local connector to wake sleeping sessions and bind the exact OS PID + native session ID (see `docs/harness-connectors.md`).

The [logical routing lifecycle](session-lifecycle.md) sits above a verified transport.
Reactivating it never starts a native process, invokes the connector, posts a prompt,
or replays a stored message. The [CLI launcher](launch-cli.md) is a separate operator
action and is not reachable from these planes.

## 3. Session Identity, Exact Addressing, and Self-Healing

- Every discovered session (online, Hub-surrogate, dropped-but-recoverable, or awaiting attach) carries:
  - full `agentId` and native session id, the only accepted addresses. `#shortId` (last 8 chars of `agentId`) is a display label and is never resolved; neither are PIDs, names, harness aliases or project substrings
  - OS `pid`, `hostPid`, and `processChain` (via Win32 `CreateToolhelp32Snapshot` + `GetProcessTimes` `creationToken` zombie/PID-reuse protection)
  - `BridgeState`: `online | surrogate_online | dropped_recoverable | needs_attach | unbridged`
- `oab heal` / `POST /api/v1/heal` / `heal_session`:
  - Rebinds live OS sidecar pipes directly onto a Hub surrogate (`surrogate://hub`) when the stdio MCP client dropped.
  - Arms `agy-need-attach-<pid>.flag` once per `language_server` PID when Antigravity's CSRF restarted.
  - Optional `gc=true` removes stale sidecars for dead PIDs and reaps dead surrogate registrations.

## 4. Tailscale Cross-Device Peer Mesh (Dual-Listener Zero-Trust)

- `oab-server` keeps `127.0.0.1:4999` isolated for local administration (`/setup`, `/shutdown`, `/gc`, `DELETE /sessions`, `/mcp`, `/ws`).
- When Tailscale is running (disable with `--no-tailscale` / `OAB_NO_TAILSCALE=1`), `oab-server` binds a dedicated second listener exclusively on `<self_tailscale_ip>:4999` exposing only `/api/v1/peer/{hello,sessions,deliver,messages/{cid}/{mid}/status}`.
- Inbound peer calls must originate from Tailscale CGNAT/ULA space, carry a literal IP `Host`, carry `X-Oab-Peer-Version: 1` with no browser `Origin`/`Sec-Fetch-*` headers, and pass non-tagged same-`UserID` (or explicit `--tailscale-allow-tags`) verification.
- Cross-device sessions use canonical MagicDNS first-label slugs (`<peerId>::<exactAgentId>`). Remote replies issued via `reply(message=...)` route symmetrically back across Tailscale to the origin machine.
