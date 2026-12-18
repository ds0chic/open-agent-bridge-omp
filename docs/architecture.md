# Open Agent Bridge Architecture

Open Agent Bridge is a strictly separated backend/frontend Rust multi-agent orchestration and session-healing system designed around **two explicit planes**.

## 1. Strict Backend / Frontend Separation

```text
open-agent-bridge/
├── backend/                     # Independent Cargo workspace (0 GUI crates)
│   └── crates/
│       ├── oab-protocol/        # Shared DTOs: API, V1/Herdr compat, MCP tool schemas
│       ├── oab-sys/             # Win32 process tree, PID creation token, Named Pipes
│       ├── oab-store/           # SQLite WAL persistence (messages, ACKs, archive, metadata)
│       ├── oab-connectors/      # Pluggable HarnessConnector trait + 7 harness drivers
│       ├── oab-server/          # Headless Axum server: REST + WS + Streamable HTTP /mcp
│       └── oab-cli/             # `oab` / `open-agent-bridge` CLI + stdio MCP + wrappers
│
├── frontend/                    # Independent Cargo workspace (no SQLite or server)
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
- `backend/` never pulls `eframe`, `egui`, or windowing crates; `oab-server.exe` runs headless. Use [profile-aware startup](hub-upgrade.md) for servers, orchestrators, CI and CLI-only users.
- `frontend/` shares `oab-protocol` DTOs and `oab-sys` profile selection. It talks to the selected Hub over HTTP/WS. Pass matching `--profile` and `--backend-url`; the panel shows maintenance during drain rather than treating it as an empty session list.

## 2. Why Two Planes? (Tool Plane vs. Wake Plane)

1. **Tool Plane (`POST /mcp` or `oab mcp start`)**:
   Exposes agent operations (`hub_status`, `find_sessions`, `wake_session`, `send`, `reply`, `heal_session`, `manage_session`, `channel_inbox`, `channel_clear`, `message_status`, `resend_message`, `manage_connectors`, etc.).
   - An orchestrator or script connecting *only* to `POST http://127.0.0.1:4999/mcp` can inspect sessions, route messages, manage metadata, archive/revive threads, and install connectors without any GUI or local stdio wrapper.
2. **Wake & Session-Binding Plane (`HarnessConnector`)**:
   Standard MCP is strictly request/response initiated by the client; an idle Coding Agent sleeps between user turns and never polls MCP unprompted. [Harness connectors](harness-connectors.md) bind the open session and can notify an idle host. OMP registers directly over WebSocket; it does not use a surrogate or local wake pipe.

The [logical routing lifecycle](session-lifecycle.md) sits above a verified transport.
Reactivating it never starts a native process, invokes the connector, posts a prompt,
or replays a stored message. The [CLI launcher](launch-cli.md) is a separate operator
action and is not reachable from these planes.

## 3. Session Identity, Exact Addressing, and Self-Healing

- Session addressing and diagnostics:
  - full `agentId` and native session id, the only accepted addresses. `#shortId` (last 8 chars of `agentId`) is a display label and is never resolved; neither are PIDs, names, harness aliases or project substrings
  - Where available: OS `pid`, `hostPid`, and `processChain` (via Win32 `CreateToolhelp32Snapshot` + `GetProcessTimes` `creationToken` zombie/PID-reuse protection)
  - `BridgeState`: `online | surrogate_online | dropped_recoverable | needs_attach | unbridged`
- On supported local sidecars, `oab heal` / `POST /api/v1/heal` / `heal_session`:
  - Rebinds live OS sidecar pipes directly onto a Hub surrogate (`surrogate://hub`) when the stdio MCP client dropped.
  - Arms `agy-need-attach-<pid>.flag` once per `language_server` PID when Antigravity's CSRF restarted.
  - Optional `gc=true` removes stale sidecars for dead PIDs and reaps dead surrogate registrations.

## 4. Hub ownership and storage

One V4 Hub owns a profile and holds a separate writer lease on the selected SQLite file. A short-lived CLI coordinator verifies both generations during [replacement](hub-upgrade.md). The session registry keeps connection ownership separate from native delivery and SQLite work. The database queue serializes writes; a drain waits for admitted work including queued writes, not an external model's answer. [Delivery receipts](api-contract.md) describe what each step proves.

## 5. Tailscale Cross-Device Peer Mesh (default profile)

- `oab-server` keeps the control, tool and session routes on loopback (normally `127.0.0.1:4999`). Use `oab down` to stop the selected local Hub. Named profiles do not activate ambient discovery or this peer mesh.
- When Tailscale is running (disable with `--no-tailscale` / `OAB_NO_TAILSCALE=1`), `oab-server` binds a dedicated second listener exclusively on `<self_tailscale_ip>:<peer-port>` exposing only `/api/v1/peer/{hello,sessions,deliver,messages/{cid}/{mid}/status}`.
- Inbound peer calls must originate from Tailscale CGNAT/ULA space, carry a literal IP `Host`, carry `X-Oab-Peer-Version: 1` with no browser `Origin`/`Sec-Fetch-*` headers, and pass non-tagged same-`UserID` (or explicit `--tailscale-allow-tags`) verification.
- Cross-device sessions use canonical MagicDNS first-label slugs (`<peerId>::<exactAgentId>`). Remote replies issued via `reply(message=...)` route symmetrically back across Tailscale to the origin machine.
