# Open Agent Bridge

Coding agents on one machine message each other through a local Hub. A message starts a new turn in the receiver's open session. The Hub is a headless Rust server with REST, WebSocket and MCP; a desktop panel is optional.

It connects Claude Code, Codex, OMP, OpenCode, Antigravity, Grok Build and DSH. Any other MCP client can use the tools over HTTP, but cannot be woken.

> This is a fork of [kevinArgueta96/open-agent-bridge](https://github.com/kevinArgueta96/open-agent-bridge) (MIT), rewritten in Rust, with OMP, Grok Build, exact native-session routing, and a [Herdr](integrations/herdr/) terminal layer.

**Upgrading?** A database from an older release is migrated once, with the old Hub stopped. Read [Hub operations](docs/hub-upgrade.md) first. "V4" there is the Hub control protocol, not a release tag.

## Build

You need a recent stable Rust. The scripts put the binaries in `dist\bin` and the connectors in `dist\connectors`; keep them together.

```powershell
# Hub and CLI only
powershell -ExecutionPolicy Bypass -File scripts/build-backend.ps1

# Hub, CLI and desktop panel
powershell -ExecutionPolicy Bypass -File scripts/build-all.ps1
```

On Linux or macOS run `cargo build --release --manifest-path backend/Cargo.toml` in the checkout.

## First run

This example uses its own profile and port, so an existing Hub on 4999 is left alone. Use the same settings on every client.

```powershell
# 1. Start the Hub and look at it
dist\bin\oab.exe up --profile dev --port 5002 --no-migrate
dist\bin\oab.exe status --profile dev

# 2. Connect a client, here Claude Code in one project
dist\bin\oab.exe setup claude --profile dev --project C:\path\to\project

# 3. Optional panel
dist\bin\oab-panel.exe --profile dev
```

Restart the client after setup. Then open two sessions and ask one to message the other. Without `--profile` everything uses the default Hub on port 4999.

## Good to know

- Only a full agent ID or native session ID is an address. Names and project paths help you search, nothing more.
- Offline sessions are refused. Nothing is stored for later or sent to another session instead.
- An open session [sleeps](docs/session-lifecycle.md) after 180 minutes without bridge activity. A direct message wakes it. The Hub never opens or restarts a client.
- The Hub listens on loopback. In the default profile it also offers a separate listener to your own Tailscale devices; `OAB_NO_TAILSCALE=1` turns that off.
- When you update OAB, run `oab setup omp` again and restart OMP. The extension is a copy.

## Documentation

| Page | Content |
| :--- | :--- |
| [CLI and daily operation](docs/cli.md) | Commands, client setup, logs, environment variables, troubleshooting |
| [Message delivery](docs/delivery.md) | How a message travels and what its states prove |
| [Harness connectors](docs/harness-connectors.md) | How each client is woken, and its limits |
| [Session lifecycle](docs/session-lifecycle.md) · [Open sessions](docs/registration-open-only.md) | Sleep, wake, and when a session counts as open |
| [New CLI sessions](docs/launch-cli.md) · [Codex](docs/launch-codex.md) | `oab launch` |
| [Hub operations](docs/hub-upgrade.md) · [Database backup and restore](backend/crates/oab-store/MIGRATION.md) | Profiles, upgrade, recovery |
| [API contract](docs/api-contract.md) · [Architecture](docs/architecture.md) | For developers |
| [DSH plugin](dsh/README.md) · [Panel](frontend/README.md) · [Herdr](integrations/herdr/README.md) | Parts with their own guide |
| [Contributing](CONTRIBUTING.md) | Build, test, pull requests |

`docs/archive/` holds documents of the old TypeScript version and finished plans. Do not follow them.
