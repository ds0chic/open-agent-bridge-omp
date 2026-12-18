# Open Agent Bridge

A headless Rust Hub, optional desktop panel and multi-harness MCP gateway.

**Upgrading?** [V4 Hub enrollment and replacement](docs/hub-upgrade.md) requires one offline migration from V2/V3. Only compatible V4 Hubs can switch in place. V4 refers to the Hub control protocol and SQLite schema, not a release tag.

> This is a fork of [kevinArgueta96/open-agent-bridge](https://github.com/kevinArgueta96/open-agent-bridge) (MIT), rewritten in Rust, with OMP, Grok Build, exact native-session routing, and a [Herdr](integrations/herdr/) terminal layer.

## Key Capabilities

1. **Strict Backend / Frontend Separation (Backend-Only Mode Supported)**:
   - `backend/` (`oab-server.exe`, `oab.exe`, `open-agent-bridge.exe`) compiles with **zero GUI dependencies**.
   - Use `oab up` with the intended profile and port on servers, headless terminals, or orchestrators to expose REST `/api/v1/*`, V1/Herdr compat, WebSocket `/ws`, and **Streamable HTTP MCP (`POST /mcp`)**.
   - `frontend/` (`oab-panel.exe`) is a standalone `egui` desktop panel that uses HTTP/WS. Select its Hub with `--profile` and `--backend-url`.
2. **Panel, CLI and MCP**:
   - Common session and messaging operations are available over REST and as MCP tools on both `POST /mcp` and `oab mcp start` (`hub_status`, `find_sessions`, `wake_session`, `send`, `reply`, `heal_session`, `manage_session`, `channel_inbox`, `channel_clear`, `message_status`, `resend_message`, `manage_connectors`).
3. **Explicit Tool Plane vs. Wake Plane Across 7 Harnesses + Pure HTTP MCP**:
   - Supports `claude`, `omp`, `opencode`, `antigravity`, `codex`, `grok`, `dsh`, plus `http-mcp` for pure backend orchestration.
   - Checks Windows process creation timestamps (`FILETIME`) and executable identity rather than trusting a reused PID.

## Already-open sessions and fresh CLI launches

[Routing lifecycle](docs/session-lifecycle.md): after 180 minutes without observable OAB activity an open session sleeps; after 7 days it enters deep sleep. Use `oab discover --state sleeping` (or `deep_sleep`), then `oab wake <exact-agentId>`. MCP: `find_sessions(state="sleeping", view="pick")` → `wake_session(target="<agentId>")` → explicit `send`. No replay, history restore or native process termination.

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

### Linux panel font check

The panel needs system CJK and symbol fonts (tested with Noto Sans CJK and Noto Sans Symbols 2).
For 🥧 (U+1F967), egui's bundled Noto Emoji 1.05 lacks the glyph, and bitmap-only
Noto Color Emoji cannot supply its outline. Without a suitable monochrome face,
that character may be missing and the strict glyph test will fail.

To reproduce the Linux check offline, start with cached Rust dependencies and a local
copy of [Noto Emoji 3.002, SIL OFL 1.1](https://github.com/google/fonts/tree/b979dba422e445492b0eb9951ac52ee0b4d648c3/ofl/notoemoji).
From the repository root, set `FONT` to the path of `NotoEmoji[wght].ttf` and run:

```sh
(
  set -eu
  tmp=$(mktemp -d)
  trap 'rm -rf -- "$tmp"' EXIT
  mkdir -p "$tmp/data/fonts" "$tmp/cache"
  cp -- "$FONT" "$tmp/data/fonts/NotoEmoji[wght].ttf"
  printf '%s  %s\n' de6c18832938afc99caf132b39d6a30a19bac7f2e812e28db2535b4608d27551 "$tmp/data/fonts/NotoEmoji[wght].ttf" | sha256sum -c -
  XDG_DATA_HOME="$tmp/data" XDG_CACHE_HOME="$tmp/cache" cargo test --locked --offline --manifest-path frontend/Cargo.toml --bin oab-panel font_tests::all_ui_icons_symbols_cjk_and_emojis_have_real_glyphs -- --exact
)
```

The test uses the same font search order as the panel: a system
`/usr/share/fonts/truetype/noto/NotoEmoji-Regular.ttf` takes precedence over the per-user file.
