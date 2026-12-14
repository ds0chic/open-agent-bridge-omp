# Fresh Codex CLI launch

Codex needs an existing, trusted `open-agent-bridge` MCP entry and a Codex CLI that supports a loopback WebSocket app-server and `codex resume --remote`. Launch does not write account/project configuration, scan or reuse prior sessions, install clients, forward credentials as MCP configuration, or start a model turn.

1. OAB owns and checks the loopback app-server process. Each OAB websocket client waits for the `initialize` reply and then sends `initialized` before thread RPCs.
2. `thread/start` creates a new canonical UUID with only the fixed thread-scoped bridge routing metadata. `thread/name/set` persists metadata on this newly created thread so a second client can attach before the first prompt. If it fails, OAB does not publish a binding or open the TUI.
3. `codex resume <new UUID> --remote <loopback endpoint>` joins that exact app-server and thread. This is a fresh launch, not reopening a previous session.
4. A running process, an app-server response, or a sidecar alone isn't success. The launch is verified only when the Hub sees the expected new, ready MCP route from the app-server process tree. Existing permission or trust prompts still apply; missing or refused MCP setup will not pass registration verification.

Protocol references: [Codex app-server documentation at v0.172.0](https://github.com/openai/codex/blob/rust-v0.172.0/codex-rs/app-server/README.md), [unpersisted thread resume test](https://github.com/openai/codex/blob/rust-v0.172.0/codex-rs/app-server/tests/suite/v2/thread_resume.rs#L516-L569), and [thread name metadata persistence](https://github.com/openai/codex/blob/rust-v0.172.0/codex-rs/thread-store/src/local/update_thread_metadata.rs#L100-L190).

## Native status and delivery

A known, opened Codex thread in native `active` state is loaded but busy. It can be discovered and its existing route repaired, but OAB starts no new turn until the exact thread is confirmed `idle`, either by `thread/read` or by its subsequent `thread/status/changed` notification. `notLoaded`, `systemError`, and missing or unrecognized status are unavailable, never idle. Discovery omits unverifiable detached routes, and delivery fails before sending or resuming anything. These native states are independent of OAB's logical session lifecycle.

See the pinned [Codex notification wire-format test](https://github.com/openai/codex/blob/rust-v0.172.0/codex-rs/app-server-protocol/src/protocol/common.rs#L4240-L4259).
