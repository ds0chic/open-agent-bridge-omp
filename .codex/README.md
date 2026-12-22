# Codex in this repository

`config.toml` is empty on purpose: nothing here registers the bridge for you.

- To use the bridge from this checkout, run `oab setup codex --project .`. It writes the MCP entry with your local path into `config.toml`; do not commit it.
- Start Codex with `oab wrap codex` to receive messages. See [Codex launch](../docs/launch-codex.md).
- For the code, start with the [architecture](../docs/architecture.md) and [AGENTS.md](../AGENTS.md).
