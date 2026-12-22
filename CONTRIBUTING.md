# Contributing to Open Agent Bridge

Bug reports, ideas and pull requests are welcome.

- **Small fixes** (typos, an obvious bug): open a pull request directly.
- **Features or behavior changes**: open an issue first with the problem and your approach.
- **Security issues**: do not open a public issue. Use GitHub's private vulnerability reporting (repository **Security** tab → *Report a vulnerability*).

## Reporting a bug

Please include:

- What you ran, what you expected, and what happened.
- `oab --version`, your OS, and the versions of the clients involved.
- The output of `oab doctor` and `oab list`.
- The Hub log and the log of the client, from [`~/.open-agent-bridge/profiles/<name>/logs/`](docs/cli.md#files-and-logs).

Remove secrets first. `runtime.json` holds an admin token. `CLAUDE_CODE_MESSAGING_TOKEN` and `ANTIGRAVITY_CSRF_TOKEN` are credentials. Paths can reveal private project names.

## Development setup

| Part | Needs |
| :--- | :--- |
| `backend/` | Recent stable Rust |
| `frontend/` | Recent stable Rust. Its pinned UI library is developed with Rust 1.99, so update if it does not build. |
| `dsh/` | Node.js 24 and pnpm 10 |
| `connectors/`, `scripts/` | Node.js 24, Python 3.12 |

On Windows, `scripts/build-backend.ps1` or `scripts/build-all.ps1` puts a runnable package in `dist/`. To try it with real clients, use a [separate profile and port](README.md#first-run). `oab setup` copies the OMP and OpenCode extensions, so run it again after you change them. Restart open sessions after a rebuild, because each one keeps the adapter it started with.

## Checks

Run what your change touches, from the repository root. [CI](.github/workflows/ci.yml) runs all of it except the lifecycle smoke.

```sh
# Backend and panel
cargo test --locked --workspace --manifest-path backend/Cargo.toml
cargo clippy --locked --workspace --all-targets --manifest-path backend/Cargo.toml
cargo test --locked --manifest-path frontend/Cargo.toml
cargo clippy --locked --all-targets --manifest-path frontend/Cargo.toml

# DSH plugin
(cd dsh && pnpm install --frozen-lockfile --ignore-scripts && npm test)

# Client extensions, plugin packages and instructions, release gate parsers
node --test connectors/omp/agent-bridge.test.mjs
node --experimental-test-module-mocks --test connectors/opencode/agent-bridge.test.mjs
python3 -I -S -B scripts/test_plugin_packages.py
python3 -I -S -B scripts/test_v4_gate.py

# Real Hub and CLI in a temporary directory
cargo build --locked --manifest-path backend/Cargo.toml --bins
node scripts/smoke-lifecycle.mjs backend/target/debug

# Herdr mods and relay
node --experimental-vm-modules --test "integrations/herdr/mods/**/*.test.mjs"
python3 -B -m unittest discover -s integrations/herdr/herdr-bridge -p test_relay.py
```

The DSH tests also use `backend/target/debug/oab-server`; without it they skip the real Hub. On Windows, CI also runs the Herdr installer test and `scripts/v4_windows.py`, which upgrades and restarts real Hub processes.

### Writing tests

- New logic that branches, parses or touches delivery needs a test that fails without it.
- Never test against the Hub on port 4999 or a real client session. Use a temporary directory, `AGENT_BRIDGE_STATE_DIR`, another port and `--isolated-root`.
- Never print a token. Print its name or whether it is set.

### Delivery changes

Unit tests do not prove that a client starts a turn. Open two fresh sessions of each affected client with a separate `--identity`. Send a message to an idle session, check that it starts a turn there, and that the `reply` arrives in the first session. Say in the pull request which clients and versions you tried.

## Code guidelines

- Keep changes small and match the surrounding code. Comments explain why, not what.
- Client-specific behavior stays in one module per client in `backend/crates/oab-connectors/src/`.
- The text a receiving agent sees is built only in `oab-connectors/src/prompt.rs`.
- Prompts, skills and commands may name only tools that `tools/list` publishes. `scripts/test_plugin_packages.py` checks this.
- `backend/` has no GUI dependencies. `frontend/` never opens the database.
- Update the documents in the same pull request: [`docs/cli.md`](docs/cli.md) for commands and variables, [`docs/api-contract.md`](docs/api-contract.md) for routes and tools, and the skill in `connectors/` if agents should act differently.

[Architecture](docs/architecture.md) has the directory map.

## Commits and pull requests

- Branch from `main` and open the pull request against `main`.
- Use conventional commits with the area as scope, for example `fix(server): …`, `feat(cli): …`, `docs: …`. The body says why the change is needed.
- The pull request says what the problem was, how you solved it and how you tested it. Add screenshots for panel changes.
- CI must be green.

## License

By contributing you agree that your contributions are licensed under the [MIT License](LICENSE).
