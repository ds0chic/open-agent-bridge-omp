# CLI and daily operation

`oab` and `open-agent-bridge` are the same program. `oab <command> --help` is the full reference; this page says what each command is for. Starting, upgrading and restoring a Hub is in [Hub operations](hub-upgrade.md).

## Choose the Hub and namespace

- `--profile` (`OAB_PROFILE`) selects one local Hub with its own database, logs and port. The default profile uses port 4999.
- `--backend-url` selects the endpoint. A named profile remembers its port after its first `oab up --port`.
- `--identity` (`AGENT_BRIDGE_IDENTITY`, default `global`) selects a namespace inside that Hub. Sessions see only their own namespace.

## Commands

| Command | Use |
| :--- | :--- |
| `oab up` | Start the Hub in the background, or confirm that it runs. Migrates an old database unless you pass `--no-migrate`. Nothing else does: not a client that starts the Hub, and not `oab-server` started directly. |
| `oab down` | Drain and stop this profile's Hub. |
| `oab upgrade-hub --binary <path> --sha256 <hash>` | Replace the running Hub with a compatible build. |
| `oab status` | Hub version, endpoint and counts. |
| `oab doctor` | Check binaries, Hub, connectors and sessions. Fails if the Hub is offline. |
| `oab setup <harness>` | Install or update one connector. `all` takes every host it detects. |
| `oab mcp start` | The stdio MCP server that a client starts. You rarely run it by hand. |
| `oab launch <claude\|codex\|omp\|opencode>` | Open one [new CLI session](launch-cli.md) in this terminal. |
| `oab wrap codex` | Start Codex so that it can receive messages. `--thread-id` resumes a thread; arguments after `--` go to Codex. |
| `oab discover` | Sessions with exact IDs. Filter with `--state`, `--harness` or `--query`; `--peers` adds other machines. |
| `oab list` | Raw registrations, including unbound connections that cannot receive. |
| `oab send <id> <message>` | Send to one exact session. `--broadcast <message>` sends to every active session in the namespace. |
| `oab ask <id> <message>` | Same as `send`, always with JSON output. It does not wait for the answer. |
| `oab wake <agentId>` | [Reactivate](session-lifecycle.md) an open, sleeping local session. |
| `oab heal [id]` | Try to restore dropped local bridges. Default profile only. |
| `oab gc`, `oab prune --all` | Remove leftovers of dead processes. Default profile only. |
| `oab prune <id>` | Remove one registration from the Hub. |
| `oab peers` | Other devices on your Tailscale network. |
| `oab panel` | Open the desktop panel, if `oab-panel` is beside `oab`. |

Older names still work: `oab init --client <harness>`, `oab mcp write-config`, `oab omp install-extension`, `oab opencode install-plugin` and `oab antigravity install-plugin [--desktop]`. They run the same setup.

Most read commands take `--json`. `send` and `wake` print JSON when input or output is redirected.

## Conversations

Agents read their threads with `channel_inbox`. The panel shows and archives all of them. [Message delivery](delivery.md) explains the states. A paused conversation refuses new messages until a person resumes it, in the panel or here:

```powershell
oab conversations list --paused
oab conversations pause <conversation-id>
oab conversations resume <conversation-id>
```

Give the exact ID, and `--identity` if the agents use one. A Hub older than 2.5.0 does not report pauses: the list then says `pause state unknown`, and `--paused` fails. [Turn limit, pause and resume](api-contract.md#turn-limit-pause-and-resume) has the rules.

## Connect a client

Run `oab setup` once per client, then restart that client. `--project <dir>` limits it to one project; for `antigravity` that adds the tools only, not delivery.

| Harness | Without `--project` it writes | Then |
| :--- | :--- | :--- |
| `claude` | `.mcp.json` in the current directory | Start `claude` there. No hooks are needed. |
| `codex` | `.codex/config.toml` in the current directory | Start it with `oab wrap codex`. Plain `codex` gets the tools but cannot receive. |
| `omp` | `~/.omp/agent/` | Start `omp`. |
| `opencode` | `~/.config/opencode/plugins/` | Start OpenCode and send one prompt. |
| `grok` | `~/.grok/config.toml`, with leader mode on | Restart Grok. |
| `antigravity` | The `agy` plugin; the desktop app with `--desktop` | Run the [attach command](harness-connectors.md#antigravity) when the agent asks. |
| `dsh` | Nothing; it prints the install command | See the [DSH plugin](../dsh/README.md). |
| `http-mcp` | Nothing; it prints an HTTP entry | The client gets the tools but cannot be woken. |

Use one registration per client. A second user-level or project-level entry starts a second bridge for the same session.

## Files and logs

State is under `~/.open-agent-bridge`, or `AGENT_BRIDGE_STATE_DIR`.

| Path | Content |
| :--- | :--- |
| `profiles/<name>/logs/hub.log` | Hub log |
| `profiles/<name>/logs/mcp-<client>.log` | One log per stdio client |
| `profiles/<name>/runtime.json` | The current Hub, with a secret admin token |
| `profiles/<name>/registry-v2.sqlite` | Messages, receipts and session names. An older default installation keeps it in the state root. |

## Environment variables

Variables for the profile, port and namespace are above. `OAB_BACKEND_URL` (older name `AGENT_BRIDGE_REGISTRY_URL`) and `OAB_DB` apply to the default profile only; named profiles ignore them.

These are read by `oab-server` when it starts or handles a message:

| Variable | Default | Effect |
| :--- | :--- | :--- |
| `OAB_NO_TAILSCALE` | off | `1` disables the peer listener. |
| `OAB_PEER_PORT`, `OAB_PEER_ENDPOINTS`, `OAB_TAILSCALE_BIN` | automatic | Override how peers are reached. |
| `OAB_TAILSCALE_ALLOW_TAGS`, `OAB_TAILSCALE_ALLOW_TAILNET` | off | Accept peers beyond your own Tailscale user. |
| `OAB_DEFAULT_MAX_TURNS` | 20 | Turns in a multi-turn conversation. |
| `OAB_CONV_RATE_LIMIT`, `OAB_CONV_RATE_WINDOW_SECS` | 12, 60 | Messages per window in one multi-turn conversation. |

## Troubleshooting

| Symptom | Check |
| :--- | :--- |
| The Hub does not answer | `oab status`, then `hub.log`. Start it with `oab up`. Never kill a process only because it holds the port. |
| A session is missing | Compare `--identity` and `--profile` on both sides. Then `oab doctor`. |
| `unbound (not routable)` | The client connected without a native session. Restart it. For Codex use `oab wrap codex`. |
| The target is offline | Open that client again, or try `oab heal <id>`. The old message is not replayed. |
| A message has no answer | Read its [state](delivery.md#states) before sending again. |
| Old tool names fail | The client still runs an old plugin. Run `oab setup <harness>` again and restart the client. |
