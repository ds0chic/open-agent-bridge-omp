# Local CLI launch and wake

`oab launch <adapter>` is a **local operator command**. Run it in a real terminal at the trusted project root with the matching connector already configured and a healthy local [V4 Hub](hub-upgrade.md). It opens one new interactive CLI, not an old transcript. It is not exposed via MCP, REST, the desktop Panel, or the peer mesh. It won't send a prompt, bypass provider permissions, invoke setup, select a model, or request credentials. Native login and trust prompts remain interactive. Do not run the command from an automated task or project you do not trust.

For `launch`, `list`, `status`, `discover`, `wake`, `send`, `ask`, and `heal`, an explicit `--identity` wins over `AGENT_BRIDGE_IDENTITY`; otherwise the namespace is `global`. Lists do not implicitly enumerate other namespaces.

A spawn is not a successful registration. The launcher compares the new client's exact bound session and agent IDs against the existing registrations in the selected namespace, checks live WebSocket/health and ownership from the child process tree, and waits up to 35 seconds. Verified launches print their exact IDs; otherwise it reports **pending**, leaves the child interactive, and never claims success. If pending, finish any native prompts and inspect the exact registration using `oab list --json --identity <namespace>`; do not start a duplicate. If the entry is missing, appears under another namespace, or is unbound, check the native connector and its saved Hub URL, identity, and binding options. Explicit arguments saved by an earlier setup can override launch defaults. The launcher does not edit that configuration or scan profiles to infer a mismatch; verify the matching connector setup before retrying. The per-adapter lock releases after verified registration or child exit; if verification is pending, it stays locked until exit. A CLI exiting without verification returns a failure. Neither a registration timeout nor loss of terminal output instructs the launcher to kill a running session. Normal console close and interrupt behavior is left to the native process and OS. The Codex wrapper only cleans up the app-server process group it created for that invocation. Run a separate deliberate launch only if another fresh session is wanted.

To reactivate an already-open sleeping session, instead run `oab wake <exact-id> --identity <namespace>`. It does not launch a process, restore a closed thread, or send a message. `oab discover --state active|sleeping|deep_sleep` filters known lifecycle states.

| Adapter | Fresh CLI action | Confirmation/limitations |
| --- | --- | --- |
| Claude Code | [`claude --session-id <generated-id>`](https://code.claude.com/docs/en/cli-reference) | Exact generated native ID. CLI/native OAB hook configuration must already work; no CCR wrapper is inferred, and alternate launches remain manual. |
| Codex | Existing `oab wrap codex` wrapper without old thread ID, which calls `thread/start` | Rejects any previously registered native ID returned by `thread/start` before saving metadata or opening the TUI, then verifies the exact confirmed fresh ID. Uses the resolved `codex.exe` or `codex.cmd` on Windows. |
| OMP | [`omp --session-id <generated-id>`](https://github.com/can1357/oh-my-pi/blob/main/docs/cli-reference.md) | Exact generated native ID and installed OMP connector; old versions without this flag are not supported. |
| Grok Build | Manual only | Its shared leader may own MCP processes for many UI frontends, so the launched TUI's process tree does not prove which registration is fresh. Open it with the configured leader and use the resulting exact ID. |
| OpenCode V2 | Explicit opt-in: `oab launch opencode --isolated` | Uses [`--standalone` and read-only path probes](https://opencode.ai/docs/cli#paths) to create a private data root. Ordinary database and logins are never copied; this launch has separate history and may require an independent sign-in. The new isolated profile is retained. Older versions and ordinary shared-profile launch are refused. |
| Antigravity, DSH, pure HTTP clients | No CLI launch | Not a supported native CLI start target. Desktop sessions only participate when already opened and bound. |

For OpenCode, use `--isolated` only when a separate retained profile is what you want. OAB verifies the private path and the new database; it does not open or migrate your ordinary profile. With the OAB plugin a real native activity event may be needed before the newly launched session can register. The launcher never fabricates that event or sends a prompt.

Grok ACP has a first-party fresh creation call, but the stock [`grok agent --leader stdio` path can start a leader](https://github.com/xai-org/grok-build/blob/2bdd1d6a6369de0e8c68132ea4539e9abd9e14a8/crates/codegen/xai-grok-pager-bin/src/main.rs#L1413-L1446), including after an existing leader disappears. This launcher does not start a shared leader or claim another frontend's existing session.

## Disposable Windows smoke

Use a copy/isolated profile and an empty temporary project with the same isolated Hub URL and a separate identity across its connector configurations. Do not reuse existing session IDs or a live user profile. Validate each available CLI independently:

1. Record `oab list --json` and the native active window count. Invoke only one supported `oab launch` in a real terminal in the disposable project.
2. Complete any provider prompts yourself. If an exact ID is reported, verify an actual, new bound live WebSocket row in the same namespace. If pending, record why; never describe this as success. Send one harmless explicitly authorized test message and check its original delivery receipt.
3. Confirm launching an unsupported adapter reports its limitation without starting a process. While a first launch is still awaiting registration, request a second identical launch from another terminal; the second must refuse.
4. Close the disposable CLI, observe it drop from live state, and confirm `oab wake` cannot recreate it. Verify the normal launcher does not select old IDs. Do not run or open an installed desktop client through this feature.
