# Registration of open sessions

Registration, lifecycle state, and launching a fresh CLI are separate actions.
An unopened desktop conversation is not a discoverable agent. Reloading the
OAB panel or a connector does not search or reopen stored conversations.

- **OMP:** the extension registers the current native session directly over
  WebSocket. The Hub does not infer it from a PID or a stored transcript.
  A session ID alone is not proof of insertion: a tree or branch change can
  preserve that ID. See [delivery receipts](api-contract.md).
- **OpenCode 1.x/2.x:** the connector does not call session history list, nor can
  an incoming message admit an unknown session. A native prompt hook
  (2.x), chat-message hook (1.x), or ephemeral busy status identifies recent
  live top-level activity. Only that reported ID is read back to check workspace,
  lineage and archive state. Metadata, ordinary updates and idle status do not
  admit new IDs. On a host that does not report merely opening a tab, send a
  normal native prompt in the intended test session first to establish presence.
  The connector retires IDs on reported close/archive/delete, and loses all
  bindings when the plugin disposes. A released OpenCode version that doesn't
  provide the required native hooks/fields must be validated; OAB cannot infer
  precise per-tab close events the host does not expose.
- **DSH on the Rust Hub (`backend: v2`):** the handshake is based only on the host's loaded
  agents, without calling the history service. If a loaded session closes
  between catalog update and delivery, the plugin returns a pre-delivery failure
  rather than resuming it. Standalone DSH is a different backend; its explicitly
  documented catalog and offline delivery behavior remain available there.
- **Antigravity:** registration uses native session hooks or an explicit attach
  for the exact conversation. Do not assign presence to an unopened history
  because a shared language server is online.

Synthetic cloud verification uses no native session histories or external
providers. Run node --experimental-test-module-mocks --test connectors/opencode/agent-bridge.test.mjs and
node --test test/v2-open-only.test.js from the dsh directory for DSH. On Windows,
separately verify installed client versions with disposable, freshly opened
sessions and a temporary Hub/identity. Do not open historic workspaces for testing.
