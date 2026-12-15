# Managed Hub replacement (Windows Dev preview)

The connector/stdio adapter, Hub engine, and panel remain separate. This feature
replaces only the Hub engine on its existing IPv4 loopback endpoint and SQLite
database. Existing harness chats and stdio adapters are not stopped or upgraded.
Their Hub WebSockets may briefly disconnect. Direct HTTP clients must reconnect
on a later request. No new TCP administration endpoint, desktop launcher, or
resident supervisor is installed.

## Opt in during one maintenance window

Install the reviewed Dev build through its normal path. The first enrollment
requires the matching adapter; reconnect a legacy harness MCP entry once during
maintenance if it still has the old adapter process. Engine-only upgrades from
that managed baseline do not restart the adapter or harness. Stop an existing
unmanaged Hub using its own lifecycle command and confirm that both the endpoint
and the database have no old Hub owners. Temporarily prevent legacy launchers
from starting the old executable during enrollment. Legacy processes cannot
honor the new ownership gate. An occupied endpoint, an unmanaged Hub, a busy
database, or a different port is not silently taken over.

    oab up --managed-hub --hub-sha256 <verified-sibling-oab-server.exe-sha256>
    oab upgrade-hub --binary <local-oab-server.exe> --sha256 <verified-executable-sha256>
    oab upgrade-hub --recover

Use the default IPv4 loopback endpoint (127.0.0.1:4999) and the adapter's
default database in the same state directory. A different port or custom DB
is not supported in this preview. The SHA-256 is for the executable, not the ZIP; use a
trusted reviewed release to obtain it. These commands do not download anything;
the digest verifies bytes, not the publisher. The packaged DLL/EXE signing
policy is unchanged.

Managed mode is opt-in and Windows-only for this preview. It requires a fixed
local IPv4 endpoint, a fixed local disk, and exclusive control of that database.
The Dev managed Hub does not enable Tailscale; managed in-place handoff of an
active peer listener is deliberately unsupported. Normal non-managed Hub and
Tailscale behavior remain separate. Do not launch unmanaged/legacy binaries,
hard-linked DB aliases, or other app owners concurrently with this managed DB
or port. Retain existing harness and panel configuration. Hub-only replacement
does not ask Antigravity to relaunch or OMP to reinitialize. Connector setup
from the managed Hub is refused: keep the already installed adapter and
resources. This preview permits native forwarding only to a live, directly
bound OMP adapter with the matching receipt protocol. Claude fire-and-forget,
Antigravity, other native harnesses, Hub surrogates, DSH delivery, legacy live
identification, self-delivery and untargeted live broadcasts are out of scope.
They are not silently treated as successful native deliveries. Ordinary durable
V1 inbox records remain distinct from live native handoffs.

## What happens

- One process owns the canonical DB lease before opening SQLite, through runtime
  shutdown. A short start/upgrade lease serializes managed transitions. The
  candidate's bytes and schema/architecture contract are checked while the
  current Hub is running.
- The owning Windows user can request drain over an owner-only local named pipe,
  tied to the instance and a current durable reservation. The CLI verifies the
  pipe's server PID and process creation time, and holds an OS process handle.
  The existing explicit manual shutdown is not an upgrade drain and its
  response is not proof of exit. Do not invoke manual shutdown concurrently
  with a managed upgrade.
- Managed drain refuses new work before any side effects, admits existing ACK
  handling until it seals, and counts HTTP operations, expiry writes, WS
  operations and native handoffs. Native queue admission reserves one bounded
  receipt slot (cap 1,024); a rejected queue insertion releases its slot.
  The Hub sends a one-use receipt proof only on the bound direct WebSocket.
  An exact, positive OMP native ACK with matching message and original native
  session IDs can settle after persistence; a definite pre-native failure can
  also settle. Intermediate receipts, replies with missing or mismatched IDs,
  and post-write ambiguity do not. There is no automatic retry. If a disconnect leaves delivery unknown, or
  the deadline expires, the old Hub resumes accepting work without replay.
  Inconclusive old attempts are retained for that process lifetime; resolve
  them out of band or use a deliberate maintenance window, not an automated
  restart or retry.
- On verified exit and free DB/listener, the staged Hub boots on the same
  endpoint. Its startup health record permits coordination but it accepts no
  business traffic before durable activation. Instance and database identity
  must match the expected endpoint. A read-only schema check runs before drain;
  the successor rechecks the current schema 2 WAL database without migrations. A failed **unactivated** candidate
  may be replaced by the previous verified executable using the current DB.
  Once activation is committed, loss of the health response does not trigger a
  blind rollback or traffic replay. No snapshot overwrites newer records.
- A coordinator interruption can leave a durable reservation. Recovery is an
  explicit next invocation, not an unattended restart promise. Defender-owned
  executable digests and the previous artifact are retained. Keep the database's
  WAL/shm together; follow SQLite's backup procedure rather than copying only
  the main file from a live database.
- Only real, newly registered bound connections rebuild native routes; historical
  rows, an OMP surrogate alone, or a surviving desktop process do not establish
  a live WS route. Managed multi-ID identification requires a single identity
  and at most 64 IDs. The adapter confirms the exact generation, identity,
  agent ID, harness, and native session ID before accepting the first delivery.
  Panel watchers re-fetch their state on reconnection.
  An Antigravity Stop lookup failure does not consume genuine attachment flags.
- Mutation responses lost after admission remain unknown. Do not replay sends,
  replies, resends, or native side effects. Consult the original ID/attempt and
  conversation; explicit resend retains its existing confirmed pre-delivery
  failure requirement. A Hub restart is not exactly-once delivery.

## Verification before Dev publication

On GitHub-hosted Windows x64, build once per intended reviewed source/profile
with Rust stable (file ownership uses the Rust 1.89+ standard locking API).
Keep build provenance and executable digests. The checked-in tests cover
competing leases, prepared/draining admission, receipt accounting, exact
binding, old socket cleanup, a synthetic anonymous watcher and durable
terminal ACK on real loopback HTTP/WS, and the no-migration reopen policy.
The synthetic watcher is not a test of the actual panel application. Do not exercise the
coordinator against an installed or signed-in user profile.

Use two distinct approved **managed-capable** fixture builds (for example
the exact source's debug Hub and the intended release Hub). The smoke below is
runner-only and does not treat the old unmanaged stable binary as the baseline:

    python scripts/verify-managed-hub.py --oab <reviewed-oab.exe> \
      --baseline <verified-managed-baseline.exe> --baseline-sha256 <sha> \
      --candidate <verified-managed-candidate.exe> --candidate-sha256 <sha>

Verify actual startup, same external port, different Hub instance, known bad
digest leaving the previous Hub live, continued stdio without re-initialization,
unchanged tools, and one persisted local inbox record. The runner script is
not the native adapter/panel or rollback test. Separately test concurrent
auto-start, busy drain, foreign listener, incompatible version, candidate
failure/rollback, interrupted journal, receipt loss around switch, and recovery
of more than one real registration. Test an actual OMP profile with isolated
synthetic chats on approved runners. Real OMP terminal and route proof is a
separate release gate; a mock inbox or running process is not enough. For
Antigravity, prove only that its chat stays open and no unsupported delivery
or desktop relaunch is attempted, not native recovery. This preview claims neither Unix managed upgrade nor live Tailnet
handoff.

Record the interval from first refusal to ready, per-connector reconnect to
proven registration, first successful post-swap tool call, and drain duration.
Compare serial no-work and ordinary active/delayed-ACK runs against the current
controlled down/up baseline, on the same pinned runner and config. Report
sample size, P50/P95 and timeouts separately, as well as no-change CLI
throughput. The smoke's command duration includes validation and is not the
bridge outage duration. Do not publish a latency benefit without results.

Hard gates: no duplicate dispatch, no loss of committed SQLite state, no
competing writers, no harness restart, no impersonated live route, and safe
rollback/failure reporting. Failure to demonstrate these means no Dev publish.
