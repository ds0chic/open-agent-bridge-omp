# Hub V4: enrollment, switch and recovery

Use `oab up` for first startup or recovery, `oab upgrade-hub` for a running, compatible **V4 → V4** switch, and `oab down` to drain and stop. Switching the Hub does not update the panel, stdio adapter, extensions or native clients. Expect a short interruption while clients reconnect.

## Choose one profile

`--profile` (or `OAB_PROFILE`) selects local state. `--identity` selects a messaging namespace **inside** that Hub. Profile names are case-insensitive, normalized to lowercase and limited to 1–32 ASCII letters, digits, `_` or `-`; Windows device names are reserved.

- `default` normally uses `127.0.0.1:4999`. To leave an existing installation alone, choose a fresh profile and a different unused port. Named profiles do not scan ambient processes and pipes or enable the default Tailscale mesh.
- Use `--port` or `OAB_PORT` for lifecycle commands. If a URL and port are both set, they must agree. Pass the matching numeric loopback URL and profile explicitly to clients. Don't point a new profile at another profile's database.
- The state root is `AGENT_BRIDGE_STATE_DIR` or `~/.open-agent-bridge`. A new database is `<root>/profiles/<name>/registry-v2.sqlite`. The default profile discovers an existing `<root>/registry-v2.sqlite` **in place**. If both exist and differ, reconcile them offline; `--db` cannot override an existing binding. For a nonstandard location give the original absolute `--db` path on first enrollment.

```powershell
# Fresh profile only. Leave 4999 untouched.
oab up --profile dev --port 5002 --no-migrate
oab status --profile dev --backend-url http://127.0.0.1:5002
oab-panel --profile dev --backend-url http://127.0.0.1:5002
```

For OMP, install in the intended scope, e.g. `oab setup omp --project . --profile dev --backend-url http://127.0.0.1:5002` from the chosen project. This edits the project's connector configuration; a profile alone does not isolate a host's configuration. Restart OMP once. A stdio client instead uses `oab mcp start --profile dev --backend-url http://127.0.0.1:5002`.

## First V2/V3 → V4 enrollment (maintenance window)

1. Pause automatic starters. Stop the legacy Hub using its own controls. Verify the exact owner exited, the endpoint is free and there are no other writers. Preserve its package and configuration separately. Legacy Hubs cannot perform the V4 drain handshake.
2. From a trusted V4 package, run `oab up --profile default --port <original-port>` for the original default installation, substituting its actual port. **Only do this for the installation you intend to migrate.** Only an explicit `oab up` converts an existing database. A client that starts the Hub by itself, `oab up --no-migrate` and an `oab-server` started directly (the DSH plugin does that) can initialize a new database, but refuse an older one and print the command to run.
3. The server reserves the endpoint and obtains the database writer lease before migration. SQLite Backup includes committed WAL pages in `<db>.v2.bak` or `<db>.v3.bak`. Migration rebuilds pending and deduplication indexes without discarding historical ACK conflicts or treating expiry markers as delivery. `PRAGMA user_version=4` commits in that transaction.
4. Verify the selected profile, actual database, port, Hub version and recent messages before resuming clients. Reconfigure changed connectors separately. An old control directory is not an enrollment record.

**Rollback depends on the committed schema, not the number of new messages.** Before commit, verify the old schema offline before restarting the old package. After commit, never run that package against the V4 file. To return to the old version, follow [offline restore](../backend/crates/oab-store/MIGRATION.md). Preserve the complete current database and side files separately. Restoration loses changes since the backup; never mix WAL files or replace a live database.

## From 2.3.0 or 2.4.0 (database schema 5 → 6)

This release stores who paused a conversation, so it changes the database. `upgrade-hub` cannot cross a schema change: it refuses and leaves the old Hub running. Neither can a client that starts the Hub by itself, nor `oab-server` started directly. They refuse, change nothing and print the `oab up` command with its path, digest, profile and port. Take a short offline step instead. Use the `oab` of the new package for all of it, and your own profile and port:

```powershell
# Close the clients first, or one of them may start the old Hub again in between.
oab down --profile default --port 4999
$server = "C:\OAB\new\bin\oab-server.exe"
oab up --profile default --port 4999 --binary $server --sha256 (Get-FileHash $server).Hash
oab conversations list --paused
```

- `--binary` and `--sha256` are needed once. Without them `oab up` starts the package that this profile used last, which is the old one, and refuses. Compare the digest with the package manifest first.
- `oab up` first writes a verified copy, `<db>.v5.bak`. `oab down` already wrote one, so expect a second, `<db>.v5.<timestamp>.bak`. Messages, receipts and turn counts do not change.
- `oab up` waits 20 seconds for the Hub. A very large database can take longer. The migration then goes on in the background: wait, and run the same command again. A migration that was killed changes nothing; the next one removes the partial copy it left (`.oab-backup-<db>.*`).
- A pair of agents that 2.4.0 locked at its turn limit opens with the next plain message. Every other paused conversation stays paused until you resume it, because 2.4.0 did not record who paused it. That includes a limit that a request had set lower than the stored one.
- For the same reason, a pause that a person set in 2.4.0 when the conversation had already used all its turns looks like a limit pause. It also opens with the next plain message. If it must stay closed, run `oab conversations pause <id>` before the clients come back.
- To go back, stop the new Hub, restore the newest `.v5` backup as described in [offline restore](../backend/crates/oab-store/MIGRATION.md), then run `oab up` of the old package with its own `--binary` and `--sha256`. 2.4.0 refuses a schema 6 file and does not damage it. Messages sent since the upgrade are not in the backup.

## Compatible V4 replacement

Both packages must use the same database schema. `oab-server --check-config` prints it.

Keep both complete packages in different directories. Verify the candidate's provenance first. `--sha256` is the trusted SHA-256 of the **server executable**, not the ZIP; a locally calculated digest alone does not establish provenance.

```powershell
# $expectedSha256 comes from the verified package manifest.
oab upgrade-hub --profile dev --port 5002 --binary C:\OAB\B\bin\oab-server.exe --sha256 $expectedSha256
oab status --profile dev --backend-url http://127.0.0.1:5002
# When finished, stop only this profile:
oab down --profile dev --port 5002
```

- The CLI holds switch locks for this operation only, verifies the running generation and preflights both packages. The Hub holds the profile and database leases while it owns them. Lock files remain on disk; don't delete them.
- `POST /admin/drain` and `POST /admin/shutdown` require a direct local request and the current admin bearer token. Use the CLI. No public shutdown alias is supported.
- During drain, new work receives HTTP 503 (`hub_draining`, `Retry-After: 1`). The five-second idle budget covers admitted work and queued database writes, not the drain request itself, idle sockets, external model turns, backup or total switch time. A timeout or failed backup aborts the switch.
- The CLI requires positive drain confirmation for the original generation, exit, released leases and a verified `<db>.v<schema>.bak`. It starts the candidate without migration. Before activation it checks the provisional listener against the expected binary digest, version, process creation identity, instance, profile, database, schema and port. It checks readiness again against the published runtime. A PID or a responding `/health` endpoint alone is insufficient.

## Interrupted switch

- Missing drain confirmation: no replacement is launched. A canceled request can still complete. Check which generation actually owns the endpoint before retrying; never kill an unrelated PID or seize a port.
- Candidate failed: automatic restart of the previous package requires free leases and the unchanged schema. It reuses the current database; it does not roll back data. If the CLI reports that the old Hub restarted, the upgrade still failed.
- If offline, resolve any conflict and retry `oab up --profile dev --port 5002 --no-migrate`. It reuses the last bound executable and digest. If that package moved, pass `--binary` and `--sha256` together for a trusted compatible replacement. A missing database or unverified schema requires offline investigation, not a fresh empty database.

`<root>/profiles/<name>/runtime.json` describes the last published owner and contains a **plaintext admin token**. It is not a lock or proof of liveness. Protect it, the database, backups and `logs/` (`hub.log`, `mcp-<client>.log`) as private data. Startup errors can include the last 30 log lines. Redact before sharing. This is a single-OS-user design, not isolation from other processes running as that user.

## Evidence required

[Windows CI](../.github/workflows/ci.yml) separates synthetic checks from [the real-process gate](../scripts/v4_windows.py). Require a matching manifest for both Hub binaries, CLI, extension, panel and OMP 19.6.0. These are acceptance requirements, not claims of a passing run:

- Check two fixed OMP sessions against separate native transcripts and exact receipts. Hold one turn busy for over six seconds across A/B, then verify crash/reconnect and the original stdio connection. The <100 ms target covers only `session_start` to `hello_ok`, not process launch. Both sessions are measured; the faster one must meet it and neither may take 2 s, because the host shares this time and a slow runner alone can cost one session over 100 ms.
- Exercise the deny-only proxy, verify no PowerShell startup by the extension and check Herdr install/reinstall under Windows PowerShell 5.1. Test other connectors separately; OMP results do not establish their compatibility.
- The expected schema, protocol and `protocolMajor` are read from the source at the checked-out commit, so the gate must run from the commit that built its inputs. A version bump needs no edit in the scripts.
- Every step has a name and its own limit. A failure ends the run at once with one line, `GATE FAILED: step "..." failed after N s: <cause>`; a stuck step also prints the stack of the worker. The 420 s overall limit is only a backstop.
- The gate reads `oab` through real pipes. If a process started by `oab` keeps them open after `oab` exits, it fails and says so: any script or agent that captures the command would hang the same way.
- CI panel `--self-check` tests HTTP, not a visible window. The separate ordinary-user `--headed` gate must retain the same visible window handle and readable profile and A/B titles.

See [API and delivery semantics](api-contract.md) for safe retries.

### Repeated drains and older CLIs

Run upgrades, shutdowns **and reversals** with the updated `oab` CLI from its versioned package directory. Older CLIs recognize only the first `<db>.v<schema>.bak` name, so after a valid older backup already exists they can report failure even though the Hub stopped. The updated CLI verifies the current Hub receipt and the exact newly written backup, including numbered siblings; it does not replace earlier good backups. Existing MCP client processes do not need to be restarted to use this separate lifecycle command.
