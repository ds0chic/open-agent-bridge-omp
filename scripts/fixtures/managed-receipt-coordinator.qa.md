# Exact managed coordinator receipt QA (implementation gate)

Product source: `a0e2e4b99510ad4c8a78dd316724764c2d59a3d0`, tree
`c7b5dfb293b551055e16381988b0f547d66607e6`. This is an acceptance design,
not an executed test or a release claim.

Use two fresh hosted Windows temporary lifecycle scopes on 127.0.0.1:4999.
Production oab.exe plus exact debug-baseline and release-candidate Hub images,
built locked before adding any isolated test driver to the build tree.
The driver is not packaged, and must not touch profiles, installed services,
or unknown processes. Command stages and match booleans only, no raw frame
output.

Reuse the ordinary, typed synthetic adapter contract from
`oab-server/src/regression_tests/managed.rs`: bind a single own synthetic
agent/identity/native session using the real scoped WS acceptance; send one
regular channel message to that agent, validate that the delivery identifies
the exact persisted message/conversation/attempt/native session; use only
the reservation proof issued for this same delivery when reporting its receipt.
Confirm the actual intermediate event persisted, then hold terminal receipt
behind one test-owned event. No synthetic success via force-write or DB edit.

* Delayed terminal. Launch the real upgraded image through oab upgrade-hub
  only after observing the intermediate receipt. Wait for exact old instance's
  health to show draining while the send remains pending. Require old instance
  still serving read-only health and active coordinator, send the single valid
  terminal once, then require coordinator succeeds, new managed instance with
  same DB, one durable message and precisely the expected intermediate plus
  terminal receipt for attempt 1.
* Lost terminal. Repeat in a fresh isolated scope; after verified intermediate
  and draining state, disconnect only that owned synthetic client and withhold
  terminal. The real coordinator must fail within the bounded drain budget
  and leave the same committed DB, artifact, instance and owner ready.
  No terminal state or new attempt may appear. A separate owned ordinary
  local request must succeed after ready is restored. Don't recreate or
  embellish any authorization/abuse scenario.

Use event barriers and a single deadline per wait. An absent phase is a failure,
not a delay or fabricated oracle. Cohort is independent of genuine OMP,
its background helpers, GUI, and prior rollback fixture. No no-ACK replay
proof is being asserted beyond the exact one lost receipt case.

Implementation boundary to review: prior synthetic AppState fixture uses an
in-process random-port Hub and cannot invoke the real fixed-port Windows
coordinator. A standalone driver must exercise normal WS/HTTP on the live
isolated managed process and verify ownership prior to stop. Cargo test-only
dependencies (reqwest, tokio-tungstenite) already exist; build the exact
production binaries separately, then compile a dedicated QA integration-test
target with an untracked overlay in disposable worktree. No product feature
or shipped test hook. The driver must retain owned cleanup coverage for known
managed instance across both outcomes and fail absent exact vacancy after down.
