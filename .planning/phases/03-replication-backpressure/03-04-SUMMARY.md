---
phase: 03-replication-backpressure
plan: 04
subsystem: testing

tags: [xunit, tcp, replication, convergence, integration-test]

# Dependency graph
requires:
  - phase: 03-replication-backpressure (plan 03)
    provides: ReplicationSender -- per-replica bounded-channel producer/sender unit, with its public StartAsync/DisposeAsync/LastSentSeq/IsConnectionFaulted surface, wired into Program.cs's bootstrap
provides:
  - "NodeClusterFixture extended with SenderToB/SenderToC, replicating identically to Program.cs for every IClassFixture<NodeClusterFixture> consumer"
  - "ReplicationTests.cs -- two real-socket facts proving REPL-01 (SET/DEL convergence with Primary-assigned seq; multiple writes over one never-faulted persistent connection per replica)"
affects: [03-05-PLAN]

# Tech tracking
tech-stack:
  added: []
  patterns:
    - "Shared test fixture wires production replication exactly as Program.cs does, so every pre-existing Phase 1/2 test becomes an implicit regression check on the replication layer"
    - "Convergence proven via KeyValueStore.WaitForAppliedSeqAsync as the sole synchronization signal -- zero Task.Delay/Thread.Sleep in test code"

key-files:
  created: []
  modified:
    - tests/DistributedCache.Tests/NodeClusterFixture.cs
    - tests/DistributedCache.Tests/ReplicationTests.cs
    - tests/DistributedCache.Tests/PrimaryWriteTests.cs

key-decisions:
  - "PrimaryWriteTests' Phase 2 fact Set_OnPrimary_AcksWithoutAnyReplicaInvolvement was renamed to Set_OnPrimary_AcksFromLocalApplyThenReplicasEventuallyConverge and its assertions inverted (await convergence instead of asserting absence), exactly as that fact's own comment predicted two phases ago ('this assertion will be *replaced* there'). Not a plan file per the frontmatter's files_modified list, but a direct, foreseen consequence of Task 1 making the shared fixture genuinely replicate -- documented as a Rule 1 auto-fix rather than silently left red or skipped."

patterns-established: []

requirements-completed: [REPL-01]

# Metrics
duration: ~25min
completed: 2026-12-14
---

# Phase 3 Plan 4: NodeClusterFixture Replication Wiring + REPL-01 Convergence Tests Summary

**`NodeClusterFixture` now dials both `ReplicationSender`s identically to `Program.cs`'s bootstrap, and two new real-socket facts in `ReplicationTests.cs` prove a Primary `SET`/`DEL` converges on both Replica stores with the Primary-assigned seq, with the one Phase 2 test whose own comment predicted this change fixed to assert convergence instead of its absence.**

## Performance

- **Duration:** ~25 minutes (worktree sync + both tasks + verification + fixing a predicted regression)
- **Tasks:** 2/2 completed
- **Files modified:** 3 (0 created, 3 modified)

## Accomplishments
- `NodeClusterFixture` exposes `SenderToB`/`SenderToC`, both constructed from `Primary.Store` (never a replica's store), started in `InitializeAsync` only after all three `NodeServer.Start()` calls, and disposed in `DisposeAsync` before the tracked clients and the three `StopAsync` calls -- mirroring `Program.cs`'s bootstrap ordering exactly.
- `ReplicationTests.cs` now has two real facts:
  - `SetThenDel_OnPrimary_EventuallyAppliesOnBothReplicas` -- a SET converges on both `ReplicaB`/`ReplicaC` stores with the Primary-assigned seq (not a replica-allocated one); a subsequent DEL converges as a tombstone (`Value == null`, key still present via `TryGetEntry` returning `true`, its own seq), proving `ApplyReplicated`'s single idempotency gate works for SET and DEL alike.
  - `MultipleWritesOnPrimary_AreDeliveredOverOnePersistentConnectionPerReplica` -- five sequential writes converge on both replicas with `IsConnectionFaulted == false` and `LastSentSeq >= lastSeq` on both senders, the observable evidence of one dial-once-and-reuse connection per replica rather than per-write reconnection.
- Fixed a direct, predicted regression: `PrimaryWriteTests.Set_OnPrimary_AcksWithoutAnyReplicaInvolvement` asserted the Phase 2 boundary (no replica ever sees the write) which Task 1 makes false by design; its own in-code comment from Phase 2 explicitly said this assertion would be replaced once replication landed. Renamed and rewritten to await convergence instead.
- Convergence in every fact is awaited via `KeyValueStore.WaitForAppliedSeqAsync` -- zero `Task.Delay`/`Thread.Sleep` in either modified test file (verified by source-level grep, excluding `///` doc comments that merely name the banned APIs in prose).
- Full suite: 51/51 green (up from 50 -- net +1 fact after replacing the 1-fact scaffold with 2 real facts), confirmed green across two full consecutive `dotnet test` runs and three consecutive filtered `ReplicationTests` runs with no flakiness.
- Zero new NuGet packages.

## Task Commits

Each task was committed atomically:

1. **Task 1: Wire the Primary's two ReplicationSenders into NodeClusterFixture (+ fix the predicted PrimaryWriteTests regression)** - `c41e66f` (feat)
2. **Task 2: Prove REPL-01 -- SET and DEL on the Primary converge on both Replicas over persistent connections** - `a890dd0` (feat)

_Note: SUMMARY.md and plan metadata will be committed separately per worktree execution protocol._

## Files Created/Modified
- `tests/DistributedCache.Tests/NodeClusterFixture.cs` -- added `SenderToB`/`SenderToC` properties constructed in the constructor from `Primary.Store`; `InitializeAsync` changed from `Task` to `async Task`, starting both senders after all three listeners bind; `DisposeAsync` cancels a new `_cts`, disposes both senders, then proceeds with the existing client/listener teardown.
- `tests/DistributedCache.Tests/ReplicationTests.cs` -- replaced the scaffold's single placeholder fact with two real facts (`SetThenDel_OnPrimary_EventuallyAppliesOnBothReplicas`, `MultipleWritesOnPrimary_AreDeliveredOverOnePersistentConnectionPerReplica`) proving REPL-01's convergence and persistent-connection guarantees over real loopback sockets.
- `tests/DistributedCache.Tests/PrimaryWriteTests.cs` -- renamed and rewrote `Set_OnPrimary_AcksWithoutAnyReplicaInvolvement` to `Set_OnPrimary_AcksFromLocalApplyThenReplicasEventuallyConverge`, which now awaits and asserts convergence instead of asserting the write never reaches either replica.

## Decisions Made
- See `key-decisions` in frontmatter: the `PrimaryWriteTests` fix was treated as a Rule 1 auto-fix (a test asserting now-incorrect behavior, with its own prior comment predicting exactly this outcome), not a scope-creep addition -- it was a mandatory consequence of Task 1's acceptance criteria explicitly requiring `PrimaryWriteTests` to stay green with replication live.
- Used `>=` rather than `==` for `LastSentSeq` assertions in Fact 2, per the plan's own guidance, because `NodeClusterFixture` is an `IClassFixture` shared across both facts in the class and xUnit's fact execution order is not guaranteed.

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 1 - Bug] Fixed `PrimaryWriteTests` fact asserting the now-false "no replica involvement" claim**
- **Found during:** Task 1 verification (`dotnet test` after wiring the senders)
- **Issue:** `Set_OnPrimary_AcksWithoutAnyReplicaInvolvement` asserted `_fixture.ReplicaB/C.Store.TryGetEntry("beta", out _)` is `false` -- true in Phase 2 (no replication existed), now false by design once Task 1 made the fixture genuinely replicate. The fact's own Phase 2 comment explicitly predicted this: "this assertion will be *replaced* there (replicas will then converge), not deleted silently."
- **Fix:** Renamed to `Set_OnPrimary_AcksFromLocalApplyThenReplicasEventuallyConverge`; replaced the two `Assert.False` calls with `WaitForAppliedSeqAsync` awaits followed by `Assert.True`/`Assert.Equal` on both replica stores, preserving the PRIM-01 proof (ack is from local apply alone) while extending it to prove eventual convergence.
- **Files modified:** `tests/DistributedCache.Tests/PrimaryWriteTests.cs`
- **Verification:** `dotnet test` full suite green (51/51), confirmed on two consecutive runs.
- **Committed in:** `c41e66f` (part of Task 1 commit, since it is a direct consequence of that task's wiring change)

---

**Total deviations:** 1 auto-fixed (Rule 1)
**Impact on plan:** Necessary for correctness -- the plan's own acceptance criteria for Task 1 required `PrimaryWriteTests` to stay green with replication live, and the fix was explicitly pre-announced by the pre-existing test's own comment. No scope creep.

## Issues Encountered
- **Worktree/main branch divergence (resolved, same pattern as plans 03-01/03-02/03-03):** This worktree's branch was behind `main`'s tip (still at the Phase 2 completion commit), while `main` already carried Wave 1 and Wave 2's merged work (`03-01` through `03-03`) plus all Phase 3 planning docs. Resolved via `git merge --ff-only main` before any task work began.
- **Transient cwd drift during initial verification (self-caught, no lasting impact):** Early `dotnet build`/`dotnet test`/`grep` invocations in this session used an explicit `cd "C:/code/DistributedCacheRavenDB"` (the main repo root, not this worktree) and so silently ran against stale pre-edit files, returning misleadingly "green" results. Caught before any commit by noticing the grep line numbers didn't match the edited file; all verification afterward ran with the shell's default cwd (confirmed via `pwd`/`git rev-parse --show-toplevel` to be the worktree) and no `cd` to the main repo path. No incorrect commit resulted.

## User Setup Required

None -- no external service configuration required.

## Next Phase Readiness
- `NodeClusterFixture` now exposes a genuinely replicating cluster to every consumer; plan 03-05 (REPL-02/REPL-03 backpressure proofs) is written against this exact fixture surface (`SenderToB`/`SenderToC`, `BeforeSend`, `ChannelCount`/`IsChannelFull`/`Lag`) and needs no further fixture changes.
- REPL-01 is now proven end to end over real sockets with zero timing-based synchronization.
- No blockers. The next wave's worktree should be spawned after this plan's commits are merged to `main`.

---
*Phase: 03-replication-backpressure*
*Completed: 2026-12-14*

## Self-Check: PASSED

- FOUND: tests/DistributedCache.Tests/NodeClusterFixture.cs
- FOUND: tests/DistributedCache.Tests/ReplicationTests.cs
- FOUND: tests/DistributedCache.Tests/PrimaryWriteTests.cs
- FOUND: .planning/phases/03-replication-backpressure/03-04-SUMMARY.md
- FOUND commit: c41e66f (Task 1)
- FOUND commit: a890dd0 (Task 2)
- FOUND commit: 561c6d2 (SUMMARY)
