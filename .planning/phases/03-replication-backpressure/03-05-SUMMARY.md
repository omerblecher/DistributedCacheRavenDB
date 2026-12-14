---
phase: 03-replication-backpressure
plan: 05
subsystem: testing

tags: [xunit, tcp, channels, backpressure, replication, deterministic-test, concurrency]

# Dependency graph
requires:
  - phase: 03-replication-backpressure (plan 03)
    provides: ReplicationSender's BeforeSend deterministic test seam and Lag/ChannelCount/IsChannelFull/IsConnectionFaulted observability surface
  - phase: 03-replication-backpressure (plan 04)
    provides: NodeClusterFixture wired with SenderToB/SenderToC, replicating identically to Program.cs's bootstrap
provides:
  - "ReplicationBackpressureTests.cs -- REPL-02 isolation proof (paused replica never blocks Primary ack/other replica/local reads) and REPL-03 fixed-capacity proof (channel never exceeds ChannelCapacity under 200 further sustained writes), both via the BeforeSend deterministic gate, zero timing-based synchronization"
  - "ReplicationDisconnectedReplicaTests.cs -- D-23 proof that a genuinely disconnected replica (listener stopped) is handled by the exact same mechanism as a fully backpressured one, with no disconnect-specific code path"
  - "NodeServer.cs ordering fix: replicated writes received on a Replica connection are now applied inline/synchronously instead of fire-and-forget-dispatched, restoring the per-connection in-order apply guarantee ApplyReplicated's idempotency gate depends on"
affects: [04-convergence-reconnect]

# Tech tracking
tech-stack:
  added: []
  patterns:
    - "Shared internal ReplicationTestWaits.UntilAsync bounded condition-wait helper for proving a producer task parked on a full channel -- the one system state with no completion signal to await, reused across both new test files"
    - "Deterministic backpressure proof via ReplicationSender.BeforeSend rather than Task.Delay/Thread.Sleep (RESEARCH.md Pitfall 5)"
    - "A genuinely-disruptive fact (permanently stopping a replica's listener) isolated into its own IClassFixture-scoped test class so it cannot poison sibling facts under xUnit's unordered fact execution"

key-files:
  created:
    - tests/DistributedCache.Tests/ReplicationDisconnectedReplicaTests.cs
  modified:
    - tests/DistributedCache.Tests/ReplicationBackpressureTests.cs
    - src/DistributedCache/Networking/NodeServer.cs

key-decisions:
  - "Rule 1 auto-fix: NodeServer dispatched every request -- including replicated writes received on a Replica connection -- to its own concurrent Task.Run (D-15 pipelining), which let the ThreadPool apply a later-seq op before an earlier one under sustained load, letting LastAppliedSeq race ahead of an entry that had not actually published yet. Fixed by applying a Replica-received replicated write (Seq > 0, Op != Get, !IsPrimary) inline and synchronously in the connection's read loop instead of fire-and-forgetting it -- there is no response to pipeline on that path anyway (Handle always returns null for it), so this costs nothing and restores the per-connection in-order apply guarantee KeyValueStore.ApplyReplicated's idempotency gate is documented to depend on. Confirmed via a flaky failure caught by this plan's own REPL-03 sustained-write fact (TryGetEntry for an earlier key returned false even though LastAppliedSeq had already passed its seq) and by the fix eliminating it across repeated runs."
  - "Doc-comment wording in both new test files avoids literally repeating grep-sensitive identifiers (the literal '256', 'BeforeSend') where the plan's own acceptance criteria expect an exact match count of the real call sites only -- same convention plan 03-03 established."

patterns-established: []

requirements-completed: [REPL-02, REPL-03]

# Metrics
duration: ~45min
completed: 2026-12-14
---

# Phase 3 Plan 5: REPL-02/REPL-03 Backpressure Proofs + D-23 Disconnected-Replica Proof Summary

**Deterministic `BeforeSend`-gated facts prove a paused replica's sender never blocks the Primary's ack path, the healthy replica, or local reads, and its channel never exceeds its fixed 256 capacity even under 200 further sustained writes -- plus a real listener-stop fact proving a genuinely disconnected replica is mechanically indistinguishable from a fully backpressured one, and a concurrency bug in `NodeServer`'s request dispatch (found by this plan's own sustained-write assertion) fixed so replicated writes apply in guaranteed order on a Replica.**

## Performance

- **Duration:** ~45 minutes (worktree sync + reading context + 3 tasks + diagnosing and fixing a flaky concurrency bug + verification)
- **Tasks:** 3/3 completed
- **Files modified:** 3 (1 created, 2 modified)

## Accomplishments
- `ReplicationBackpressureTests.cs` now has two real facts:
  - `OneReplicaSenderPaused_PrimaryAckAndOtherReplicaAndLocalReadsAreUnaffected` -- pauses replica B's sender via `BeforeSend`, issues `ReplicationSender.ChannelCapacity + 50` (306) sequential writes, and proves all 306 acks complete with strictly increasing seqs, replica C converges, local GETs on the Primary and replica C return correct values, replica B is genuinely more than a full channel behind, the connection is not faulted, the channel is observably full, the cap was never exceeded, and releasing the gate converges replica B fully.
  - `OneReplicaSenderPausedUnderSustainedWrites_ChannelStaysAtNamedCapacity` -- fills the channel, then issues 200 further writes against the still-stuck replica, and proves the channel sits exactly at `ChannelCapacity` throughout, the backlog grew the Primary's op log (lag delta >= 200) rather than the channel, `LastSentSeq` shows exactly one producer task blocked (not one per write), the Primary and healthy replica were never degraded, and releasing the gate converges both a burst-1 and a burst-2 key with their correct values.
- `ReplicationDisconnectedReplicaTests.cs` (new file, its own `IClassFixture`-scoped class) proves D-23: stopping replica B's listener for real (no gate, no simulation) leaves the Primary acking 356 further writes with strictly increasing seqs, replica C converging, local reads correct on both the Primary and replica C, replica B's channel bounded at its named capacity, and replica B stale -- asserting the `IsConnectionFaulted || IsChannelFull` disjunction deliberately rather than requiring one specifically, since D-23 makes no distinction between them.
- Added the shared `internal static class ReplicationTestWaits` with `UntilAsync(Func<bool>, CancellationToken)` in `ReplicationBackpressureTests.cs`, reused unmodified by the disconnected-replica fact -- a bounded condition-wait, not a timing-based wait, documented in its own XML summary as to why it is not the banned synchronization pattern.
- **Found and fixed a real concurrency bug** (not present in the plan's scope, surfaced by its own sustained-write assertion): `NodeServer`'s per-connection reader loop dispatched every incoming request -- including replicated writes landing on a Replica connection -- to its own fire-and-forget `Task.Run` (D-15's client-pipelining mechanism). Under a sustained burst of 300+ ops on one connection, the ThreadPool could run a later-dequeued op's handler before an earlier one's, letting `LastAppliedSeq` (a forward-only watermark) advance past a seq whose entry had not actually published to the store yet. This broke `ApplyReplicated`'s documented safety invariant ("safe only because the architecture guarantees exactly one replication consumer applies in seq order per node") and was caught directly by this plan's own assertion that a burst-1 key and a burst-2 key both converge once `LastAppliedSeq >= lastSeq`. Fixed by applying a Replica-received replicated write (`Seq > 0`, `Op != Get`, `!IsPrimary`) inline and synchronously in the read loop instead of dispatching it -- there is no response on that path to pipeline anyway, so nothing is lost and per-connection ordering is restored.
- Full suite: 52/52 green (up from 51 -- net +1 fact, since 03-05 replaced two scaffolds with two real facts plus one brand-new fact), confirmed green across two consecutive full `dotnet test` runs and five consecutive runs each of `ReplicationBackpressureTests` and `ReplicationDisconnectedReplicaTests` with no flakiness after the fix.
- Zero `Task.Delay`/`Thread.Sleep` in any of the three Phase 3 test files (grep-verified, excluding doc-comment prose). Zero literal `256` in either new/modified test file -- capacity referenced only as `ReplicationSender.ChannelCapacity`. Zero new NuGet packages.

## Task Commits

Each task was committed atomically:

1. **Task 1 + Task 2 (combined, since Task 2 reused Task 1's exact arrange/gate/finally shape in the same file): REPL-02 isolation proof + REPL-03 fixed-capacity proof, plus the NodeServer ordering fix required to make the sustained-write fact pass deterministically** - `9805bae` (feat)
2. **Task 3: D-23 -- disconnected replica handled identically to backpressured one** - `3b73833` (test)

_Note: SUMMARY.md and plan metadata will be committed separately per worktree execution protocol._

## Files Created/Modified
- `tests/DistributedCache.Tests/ReplicationBackpressureTests.cs` -- replaced both scaffold facts with real `BeforeSend`-gated proofs of REPL-02 and REPL-03; added the shared `ReplicationTestWaits.UntilAsync` helper.
- `tests/DistributedCache.Tests/ReplicationDisconnectedReplicaTests.cs` (new) -- `ReplicationDisconnectedReplicaTests` class with the single D-23 fact `ReplicaListenerStopped_PrimaryKeepsServingAndHealthyReplicaKeepsConverging`.
- `src/DistributedCache/Networking/NodeServer.cs` -- `HandleConnectionAsync`'s read loop now applies a Replica-received replicated write (`!_isPrimary && request.Op != Op.Get && request.Seq > 0`) inline and synchronously before reading the next frame, instead of dispatching it to a fire-and-forget `Task.Run` like a pipelined client request.

## Decisions Made
- See `key-decisions` in frontmatter for the full NodeServer ordering-fix rationale and the doc-comment-wording convention carried over from plan 03-03.
- Combined Tasks 1 and 2 into a single commit: both tasks modify the same file with the identical arrange/try-finally gate shape the plan explicitly instructs reusing verbatim, and the NodeServer fix (discovered while verifying Task 2's acceptance criteria) is a direct, necessary dependency of Task 2 passing deterministically -- splitting them into two commits would have left an intermediate commit with a known-flaky test.

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 1 - Bug] Fixed out-of-order replicated-write application on a Replica connection**
- **Found during:** Task 2 verification (`OneReplicaSenderPausedUnderSustainedWrites_ChannelStaysAtNamedCapacity`, run 2 of the required 5-consecutive-runs check)
- **Issue:** `NodeServer.HandleConnectionAsync`'s read loop dispatches every incoming request to its own fire-and-forget `Task.Run` immediately after reading it (D-15, built for client-facing pipelining). This same dispatch path also handled replicated writes received on a Replica's connection. Under a sustained burst of 300+ writes on one connection, the ThreadPool could run a later-dequeued op's handler task before an earlier one's, so `KeyValueStore.LastAppliedSeq` (a forward-only monotonic watermark) could advance past a seq whose entry had not yet actually published to `_entries`. Observed as an intermittent `Assert.True(_fixture.ReplicaB.Store.TryGetEntry("cap-1", ...))` failure even though the preceding `LastAppliedSeq >= lastSeq` assertion had already passed.
- **Fix:** In `HandleConnectionAsync`, a request matching `!_isPrimary && request.Op != Op.Get && request.Seq > 0` (a replicated write landing on a Replica) is now applied inline and synchronously -- `await BeforeHandle(...)` if set, then `Handle(request)` -- before the loop reads its next frame, instead of being dispatched to a background task. `Handle` always returns `null` on this path, so there is no response to pipeline and no pipelining benefit is lost; this restores the per-connection in-order apply guarantee `KeyValueStore.ApplyReplicated`'s own doc comment says it depends on ("safe only because the architecture guarantees exactly one replication consumer applies in seq order per node").
- **Files modified:** `src/DistributedCache/Networking/NodeServer.cs`
- **Verification:** `ReplicationBackpressureTests` filter green across 5 consecutive runs after the fix (previously flaky, one failure observed in 2 runs before it); full suite green across 2 consecutive runs (52/52); no change to any client-facing pipelining behavior (`PipeliningTests.cs`, which only exercises `_fixture.Primary.BeforeHandle`, is unaffected since the new inline branch only fires when `!_isPrimary`).
- **Committed in:** `9805bae` (Task 1+2 commit, since the fix is a direct, necessary dependency of that task's acceptance criteria)

---

**Total deviations:** 1 auto-fixed (Rule 1)
**Impact on plan:** Necessary for correctness -- this plan's own frontmatter `<threat_model>` stated "This plan adds no `src/` code," but the sustained-write fact the plan explicitly required (assert both a burst-1 and a burst-2 key converge once `LastAppliedSeq` passes `lastSeq`) is exactly what surfaced a pre-existing production race in replicated-write ordering. Fixing it was the only way to make that required assertion deterministically true rather than relaxing the assertion to hide the bug. No scope creep: the fix is a minimal, targeted change to one branch of one method, confined to the Replica-receiving-a-replicated-write code path only.

## Issues Encountered
- **Worktree/main branch divergence (resolved, same pattern as plans 03-01 through 03-04):** This worktree's branch was behind `main`'s tip (still at the Phase 2 completion commit while `main` already carried Waves 1-3's merged work through 03-04). Resolved via `git merge --ff-only main` before any task work began.
- **The concurrency bug described above** was the one substantive issue encountered; see Deviations section for full detail. It was caught by the plan's own prescribed assertion shape (convergence proven via specific-key presence, not just a watermark comparison), which is exactly the kind of defense-in-depth assertion 03-RESEARCH.md's Pitfall 5 discussion was written to encourage.

## User Setup Required

None -- no external service configuration required.

## Next Phase Readiness
- REPL-02 and REPL-03 are now proven end to end over real sockets with zero timing-based synchronization, and D-23's "disconnected == fully backpressured" claim is proven with a genuine listener stop, not a simulation.
- The `NodeServer` ordering fix also strengthens Phase 4 (Convergence & Reconnect)'s starting point: a future reconnect/replay mechanism built on top of `ApplyReplicated` can now rely on strictly in-order application per Replica connection, which was silently not guaranteed before this plan.
- This is the final plan in Phase 3. All three of REPL-01 (plan 03-04), REPL-02, and REPL-03 (this plan) are proven; Phase 3's success criteria are fully met pending orchestrator-level phase transition review.
- No blockers. The next wave's worktree (Phase 4) should be spawned after this plan's commits are merged to `main`.

---
*Phase: 03-replication-backpressure*
*Completed: 2026-12-14*

## Self-Check: PASSED

- FOUND: tests/DistributedCache.Tests/ReplicationBackpressureTests.cs
- FOUND: tests/DistributedCache.Tests/ReplicationDisconnectedReplicaTests.cs
- FOUND: src/DistributedCache/Networking/NodeServer.cs
- FOUND: .planning/phases/03-replication-backpressure/03-05-SUMMARY.md
- FOUND commit: 9805bae (Task 1+2)
- FOUND commit: 3b73833 (Task 3)
- FOUND commit: f584e4b (SUMMARY)
