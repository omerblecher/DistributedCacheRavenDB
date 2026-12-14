---
phase: 06-stress-testing-documentation-delivery
plan: 01
subsystem: testing
tags: [xunit, tcp, concurrency, stress-test, loopback]

# Dependency graph
requires:
  - phase: 05-read-your-writes
    provides: CacheClient.LastWrittenSeq/RecordWrittenSeq ratcheting read token, KeyValueStore.WaitForAppliedSeqAsync bounded-wait convergence primitive
provides:
  - ConcurrentStressTests.cs with the one genuinely concurrent, multi-node, multi-task stress fact exercising SET/GET/DEL simultaneously across all three nodes over real loopback TCP
  - Measured post-change totals (62 facts across 20 fact-bearing files, 23 .cs files) for plan 06-03's DESIGN.md test section to cite
affects: [06-02, 06-03]

# Tech tracking
tech-stack:
  added: []
  patterns: ["Concurrent Task.Run fan-out over pre-connected CacheClient arrays with sequential (non-concurrent) connection setup via NodeClusterFixture.ConnectAsync, joined via Task.WhenAll + ContinueWith to avoid short-circuiting on first fault"]

key-files:
  created:
    - tests/DistributedCache.Tests/ConcurrentStressTests.cs
  modified: []

key-decisions:
  - "StressTaskCount=24, IterationsPerTask=12, SharedKeyCount=4, DeadlockGuard=60s - all within CONTEXT.md D-43's discretion band, declared as named constants per the suite's no-bare-magic-numbers convention"
  - "Connection phase (48 CacheClient connections: 24 writers against Primary + 24 readers spread round-robin across Primary/ReplicaB/ReplicaC) is strictly sequential before fan-out, because NodeClusterFixture._clients is a plain non-thread-safe List<CacheClient>"
  - "Writes issued exclusively via writers[t] (Primary-only, per D-43 write-only-on-primary); reads mixed across all three nodes via readers[t], using RecordWrittenSeq cross-connection token propagation instead of a sleep/poll"

requirements-completed: [TEST-01, TEST-02]

# Metrics
duration: ~35min
completed: 2026-12-14
---

# Phase 6 Plan 1: Concurrent Multi-Node Stress Test Summary

**New `ConcurrentStressTests.cs` fact drives 24 concurrent client tasks (576 writes + 96 tombstone ops) across all three nodes over real loopback TCP, proving no deadlock, no lost writes, no faulted tasks, and three-way (value, seq) convergence on contended keys — the suite grows from 61 to 62 facts (20 fact-bearing files) and both full-suite runs pass 64/64 twice consecutively.**

## Performance

- **Duration:** ~35 min
- **Completed:** 2026-12-14
- **Tasks:** 2 completed
- **Files modified:** 1 (new file only)

## Accomplishments
- Added `ConcurrentStressTests.ConcurrentClientsAcrossAllNodes_LoseNoWritesAndConvergeWithoutDeadlock`, the first fact in the suite to drive genuinely concurrent (not sequential-loop) client tasks against all three nodes simultaneously over real sockets.
- Proved all four D-44 outcomes in one fact: bounded-timeout completion (no deadlock), exact-value disjoint-key reads plus tombstone semantics on all three stores (no lost writes), zero faulted/cancelled tasks (no corrupted state), and 3-way `(value, seq)` convergence on 4 contended shared keys (cross-node consistency under concurrent load).
- Measured and recorded the post-change baseline for plan 06-03's DESIGN.md: **62 facts across 20 fact-bearing files, 23 `.cs` files total** (up from 61/19/22 pre-change).
- Confirmed two consecutive full-suite `dotnet test` runs are green: **64/64 passed, 0 failed**, both runs (test count exceeds fact count because `KeyValueStoreConcurrencyTests` contributes 3 executed cases from one `[Theory]`).
- Measured the new fact's wall-clock duration in isolation: **108 ms** (well under the 60s deadlock guard, confirming the guard is generous rather than tight).
- `dotnet build` from repo root: **0 Warning(s), 0 Error(s)**.

## Task Commits

Each task was committed atomically:

1. **Task 1: Write the concurrent multi-node stress fact** - `e8a3c59` (test)
2. **Task 2: Prove the whole suite is green and stable with the new fact** - no commit (verification-only task; both full-suite runs passed on the first attempt with no code changes required)

**Plan metadata:** (this commit)

## Files Created/Modified
- `tests/DistributedCache.Tests/ConcurrentStressTests.cs` - New test file: `[Collection("NodeCluster")]`, `[Trait("Category", "Integration")]`, `IClassFixture<NodeClusterFixture>` class with one `[Fact]` driving 24 concurrent client tasks (12 iterations each) against all three nodes, asserting all four D-44 outcomes.

## Decisions Made
- Declared `StressTaskCount = 24`, `IterationsPerTask = 12`, `SharedKeyCount = 4`, `DeadlockGuard = TimeSpan.FromSeconds(60)` as named class-level constants, each with a one-line rationale comment, following the suite's `ReplicationSender.ChannelCapacity`/`NodeServer.ReadYourWritesTimeout` precedent for scale/timing decisions.
- Used `KeyValueStore[] stores = { Primary.Store, ReplicaB.Store, ReplicaC.Store }` with an explicit array type (rather than `var`) so the `DistributedCache.Storage` using directive the plan specified is actually exercised, avoiding an unused-using warning that would have broken Task 2's "0 Warning(s)" acceptance criterion.
- Joined the 24 fan-out tasks via `Task.WhenAll(tasks).ContinueWith(_ => { }, TaskContinuationOptions.ExecuteSynchronously)` followed by `Assert.All(tasks, ...)` so every faulting/cancelled task is individually diagnosable rather than short-circuiting on the first fault, per the plan's D-44.3 guidance.

## Deviations from Plan

None - plan executed exactly as written. Task 2 required no auto-fixes: both full-suite runs passed cleanly on the first attempt with the fact as originally written in Task 1.

## Issues Encountered

None.

## User Setup Required

None - no external service configuration required.

## Next Phase Readiness

- Plan 06-03 (DESIGN.md authoring) can now cite the measured totals directly: 62 facts across 20 fact-bearing files (23 `.cs` files total), and this fact's 108 ms measured duration against its 60s deadlock guard as evidence the guard is deliberately generous.
- D-42's designated test #5 ("the new concurrent multi-node stress test") is now satisfied by `ConcurrentStressTests.ConcurrentClientsAcrossAllNodes_LoseNoWritesAndConvergeWithoutDeadlock`.
- No blockers for 06-02/06-03.

---
*Phase: 06-stress-testing-documentation-delivery*
*Completed: 2026-12-14*

## Self-Check: PASSED

- FOUND: `tests/DistributedCache.Tests/ConcurrentStressTests.cs`
- FOUND: commit `e8a3c59`
