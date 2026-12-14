---
phase: 05-read-your-writes
plan: 03
subsystem: test
tags: [tcp, read-your-writes, xunit, integration-test, degraded-replica, reconnect]

# Dependency graph
requires:
  - phase: 05-read-your-writes
    plan: 01
    provides: "CacheClient.LastWrittenSeq / RecordWrittenSeq ratcheting read-your-writes token; NodeServer.ReadYourWritesTimeout + HandleAsync bounded-wait Get path"
  - phase: 05-read-your-writes
    plan: 02
    provides: "ReadYourWritesTests.cs - 4 facts proving RYW-01/RYW-02 over real loopback TCP"
provides:
  - "ReadYourWritesSeveredReplicaTests.cs - RYW-03 severed-connection proof (D-39 shape 1)"
  - "ReadYourWritesStoppedReplicaTests.cs - RYW-03 fully-stopped-replica proof (D-39 shape 2)"
  - "Comment-only sweep closing the last production forward reference to Phase 5 as unbuilt"
affects: [phase-6-design-doc]

# Tech tracking
tech-stack:
  added: []
  patterns: ["Reused D-30/D-31 severed-socket pattern from ReplicationReconnectTests for a read-your-writes-specific fact", "Reused D-23 StopAsync-fully-stopped pattern from ReplicationDisconnectedReplicaTests for a read-your-writes-specific fact"]

key-files:
  created:
    - tests/DistributedCache.Tests/ReadYourWritesSeveredReplicaTests.cs
    - tests/DistributedCache.Tests/ReadYourWritesStoppedReplicaTests.cs
  modified:
    - src/DistributedCache/Storage/KeyValueStore.cs
    - src/DistributedCache/Protocol/Messages.cs

key-decisions:
  - "Each RYW-03 shape lives in its own test class with its own NodeClusterFixture instance, mirroring ReplicationReconnectTests/ReplicationDisconnectedReplicaTests's existing rationale for isolation from xUnit's unspecified intra-class ordering"
  - "Task 3's comment sweep is strictly comment-only: ResponseStatus enum ordinals (Ok, NotFound, NotCaughtUp, Error, NotPrimary) are unchanged, D-14's stable-ordinal invariant preserved"

patterns-established: []

requirements-completed: [RYW-03]

# Metrics
duration: 25min
completed: 2026-12-14
---

# Phase 5 Plan 03: Read-Your-Writes Under Degraded Replicas Summary

**Two new xUnit classes prove RYW-03 across both D-39 degradation shapes (a severed-but-running ReplicaB and a fully-stopped one) — the Primary and the healthy replica keep serving read-your-writes throughout, and a severed replica resumes serving it once it reconnects on its own — plus a comment-only sweep removing the last production doc reference describing Phase 5's wiring as unbuilt.**

## Performance

- **Duration:** ~25 min
- **Started:** 2026-12-14T17:00:00+02:00 (approx, worktree setup)
- **Completed:** 2026-12-14T17:09:00+02:00
- **Tasks:** 3
- **Files modified:** 4 (2 created, 2 modified)

## Accomplishments
- `ReadYourWritesSeveredReplicaTests` (D-39 shape 1): closes exactly one accepted replication socket on ReplicaB (D-30/D-31) while its listener and store keep running; proves the Primary keeps accepting writes and serving its own read-your-writes GETs with strictly increasing seqs, ReplicaC keeps converging and serves a tokened GET, and ReplicaB serves read-your-writes again once it reconnects on its own (D-28's retry-forever supervisor).
- `ReadYourWritesStoppedReplicaTests` (D-39 shape 2): fully stops ReplicaB's listener via `StopAsync`; proves the Primary keeps accepting writes and serving reads with no exception escaping its write/read path, ReplicaC keeps converging and serving read-your-writes, and a fresh TCP connect to ReplicaB's port throws `SocketException` while `ReplicaB.Store.LastAppliedSeq` stays provably behind.
- Comment-only sweep: `KeyValueStore.WaitForAppliedSeqAsync`'s doc comment now states what is true (reused unmodified by `NodeServer.HandleAsync`'s bounded read-your-writes wait, RYW-02) instead of describing the reuse as merely "expected" with "no node-server wiring... yet". `Messages.cs`'s `ResponseStatus.NotCaughtUp` now documents its own producer and contract, mirroring the existing `NotPrimary` comment style.
- Full regression suite (63 tests, up from 61) stays green, run twice consecutively with no fixed-port conflicts between the stopped-listener fact and the next class in the serialized `NodeCluster` collection.
- Zero new production seams, zero sleeps, zero behavior changes anywhere in this plan.

## Task Commits

Each task was committed atomically:

1. **Task 1: RYW-03 severed-replica fact (D-39 shape 1)** - `29aeae5` (test)
2. **Task 2: RYW-03 fully-stopped-replica fact (D-39 shape 2)** - `17e7d41` (test)
3. **Task 3: Stale forward-reference comment sweep** - `b8ba5d2` (docs)

_Tasks 1 and 2 were marked `tdd="true"` in the plan but, like Plan 02's tasks, represent pure test-authoring against already-shipped production code (Plans 01) rather than a RED/GREEN/REFACTOR cycle — there is no corresponding `feat` commit because no production code changes were needed. Both facts passed on first run after being written. Task 3 is `tdd="false"` and comment-only._

## Files Created/Modified
- `tests/DistributedCache.Tests/ReadYourWritesSeveredReplicaTests.cs` - New file, 119 lines, 1 fact, `[Collection("NodeCluster")]` + `[Trait("Category", "Integration")]`, `IClassFixture<NodeClusterFixture>`.
- `tests/DistributedCache.Tests/ReadYourWritesStoppedReplicaTests.cs` - New file, 102 lines, 1 fact, same attributes and fixture pattern, its own consumed `NodeClusterFixture` instance.
- `src/DistributedCache/Storage/KeyValueStore.cs` - `WaitForAppliedSeqAsync`'s doc comment updated to name `NodeServer.HandleAsync`/`NodeServer.ReadYourWritesTimeout` as the now-shipped Phase 5 consumer, replacing the "is expected to reuse... no wiring exists yet" forward reference. Comment-only; no executable statement changed.
- `src/DistributedCache/Protocol/Messages.cs` - Added a comment above `ResponseStatus.NotCaughtUp` documenting its producer (`NodeServer.ReadYourWritesTimeout` timeout on a tokened Get) and contract (returned status, connection stays open, D-40). Comment-only; enum ordinals unchanged (`Ok, NotFound, NotCaughtUp, Error, NotPrimary`).

## Decisions Made
- Followed the plan's task bodies exactly: fact names, assertion order, trigger mechanism (`ActiveClientsSnapshot`/`.Close()` for Task 1, `StopAsync` for Task 2), and seam usage (no `BeforeSend`/`BeforeHandle` gates — both facts exercise a real fault, not a simulated pause) match the plan's literal action steps.
- Reworded one inline comment in Task 1 (`ReadYourWritesSeveredReplicaTests.cs`) to avoid the literal substring `StopAsync` appearing even inside prose explaining why this fact deliberately does *not* call it — the plan's acceptance criteria use a literal `grep -c "StopAsync"` check expecting `0`, with no distinction between code and comments. Paraphrased to "deliberately not a full node shutdown" to preserve the same explanatory intent while satisfying the exact-match gate. Not a Rule 1-4 deviation — no behavior or production code was affected.

## Deviations from Plan

None requiring Rule 1-4 action. The one adjustment (comment rewording above) was a literal-match accommodation, identical in kind to the one Plan 02 already documented for its own `grep -c` acceptance criteria, not a bug fix, missing-functionality addition, blocker fix, or architectural change.

## Issues Encountered
None beyond the comment-wording accommodation above. Both new facts passed on the first full build/test run after being written; the 3-consecutive-run flake check for each new class and the full-suite-twice check both passed cleanly with no reruns needed.

## User Setup Required
None - no external service configuration required.

## Next Phase Readiness
- RYW-01, RYW-02, and RYW-03 are all implemented and proven. ROADMAP Phase 5 success criterion 4 is proven twice, once per D-39 degradation shape, each in its own test class with its own fixture instance.
- No production doc comment in `src/` still describes Phase 5's wiring as unbuilt (`grep -rn "until Phase 5\|exists yet\|Not implemented now" src/` returns no matches).
- Full suite: 63 tests, 0 failures, verified twice consecutively (proves the stopped-listener fact releases port 15002 cleanly for the next class in the `NodeCluster` collection).
- No blockers. The `src/` line-count watch item flagged after Phase 3 (already past the ~1,500-line soft ceiling before this phase, per PROJECT.md's Key Decisions) remains unchanged by this plan's two targeted comment edits and two new test-only files, and remains a Phase 6 DESIGN.md "what I'd do differently" item (GUAR-01/DOC-02).
- Phase 5 (read-your-writes) is now fully implemented and proven; Phase 6 (DESIGN.md / final documentation) can proceed.

---
*Phase: 05-read-your-writes*
*Completed: 2026-12-14*

## Self-Check: PASSED

- FOUND: tests/DistributedCache.Tests/ReadYourWritesSeveredReplicaTests.cs
- FOUND: tests/DistributedCache.Tests/ReadYourWritesStoppedReplicaTests.cs
- FOUND: .planning/phases/05-read-your-writes/05-03-SUMMARY.md
- FOUND: commit 29aeae5 (Task 1)
- FOUND: commit 17e7d41 (Task 2)
- FOUND: commit b8ba5d2 (Task 3)
- FOUND: commit 480591b (SUMMARY metadata)
