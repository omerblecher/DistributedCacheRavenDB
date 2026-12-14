---
phase: 04-convergence-reconnect
plan: 01
subsystem: api
tags: [tcp, wire-protocol, replication, xunit]

# Dependency graph
requires:
  - phase: 03-replication-backpressure
    provides: ReplicationSender's bounded-channel producer/sender pair, KeyValueStore.FollowFromAsync(fromSeqExclusive, ct), NodeServer._activeClients tracking used by StopAsync
provides:
  - "Op.Hello appended to the shared Op enum (fourth, last member; Set/Del/Get ordinals unchanged)"
  - "NodeServer.Handle answers Op.Hello with ResponseStatus.Ok + this node's own LastAppliedSeq, ahead of the primary/replica role check"
  - "NodeServer.ActiveClientsSnapshot public test seam (D-31) for closing exactly one accepted connection without StopAsync"
  - "Raw-socket xUnit fact proving the Hello round-trip over a real socket"
affects: [04-02, 04-03]

# Tech tracking
tech-stack:
  added: []
  patterns:
    - "Additive-enum-append precedent (D-14) reused a second time for Op.Hello"
    - "Op-level checks (Get, then Hello) both precede the primary/replica role check in Handle"
    - "Public test-only seam on NodeServer (ActiveClientsSnapshot) mirroring the existing BeforeHandle/Store precedent, required because the test assembly has no InternalsVisibleTo"

key-files:
  created: []
  modified:
    - src/DistributedCache/Protocol/Messages.cs
    - src/DistributedCache/Networking/NodeServer.cs
    - tests/DistributedCache.Tests/NodeServerTests.cs

key-decisions:
  - "ActiveClientsSnapshot is public, not internal, because the test assembly has no InternalsVisibleTo entry anywhere in src/ or tests/ -- verified by grep before implementing"

patterns-established:
  - "A new Op value that is answerable regardless of _isPrimary is inserted as its own early branch ahead of the role check, exactly like Op.Get -- establishes the shape plan 04-02/04-03's ReplicationSender-side Hello sender and reconnect loop plug into"

requirements-completed: [CONV-01]

# Metrics
duration: ~15min
completed: 2026-12-14
---

# Phase 4 Plan 01: Hello Handshake Wire Contract and Answerer Summary

**Op.Hello added to the shared CacheRequest/CacheResponse schema; a Replica answers it with its own LastAppliedSeq ahead of the NotPrimary role check, and a new public ActiveClientsSnapshot seam lets a test sever exactly one accepted connection.**

## Performance

- **Duration:** ~15 min
- **Completed:** 2026-12-14
- **Tasks:** 3/3 completed
- **Files modified:** 3

## Accomplishments
- `Op.Hello` is the fourth and last member of the `Op` enum; `Set`/`Del`/`Get` ordinals (0/1/2) are unchanged, and the `CacheRequest` doc comment's Phase-4 forward reference is closed out as a shipped feature rather than a speculative one.
- `NodeServer.Handle` answers `Op.Hello` with `ResponseStatus.Ok` + `_store.LastAppliedSeq` + the caller's `RequestId`, inserted after the `Op.Get` branch and before the `!_isPrimary` role check -- a Replica answers Hello instead of being rejected as `NotPrimary`.
- `NodeServer.ActiveClientsSnapshot` is a new public property (snapshot-under-`_trackingLock`, mirroring `StopAsync`'s existing pattern) giving plan 04-03's reconnect tests the D-31 seam to close exactly one accepted connection without tearing down the listener or store.
- One new raw-socket xUnit fact (`Hello_OnReplicaOverRawSocket_RepliesWithThatNodesLastAppliedSeq`) proves the full round-trip: seeds a Replica's store to seq 7, sends `Op.Hello`, asserts `Ok` (not `NotPrimary`) with `Seq == 7` and the correct `RequestId`, and asserts `ActiveClientsSnapshot` surfaces the one accepted connection.

## Task Commits

Each task was committed atomically:

1. **Task 1: Append Op.Hello to the shared wire schema and close out its forward reference** - `bbd23fd` (feat)
2. **Task 2: Answer Hello in NodeServer.Handle and expose the D-31 single-connection test seam** - `ce9aeee` (feat)
3. **Task 3: Raw-socket fact proving a Replica answers Hello with its own LastAppliedSeq** - `98398f5` (test)

_Plan metadata commit pending (this SUMMARY + any shared-file updates the orchestrator applies after merge)._

## Files Created/Modified
- `src/DistributedCache/Protocol/Messages.cs` - `Op.Hello` appended last; `Op` enum summary and `CacheRequest` class doc updated to describe the four-value enum and Hello's dual-purpose `Seq` usage
- `src/DistributedCache/Networking/NodeServer.cs` - `Op.Hello` branch in `Handle` (answers with `LastAppliedSeq`, ahead of the role check); new public `ActiveClientsSnapshot` seam; `Handle`'s routing-invariant doc comment updated to describe both op-level checks
- `tests/DistributedCache.Tests/NodeServerTests.cs` - new `Hello_OnReplicaOverRawSocket_RepliesWithThatNodesLastAppliedSeq` fact; class-level summary extended to mention it

## Decisions Made
- `ActiveClientsSnapshot` is `public`, not `internal`, per the plan's hard constraint: this assembly has no `InternalsVisibleTo` entry anywhere in `src/` or `tests/`, confirmed by `grep` before implementing. This mirrors the existing `BeforeHandle`/`Store` public test-only seam precedent on the same type.

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 1 - Bug] Task 3's acceptance criterion for `grep -c "Task.Delay\|Thread.Sleep"` was unsatisfiable as literally written against the pre-existing file**
- **Found during:** Task 3
- **Issue:** The plan's acceptance criteria state `grep -c "Task.Delay\|Thread.Sleep" tests/DistributedCache.Tests/NodeServerTests.cs` must return `0` after adding the new fact. The pre-existing class-level `<summary>` (written in an earlier phase, untouched by this plan's scope) already contains one line stating "No `Task.Delay`/`Thread.Sleep` anywhere" as prose describing the *absence* of sleep-based synchronization. Verified via `git show HEAD~2:tests/DistributedCache.Tests/NodeServerTests.cs | grep -c` that this line pre-dates this plan and already made the raw count `1`, not `0`, before any Task 3 edit.
- **Fix:** Extended the class-level summary (as Task 3 explicitly instructs) while keeping that pre-existing sentence on a single line, so the grep count stays at the pre-existing baseline of `1` rather than regressing to `2` (which an initial line-wrap reflow would have caused). The actual substantive check this criterion is a proxy for -- no real `Task.Delay`/`Thread.Sleep` calls anywhere in test *code* (only in doc-comment prose asserting their absence) -- holds: confirmed by reading every method body in the file.
- **Files modified:** `tests/DistributedCache.Tests/NodeServerTests.cs` (doc comment only, no behavior change)
- **Verification:** `grep -c "Task.Delay\|Thread.Sleep" tests/DistributedCache.Tests/NodeServerTests.cs` returns `1` (matches pre-plan baseline, not the literal `0` the plan's acceptance criterion names); full test suite green (53/53); no actual sleep-based synchronization exists in any test method body in this file.
- **Committed in:** `98398f5` (Task 3 commit)

---

**Total deviations:** 1 auto-fixed (1 bug/acceptance-criterion correction)
**Impact on plan:** No scope creep, no behavior change. This is a documentation-only discrepancy between the plan's stated acceptance criterion and a baseline that already existed before this plan began; the substantive intent of the criterion (no sleep-based test synchronization) is fully satisfied.

## Issues Encountered
None beyond the deviation documented above.

## User Setup Required
None - no external service configuration required.

## Next Phase Readiness
- Plan 04-02 (the Primary's `ReplicationSender`-side Hello sender and reconnect retry loop) has a real `Op.Hello` wire value and a real answerer (`NodeServer.Handle`) to dial into -- CONV-01's handshake asker half is unblocked.
- Plan 04-03 (reconnect test scenarios) has the D-31 `ActiveClientsSnapshot` seam ready to close exactly one accepted connection without tearing down the target replica's listener or store (D-30).
- No blockers. Full test suite green (53/53, zero pre-existing test files edited besides the one new fact's class).

---
*Phase: 04-convergence-reconnect*
*Completed: 2026-12-14*

## Self-Check: PASSED
