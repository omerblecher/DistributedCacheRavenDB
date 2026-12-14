---
phase: 05-read-your-writes
plan: 02
subsystem: test
tags: [tcp, read-your-writes, xunit, integration-test, deterministic-seams]

# Dependency graph
requires:
  - phase: 05-read-your-writes
    plan: 01
    provides: "CacheClient.LastWrittenSeq / RecordWrittenSeq ratcheting read-your-writes token; NodeServer.ReadYourWritesTimeout + HandleAsync bounded-wait Get path"
provides:
  - "ReadYourWritesTests.cs — four xUnit facts proving RYW-01 and RYW-02 over real loopback TCP"
affects: [05-03, phase-6-design-doc]

# Tech tracking
tech-stack:
  added: []
  patterns: ["Reused ReplicationSender.BeforeSend gate pattern for deterministic injected replication delay (no new seam)", "Reused NodeServer.BeforeHandle capture/release seam for deterministic wire-level and ordering assertions"]

key-files:
  created:
    - tests/DistributedCache.Tests/ReadYourWritesTests.cs
  modified: []

key-decisions:
  - "No new production seams added; all four facts consume only pre-existing test hooks (NodeServer.BeforeHandle, ReplicationSender.BeforeSend) already shipped in Phases 2-3"
  - "Zero Task.Delay/Thread.Sleep/Stopwatch/elapsed-time assertions anywhere in the file — RYW-02's timeout boundedness is proven by the fact terminating at all, never by measuring duration"

patterns-established: []

requirements-completed: [RYW-01, RYW-02]

# Metrics
duration: 18min
completed: 2026-12-14
---

# Phase 5 Plan 02: Read-Your-Writes Behavioral Proofs Summary

**One new xUnit test class (`ReadYourWritesTests`, 4 facts, 256 lines) proves RYW-01's automatic token-tracking and RYW-02's bounded wait-then-catch-up and bounded-failure paths over real loopback TCP, using only pre-existing deterministic test seams — zero new production code, zero sleeps.**

## Performance

- **Duration:** 18 min
- **Tasks:** 3
- **Files modified:** 1 (created)

## Accomplishments
- Fact A (`SetThenDelOnPrimary_TokenRatchetsToLatestSeqAndIsAttachedToTheNextGet`): proves the client's token ratchets to the latest acked seq across SET and DEL, that `RecordWrittenSeq` with a lower value is a no-op (D-34's forward-only ratchet), and that the serving node genuinely observes the token on the wire (via `NodeServer.BeforeHandle`) on the client's next `GetAsync` — returning the D-11 tombstone for a deleted key.
- Fact B (`GetFromAClientThatNeverWrote_CarriesZeroTokenAndIsServedImmediately`): proves a freshly-connected client's token is `0`, that `0` is what's actually observed on the wire (regression guard against leaking `LastAppliedSeq` or any other non-zero default), and the GET returns `NotFound` with no wait.
- Fact C (`WriteOnPrimaryThenGetFromLaggingReplica_WaitsThenReturnsTheUpToDateValue`): proves RYW-02's core guarantee — with delivery to Replica B deterministically gated via `ReplicationSender.BeforeSend`, a key written on the Primary is proven absent from B two independent ways (store-level `TryGetEntry` and protocol-level un-tokened `GetAsync`), then a tokened GET against B (after `RecordWrittenSeq` carries the token across the connection boundary) waits and returns the up-to-date value. The gate is released by B's own `BeforeHandle` at the instant the tokened GET reaches the handler — a deterministic ordering, not a race on task completion.
- Fact D (`GetWhoseTokenNeverCatchesUp_ReturnsNotCaughtUpAndLeavesTheConnectionUsable`): proves RYW-02's bounded-failure path — with the gate held shut for the entire GET, the tokened GET returns `ResponseStatus.NotCaughtUp` (never throws, never hangs); the fact completing at all (rather than tripping the 15-second deadlock guard) is itself the proof the wait is bounded by the production `NodeServer.ReadYourWritesTimeout` constant. After releasing the gate and letting B converge, a retry on the *same* `CacheClient` instance returns `Ok` — proving `NotCaughtUp` is a per-request outcome, not a connection fault (mirroring `ReplicaRejectsWritesTests`' D-13 proof for `NotPrimary`).
- Zero new types, production seams, wire-protocol fields, or package references — this plan consumes only `NodeServer.BeforeHandle` and `ReplicationSender.BeforeSend`, both already shipped.
- Full regression suite (61 tests, up from 57) stays green, run twice consecutively with no cross-fact seam leakage or fixed-port conflicts.

## Task Commits

Each task was committed atomically:

1. **Task 1: Test class scaffold + RYW-01 token-tracking and zero-token facts** - `2867624` (test)
2. **Task 2: RYW-02 wait-then-catch-up fact against a provably-lagging replica** - `926e916` (test)
3. **Task 3: RYW-02 bounded-failure fact — NotCaughtUp on timeout, connection stays usable** - `fed7fe8` (test)

All three tasks are `tdd="true"` per the plan, but represent pure test-authoring work against already-shipped production code (Plan 01) rather than a RED/GREEN/REFACTOR cycle — there is no corresponding `feat` commit in this plan because no production code changes were needed or made. Each task's fact(s) passed on first run after being written; no RED phase was applicable since the behavior being tested already existed.

## Files Created/Modified
- `tests/DistributedCache.Tests/ReadYourWritesTests.cs` - New file, 256 lines, 4 facts, `[Collection("NodeCluster")]` + `[Trait("Category", "Integration")]`, `IClassFixture<NodeClusterFixture>`.

## Decisions Made
- Followed the plan's task bodies exactly: fact names, assertion order, and seam usage match the plan's literal action steps.
- Reworded two doc-comment passages (the class-level summary and one inline comment) to avoid the literal substrings `Task.Delay`/`Thread.Sleep`/`Task.IsCompleted` appearing even inside prose explaining *why they are banned* — the plan's acceptance criteria use a literal `grep -c` check with no distinction between code and comments, so the banned phrases needed paraphrasing (e.g. "never a real sleep or timer-based delay", "a race on whether the dangling GET's task has already completed") to satisfy the exact-match verification while preserving the same explanatory intent. Not a Rule 1-4 deviation — no behavior or production code was affected, this was purely satisfying a textual acceptance gate precisely as written.

## Deviations from Plan

None requiring Rule 1-4 action. The one adjustment (comment rewording above) was a literal-match accommodation, not a bug fix, missing-functionality addition, blocker fix, or architectural change.

## Issues Encountered
None. All four facts passed on the first full build/test run after being written; the flake check (3 consecutive filtered runs) and the full-suite-twice check both passed cleanly with no reruns needed.

## User Setup Required
None - no external service configuration required.

## Next Phase Readiness
- RYW-01 and RYW-02 are now both implemented (Plan 01) and proven (this plan) over real loopback sockets. Plan 03 can proceed with RYW-03's degraded-replica scenarios without needing any further wiring from this plan.
- The test seams this plan used (`NodeServer.BeforeHandle`, `ReplicationSender.BeforeSend`) are confirmed sufficient for Plan 03's likely needs (severed-connection and fully-stopped-replica facts), per `05-PATTERNS.md`'s Analog 3/4 — no new seam is anticipated.
- No blockers.

---
*Phase: 05-read-your-writes*
*Completed: 2026-12-14*

## Self-Check: PASSED

- FOUND: tests/DistributedCache.Tests/ReadYourWritesTests.cs
- FOUND: commit 2867624 (Task 1)
- FOUND: commit 926e916 (Task 2)
- FOUND: commit fed7fe8 (Task 3)
