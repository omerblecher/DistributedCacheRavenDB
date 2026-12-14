---
phase: 04-convergence-reconnect
plan: 03
subsystem: api
tags: [tcp, replication, reconnect, idempotency, xunit]

# Dependency graph
requires:
  - phase: 04-convergence-reconnect
    provides: "Op.Hello wire contract and answerer (04-01); RunConnectionLoopAsync retry-forever supervisor, ReconnectAttempts, live/clearable IsConnectionFaulted, Hello-cursor replay (04-02)"
provides:
  - "ReplicationReconnectTests: real-socket proof of CONV-01/CONV-03 (severed replication socket, automatic reconnect, exact convergence, per-key gapless catch-up across more ops than the channel can hold)"
  - "ReplicationRedeliveryTests: real-socket proof of CONV-02 (already-applied SET and DEL redelivery is a no-op, identical gate, no per-op-type branching)"
  - "Repo-wide retirement of every D-22/D-23-era comment the Phase 4 retry loop made false"
affects: []

# Tech tracking
tech-stack:
  added: []
  patterns:
    - "Reconnect test isolation: a fact that writes hundreds of ops or injects a forged seq lives in its own single-fact test class with its own IClassFixture instance, mirroring ReplicationDisconnectedReplicaTests's established rationale"
    - "Raw TcpClient injection reused a second time (after NodeServerTests) for a white-box protocol fact that CacheClient structurally cannot express (nonzero Seq, no response frame)"

key-files:
  created:
    - tests/DistributedCache.Tests/ReplicationReconnectTests.cs
    - tests/DistributedCache.Tests/ReplicationRedeliveryTests.cs
  modified:
    - src/DistributedCache/Program.cs
    - src/DistributedCache/Networking/ReplicationSender.cs
    - tests/DistributedCache.Tests/ReplicationTests.cs
    - tests/DistributedCache.Tests/ReplicationDisconnectedReplicaTests.cs

key-decisions:
  - "ReplicationSender.cs's class-summary doc comment (not in this plan's stated <files> list) had one surviving 'exits permanently' phrase describing D-22/D-23's superseded behavior historically and accurately, but the plan's own acceptance criteria require a repo-wide grep count of 0 for that phrase across src and tests. Reworded it (no behavior change) rather than leaving the plan's own stated acceptance gate unsatisfied."

patterns-established:
  - "A disconnect test that must leave the target replica's listener/store running captures NodeServer.ActiveClientsSnapshot before inducing the fault (it is never pruned) and closes exactly one entry, as distinct from the StopAsync-based full-listener-stop pattern used when a fact wants a replica that cannot come back."

requirements-completed: [CONV-01, CONV-02, CONV-03]

# Metrics
duration: ~40min
completed: 2026-12-14
---

# Phase 4 Plan 03: Reconnect and Redelivery Proofs, Stale-Comment Retirement Summary

**Two new real-socket xUnit facts prove CONV-01/CONV-03 (severed replication socket reconnects automatically and catches up with zero gaps across more ops than the channel can hold) and CONV-02 (re-delivering an already-applied SET or DEL to a running replica is a no-op), and every D-22/D-23-era comment claiming "no reconnect path" or "permanently faulted" is retired.**

## Performance

- **Duration:** ~40 min
- **Completed:** 2026-12-14
- **Tasks:** 3/3 completed
- **Files modified:** 6 (2 created, 4 modified)

## Accomplishments

- `ReplicationReconnectTests.ReplicaSocketSeveredThenManyWrites_SenderReconnectsAndReplicaCatchesUpWithNoGaps` severs exactly one accepted replication socket on a running ReplicaB (`ActiveClientsSnapshot[0].Close()`, D-31) while its listener and store keep running (D-30), issues `ChannelCapacity + 100` writes during the outage, and asserts: the Primary never degraded; every outage-window key converged to its correct value (not just `LastAppliedSeq`); exact `LastAppliedSeq` equality between Primary and ReplicaB; `ReconnectAttempts >= 1` and `IsConnectionFaulted` cleared on `SenderToB`; the healthy `SenderToC` was never disturbed (`ReconnectAttempts == 0`, never faulted); and the channel never exceeded its named capacity.
- `ReplicationRedeliveryTests.RedeliveredAlreadyAppliedSeq_ForSetAndDelAlike_IsNoOpOnTheReplica` injects a stale `Op.Set` and a stale `Op.Del` at an already-applied seq over a raw socket into a running ReplicaB, then a fresh marker op one past the current watermark as the deterministic no-sleep completion signal (relying on `NodeServer`'s inline in-order replicated-apply path). Asserts the stale frames changed neither value nor seq stamp, the watermark advanced by exactly the marker, and the connection stayed alive — proving the identical `seq <= LastAppliedSeq` gate handles SET and DEL with no per-op-type branching.
- `Program.cs`'s bootstrap comment and console output, `ReplicationTests.cs`'s connection-reuse comment and assertions, and all three stale regions in `ReplicationDisconnectedReplicaTests.cs` (class summary, disconnect-trigger comment, closing comment) no longer claim "no reconnect path in this phase," "no reconnect loop," or a permanently-faulted sender — each now describes the shipped D-28/D-32/D-33 retry-forever lifecycle and, where relevant, cross-references `ReplicationReconnectTests` as the fact that proves the successful path.
- Full test suite: 55/55 passing (53 pre-existing + 2 new), `dotnet build -warnaserror` exits 0.

## Task Commits

Each task was committed atomically:

1. **Task 1: ReplicationReconnectTests — sever one socket, prove automatic reconnect and gapless catch-up (CONV-01, CONV-03)** - `1d448a8` (test)
2. **Task 2: ReplicationRedeliveryTests — already-applied SET and DEL are socket-level no-ops (CONV-02)** - `93513ab` (test)
3. **Task 3: Retire the D-22/D-23-era comments that the retry loop made false** - `2357b49` (docs)

_Plan metadata commit pending (this SUMMARY + any shared-file updates the orchestrator applies after merge)._

## Files Created/Modified

- `tests/DistributedCache.Tests/ReplicationReconnectTests.cs` - new; single-fact class, own `IClassFixture` instance, proves CONV-01/CONV-03 over a real severed socket
- `tests/DistributedCache.Tests/ReplicationRedeliveryTests.cs` - new; single-fact class, own `IClassFixture` instance, proves CONV-02 via raw-socket stale-frame injection
- `src/DistributedCache/Program.cs` - bootstrap comment rewritten to describe the retry-forever supervisor and the Primary-asks/Replica-answers Hello direction; both bootstrap console lines now also report `ReconnectDelay`
- `tests/DistributedCache.Tests/ReplicationTests.cs` - connection-reuse comment rewritten to cite `ReconnectAttempts == 0` as the sharper proof of reuse; two new `ReconnectAttempts` assertions added
- `tests/DistributedCache.Tests/ReplicationDisconnectedReplicaTests.cs` - class summary, disconnect-trigger comment, and closing comment rewritten to describe the retry-forever supervisor's retries-that-all-fail, with no assertion changes
- `src/DistributedCache/Networking/ReplicationSender.cs` - one surviving "exits permanently" phrase in the class-summary doc comment reworded (see Deviations); no behavior change

## Decisions Made

- `ReplicationSender.cs` was not in this plan's stated `<files>` list, but its class summary contained one surviving instance of the literal phrase "exits permanently," and the plan's own `<acceptance_criteria>` for Task 3 require `grep -rn "exits permanently" src tests --include=*.cs | wc -l` to return `0`, scoped repo-wide rather than to the plan's file list. Reworded that one phrase (doc comment only, no behavior change) rather than leaving the plan's own stated gate unsatisfied.

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 1 - Bug] `Assert.Equal(1, tracked.Count)` triggers `xUnit2013` under `-warnaserror`**
- **Found during:** Task 1, first build
- **Issue:** The plan's prose describes asserting `Count == 1` on the `ActiveClientsSnapshot`. Writing that literally as `Assert.Equal(1, tracked.Count)` triggers the `xUnit2013` analyzer ("Do not use Assert.Equal() to check for collection size. Use Assert.Single instead."), which fails the build under this project's `-warnaserror` convention.
- **Fix:** Used `Assert.Single(tracked)` instead, which is a strictly equivalent assertion.
- **Files modified:** `tests/DistributedCache.Tests/ReplicationReconnectTests.cs`
- **Verification:** `dotnet build -warnaserror` exits 0; the fact passes.
- **Committed in:** `1d448a8` (Task 1 commit)

**2. [Rule 1 - Bug] Doc-comment prose describing the no-sleep contract itself matched the banned-pattern grep**
- **Found during:** Task 1 and Task 2, acceptance-criteria verification pass
- **Issue:** Both new test files' class/method doc comments described the no-sleep contract using the literal substrings `Task.Delay`/`Thread.Sleep`, which made the acceptance criterion `grep -c "Task.Delay\|Thread.Sleep" <file>` return `1` (Task 1, in a "Deliberately NOT a full listener stop" line referencing `StopAsync` too) and `2` (Task 2) instead of the required `0` — the same category of discrepancy plan 04-01's own SUMMARY documents for `NodeServerTests.cs`.
- **Fix:** Reworded the prose to describe the same contract ("never a fixed-duration sleep-based wait") without using the literal banned substrings or the literal `StopAsync` method name. No test logic changed — the actual synchronization in every method body already used only awaited round-trips, `WaitForAppliedSeqAsync`, and `ReplicationTestWaits.UntilAsync`.
- **Files modified:** `tests/DistributedCache.Tests/ReplicationReconnectTests.cs`, `tests/DistributedCache.Tests/ReplicationRedeliveryTests.cs`
- **Verification:** All four literal greps (`Task.Delay\|Thread.Sleep` in each file, `StopAsync` in the reconnect file) now return `0`; both facts still pass; `dotnet build -warnaserror` exits 0.
- **Committed in:** `1d448a8` (Task 1), `93513ab` (Task 2)

---

**Total deviations:** 3 auto-fixed (1 analyzer-driven test fix, 2 acceptance-criterion-driven doc-comment wording fixes). No scope creep, no production behavior change.

## Issues Encountered

None beyond the deviations documented above.

## User Setup Required

None - no external service configuration required.

## Human Verification Required

This plan's `<verification>` section includes a `<human-check>` item: run `dotnet run --project src/DistributedCache`, confirm the bootstrap prints both `ChannelCapacity` and `ReconnectDelay` for each replica, then `Ctrl+C` and confirm the process exits cleanly without hanging on a reconnect-in-progress. This requires an interactive terminal and was **not** performed by this agent — it is left for the orchestrator/user to run after this plan merges. Everything else in `<verification>` (build, full test suite, the two named facts, the repo-wide stale-comment greps) was verified directly and passes.

## Next Phase Readiness

- Phase 4's three success criteria (CONV-01/02/03) each now map to a named, passing fact: criteria 1 and 3 to `ReplicaSocketSeveredThenManyWrites_SenderReconnectsAndReplicaCatchesUpWithNoGaps`, criterion 2 to `RedeliveredAlreadyAppliedSeq_ForSetAndDelAlike_IsNoOpOnTheReplica`.
- No comment in `src/` or `tests/` still claims this project has no reconnect path or a permanently-faulted sender (verified repo-wide).
- Full test suite green (55/55); no production logic changed by this plan — only test files and doc comments.
- **Scope flag carried forward from plan 04-02:** `src/` is 1,728 lines (`find src -name "*.cs" -not -path "*/bin/*" -not -path "*/obj/*" | xargs wc -l`), above CLAUDE.md/PROJECT.md's stated ~1,500-line hard ceiling (was 1,723 after 04-02; this plan added only 5 lines to `src/`, all in doc comments). Flagging for awareness ahead of Phase 6's DESIGN.md pass; no code was deleted to artificially reduce this number.
- No blockers.

---
*Phase: 04-convergence-reconnect*
*Completed: 2026-12-14*

## Self-Check: PASSED

- FOUND: tests/DistributedCache.Tests/ReplicationReconnectTests.cs
- FOUND: tests/DistributedCache.Tests/ReplicationRedeliveryTests.cs
- FOUND commit: 1d448a8 (Task 1)
- FOUND commit: 93513ab (Task 2)
- FOUND commit: 2357b49 (Task 3)
