---
phase: 03-replication-backpressure
plan: 01
subsystem: database
tags: [concurrency, channels-free, task-completion-source, iasyncenumerable, xunit]

# Dependency graph
requires:
  - phase: 02-node-listeners-primary-writes-local-reads
    provides: KeyValueStore.ApplyLocal/ApplyReplicated/LastAppliedSeq/TryGetEntry, NodeClusterFixture, NodeClusterCollection
provides:
  - "ReplicatedOp record struct on KeyValueStore"
  - "Seq-keyed, append-only op log (_opLog) inside KeyValueStore"
  - "Broadcast apply signal (_appliedSignal) fired from every Apply() exit path"
  - "KeyValueStore.FollowFromAsync(long, CancellationToken) -- per-follower independent-cursor walk"
  - "KeyValueStore.WaitForAppliedSeqAsync(long, CancellationToken) -- deterministic applied-seq wait"
  - "ReplicationTests.cs and ReplicationBackpressureTests.cs scaffolds (Wave 0, discoverable by --filter)"
affects: [03-02-PLAN, 03-03-PLAN, 03-04-PLAN, 03-05-PLAN, phase-5-read-your-writes]

# Tech tracking
tech-stack:
  added: []
  patterns:
    - "Replaceable-instance TaskCompletionSource broadcast signal for 'notify N independent async followers'"
    - "Check -> snapshot -> re-check -> await lost-wakeup guard for condition-variable-style async signaling"
    - "IAsyncEnumerable<T> + [EnumeratorCancellation] for an independently-cursored follow loop"

key-files:
  created:
    - tests/DistributedCache.Tests/ReplicationTests.cs
    - tests/DistributedCache.Tests/ReplicationBackpressureTests.cs
  modified:
    - src/DistributedCache/Storage/KeyValueStore.cs
    - tests/DistributedCache.Tests/KeyValueStoreTests.cs

key-decisions:
  - "Op-log append happens inside ApplyLocal's existing _applyLocalLock, strictly before the Apply(...) call that advances LastAppliedSeq -- not after -- to prevent a follower from observing LastAppliedSeq == seq while _opLog[seq] is not yet published."
  - "ApplyReplicated deliberately does not append to _opLog (it is the Primary's own-write record only), but still routes through the shared Apply() core so a Replica's own WaitForAppliedSeqAsync wakes on replicated writes too."
  - "Apply()'s early-exit branch (seq <= current, a no-op) still fires _appliedSignal -- changed `return` to `break` so the broadcast signal fires on every exit path, since a skipped fire is a lost-wakeup hang while a redundant fire is harmless."

patterns-established:
  - "Pattern 1 (op log + broadcast signal): synthesized from 03-RESEARCH.md/03-PATTERNS.md, implemented essentially as specified with one addition -- the miss-guard in FollowFromAsync re-awaits the signal and retries rather than spinning when _opLog.TryGetValue momentarily misses (defensive; unreachable given the append-before-Apply ordering)."

requirements-completed: [REPL-01]

# Metrics
duration: ~6min (task execution only; context retrieval from main branch added additional time -- see Issues Encountered)
completed: 2026-12-14
---

# Phase 3 Plan 1: Op-Log Follow Loop & Applied-Seq Wait Summary

**Seq-keyed append-only op log with a replaceable-TaskCompletionSource broadcast signal inside `KeyValueStore`, exposing `FollowFromAsync`/`WaitForAppliedSeqAsync` as the deterministic no-sleep primitive Phase 3's replication sender and Phase 5's read-your-writes wait both build on.**

## Performance

- **Duration:** ~6 minutes of task execution (commit span 09:04:38 → 09:09:03 UTC+2); additional time spent retrieving plan/context files from `main` since this worktree branched before the Phase 3 planning commits landed there (see Issues Encountered)
- **Tasks:** 3/3 completed
- **Files modified:** 3 (1 created test pair counted as 2 files, 1 source file modified, 1 test file extended)

## Accomplishments
- `KeyValueStore` now exposes `ReplicatedOp`, `FollowFromAsync(long, CancellationToken)`, and `WaitForAppliedSeqAsync(long, CancellationToken)` exactly as declared in the plan's `<interfaces>` block, with zero changes to any existing public signature.
- An independent follower receives every `ApplyLocal`-applied op, in seq order, with no gaps and no polling -- proven by 5 deterministic unit facts, stable across 3 consecutive runs with no flakiness.
- `tests/DistributedCache.Tests/ReplicationTests.cs` and `ReplicationBackpressureTests.cs` exist, carry `[Collection("NodeCluster")]`, and are discoverable by their `--filter` names (1 and 2 executed tests respectively, per 03-VALIDATION.md Wave 0 Requirements).
- Full existing test suite stays green: 47/47 passing (44 excluding the `Category=Stress` theory, which also still passes with its 3 inline-data iterations).

## Task Commits

Each task was committed atomically:

1. **Task 1: Scaffold the two Phase 3 replication test files (Wave 0)** - `ddff008` (test)
2. **Task 2: Add the seq-keyed op log, broadcast apply signal, FollowFromAsync and WaitForAppliedSeqAsync to KeyValueStore** - `30ac0f3` (feat)
3. **Task 3: Prove the follow loop and the applied-seq wait with deterministic unit facts** - `ed8e8a3` (test)

_Note: SUMMARY.md and plan metadata will be committed separately per worktree execution protocol._

## Files Created/Modified
- `tests/DistributedCache.Tests/ReplicationTests.cs` - REPL-01 scaffold fact (`SetThenDel_OnPrimary_EventuallyAppliesOnBothReplicas`), `[Collection("NodeCluster")]`, `IClassFixture<NodeClusterFixture>`
- `tests/DistributedCache.Tests/ReplicationBackpressureTests.cs` - REPL-02/REPL-03 scaffold facts (`OneReplicaSenderPaused_PrimaryAckAndOtherReplicaAndLocalReadsAreUnaffected`, `OneReplicaSenderPausedUnderSustainedWrites_ChannelStaysAtNamedCapacity`)
- `src/DistributedCache/Storage/KeyValueStore.cs` - `ReplicatedOp` record struct, `_opLog` (`ConcurrentDictionary<long, ReplicatedOp>`), `_appliedSignal` (replaceable `TaskCompletionSource<bool>` broadcast), `ApplyLocal` extended to append-before-apply, `Apply` restructured so the signal fires on every exit path, `FollowFromAsync`, `WaitForAppliedSeqAsync`
- `tests/DistributedCache.Tests/KeyValueStoreTests.cs` - 5 new facts proving ordered catch-up, wake-on-append, independent cursors, and `ApplyReplicated`-driven applied-seq signalling

## Decisions Made
- Op-log append ordering (append before `Apply(...)` inside the lock) is load-bearing, not stylistic -- documented inline at the exact line and re-verified by grep (`_opLog[seq] = ...` appears before `Apply(op, key, value, seq);` in `ApplyLocal`).
- `Apply()`'s compare-exchange loop's early `return` was changed to `break` so the broadcast signal always fires, even on the redelivery/no-op path -- a deliberate, minimal restructuring of existing code per the plan's explicit instruction, not a behavior change to the CAS itself.
- `FollowFromAsync`'s miss-guard (if `_opLog.TryGetValue` ever misses for a cursor the loop expects to find) re-awaits the current signal and retries the same cursor position rather than skipping or yielding a default -- defensive code for a path the plan documents as unreachable given the append-before-Apply ordering, but one that must never silently drop a replicated op if the ordering invariant were ever violated by a future change.

## Deviations from Plan

None - plan executed exactly as written. One auto-fixed lint issue surfaced during Task 3's build and was corrected inline before committing:

### Auto-fixed Issues

**1. [Rule 1 - Bug/lint] Fixed xUnit2013 analyzer warning in a new test fact**
- **Found during:** Task 3 (adding op-log follow-loop facts to `KeyValueStoreTests.cs`)
- **Issue:** `Assert.Equal(1, results[1].Count)` triggered xUnit analyzer rule xUnit2013 ("Do not use Assert.Equal() to check for collection size. Use Assert.Single instead."), which would have been a new build warning introduced by this plan, violating the task's "zero new warnings" acceptance criterion.
- **Fix:** Changed to `Assert.Single(results[1])`.
- **Files modified:** `tests/DistributedCache.Tests/KeyValueStoreTests.cs`
- **Verification:** `dotnet build` reports 0 warnings after the fix; `dotnet test --filter "FullyQualifiedName~KeyValueStoreTests"` still green (17/17).
- **Committed in:** `ed8e8a3` (part of Task 3 commit, fixed before commit)

---

**Total deviations:** 1 auto-fixed (1 lint/bug, Rule 1)
**Impact on plan:** No scope creep -- a straightforward analyzer-suggested fix applied before the task was committed, keeping the plan's "zero new warnings" bar intact.

## Issues Encountered
- **Worktree/main branch divergence:** This worktree's branch (`worktree-agent-af46dc8d2632ba412`) was created at commit `0218c3a` (end of Phase 2), but Phase 3's planning artifacts (`03-01-PLAN.md`, `03-CONTEXT.md`, `03-RESEARCH.md`, `03-VALIDATION.md`, etc.) were committed to `main` afterward, at `13c44d5`, and had not yet been merged into this worktree's branch. The worktree's own `.planning/phases/03-replication-backpressure/` directory did not exist. Resolved non-destructively: retrieved the plan and research content directly via `git show main:<path>` (read-only, no merge/rebase performed on the worktree branch, consistent with the destructive-git-prohibition and worktree isolation rules), confirmed via diff-equivalent inspection that `main` had not modified any source file this plan touches (only added planning docs), then created `.planning/phases/03-replication-backpressure/` locally in this worktree purely to hold this plan's own `03-01-SUMMARY.md` output. No files from `main` were merged or copied into this branch's tracked history beyond what this plan itself produces.

## User Setup Required

None - no external service configuration required.

## Next Phase Readiness
- `KeyValueStore.FollowFromAsync`/`WaitForAppliedSeqAsync` are ready for plan 03-03 (`ReplicationSender`'s producer/sender pair) and plan 03-04 (fixture wiring + REPL-01 convergence facts) to consume exactly as declared in this plan's `<interfaces>` block.
- `ReplicationTests.cs`/`ReplicationBackpressureTests.cs` scaffolds are in place with the exact fact names plans 03-04/03-05 are expected to fill in -- no renaming needed downstream.
- Blocker/concern for the orchestrator: this worktree's branch does not yet contain `main`'s `03-02-PLAN.md` through `03-05-PLAN.md`, `03-CONTEXT.md`, `03-RESEARCH.md`, `03-PATTERNS.md`, or `03-VALIDATION.md` on disk (only `03-01-SUMMARY.md`, created by this plan, exists under `.planning/phases/03-replication-backpressure/` in this worktree). This is expected to resolve naturally once the orchestrator merges this worktree's commits back into `main` and advances the next wave from a worktree spawned after that merge; flagging here in case the orchestrator's merge step does not pull `main` forward in the way that resolves it automatically.

---
*Phase: 03-replication-backpressure*
*Completed: 2026-12-14*

## Self-Check: PASSED

- FOUND: tests/DistributedCache.Tests/ReplicationTests.cs
- FOUND: tests/DistributedCache.Tests/ReplicationBackpressureTests.cs
- FOUND: src/DistributedCache/Storage/KeyValueStore.cs
- FOUND: tests/DistributedCache.Tests/KeyValueStoreTests.cs
- FOUND: .planning/phases/03-replication-backpressure/03-01-SUMMARY.md
- FOUND commit: ddff008 (Task 1)
- FOUND commit: 30ac0f3 (Task 2)
- FOUND commit: ed8e8a3 (Task 3)
- FOUND commit: 83d0c78 (SUMMARY.md)
