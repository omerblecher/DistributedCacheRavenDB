---
phase: 03-replication-backpressure
plan: 02
subsystem: database
tags: [tcp, replication, nodeserver, channels, xunit]

# Dependency graph
requires:
  - phase: 03-replication-backpressure (plan 01)
    provides: KeyValueStore.ApplyReplicated/LastAppliedSeq/WaitForAppliedSeqAsync (idempotent replicated apply + deterministic applied-seq wait)
  - phase: 02-node-listeners-primary-writes-local-reads
    provides: NodeServer's per-connection dispatch/response-channel plumbing, NotPrimary rejection contract (D-13/D-14)
provides:
  - "NodeServer.Handle routes a Seq>0 Set/Del on a Replica connection to KeyValueStore.ApplyReplicated instead of rejecting it (A1)"
  - "A replicated apply produces no response frame at all -- the dispatch task skips the response-channel enqueue when Handle returns null (A2)"
  - "Seq==0 writes on a Replica still return NotPrimary unchanged; the Primary still always allocates its own seq regardless of caller-supplied Seq"
  - "Three raw-socket facts proving the above, plus continued regression coverage of the Phase 2 NotPrimary/out-of-order-response contracts"
affects: [03-03-PLAN, 03-04-PLAN, 03-05-PLAN, phase-4-convergence-reconnect]

# Tech tracking
tech-stack:
  added: []
  patterns:
    - "Nullable-return dispatch contract (CacheResponse?) as the mechanism for 'this request intentionally gets no reply', guarded by a null-check before enqueueing into an unbounded fan-in channel"
    - "Reusing an existing dual-purpose wire field (CacheRequest.Seq) to route behavior instead of adding a new message type or port"

key-files:
  created: []
  modified:
    - src/DistributedCache/Networking/NodeServer.cs
    - tests/DistributedCache.Tests/NodeServerTests.cs

key-decisions:
  - "Handle's Seq>0 branch is nested strictly inside the existing !_isPrimary guard, after the Op.Get check -- branch order (Get -> !_isPrimary -> Seq>0) is enforced by both acceptance-criteria grep checks and a dedicated regression fact (Primary ignores a caller-supplied Seq), guarding against a future edit hoisting the Seq>0 check above the role check."
  - "The bool return of ApplyReplicated is deliberately discarded in Handle -- false means 'already applied, idempotent no-op' (CONV-02), a correct outcome rather than an error worth surfacing."
  - "No connection-identity/authentication check was added to distinguish a real Primary's replication traffic from a hand-crafted Seq>0 request to a Replica's port -- accepted v1 limitation (T-03-04), consistent with project-wide exclusion of auth/TLS; documented in Handle's doc comment for carry-forward into Phase 6 DESIGN.md."

patterns-established: []

requirements-completed: [REPL-01, REPL-03]

# Metrics
duration: ~15min
completed: 2026-12-14
---

# Phase 3 Plan 2: Replica Replicated-Apply Routing & Response Suppression Summary

**`NodeServer.Handle` now routes a `Seq>0` Set/Del on a Replica connection to `KeyValueStore.ApplyReplicated` and returns `null` to suppress the response entirely, closing the unbounded-channel memory-growth risk on the Replica side of REPL-03.**

## Performance

- **Duration:** ~15 min (including worktree/main divergence recovery -- see Issues Encountered)
- **Tasks:** 2/2 completed
- **Files modified:** 2

## Accomplishments
- `Handle` changed from `CacheResponse` to `CacheResponse?`; a replicated write (`Seq > 0` on a Replica) now calls `_store.ApplyReplicated(...)` and returns `null`, with the dispatch task in `HandleConnectionAsync` skipping the response-channel enqueue entirely when that happens (A1 + A2).
- A real client write (`Seq == 0`) on a Replica still returns `NotPrimary` unchanged, and the connection stays open and usable -- no regression to the Phase 2 D-13/D-14 contract.
- The Primary path is untouched: it still allocates its own seq and acks `Ok` regardless of whatever `Seq` a caller sends, verified by a dedicated regression fact.
- Three new raw-socket facts added to `NodeServerTests`, each starting/stopping its own `NodeServer` with its own fresh `KeyValueStore`: replicated apply adopts the Primary's seq, a replicated write produces zero response frames (proven via a single definitive read on the same connection, not a "wait and assert nothing arrived" timeout), and the Primary ignores a caller-supplied `Seq`.
- Full existing suite stays green: 47/47 (`Category!=Stress`), and the 4 `NodeServerTests` facts pass stably across 3 consecutive runs.

## Task Commits

Each task was committed atomically:

1. **Task 1: Route Seq>0 writes on a Replica to ApplyReplicated and suppress the response for that branch** - `a9e4965` (feat)
2. **Task 2: Raw-socket facts proving replicated apply, ack suppression, and no Phase 2 regression** - `9369f39` (test)

_Note: SUMMARY.md and plan metadata will be committed separately per worktree execution protocol._

## Files Created/Modified
- `src/DistributedCache/Networking/NodeServer.cs` - `Handle` return type changed to `CacheResponse?`; `Seq>0` branch nested inside `!_isPrimary`; dispatch task guards the response-channel enqueue with `if (response is not null)`; doc comments updated on the class summary, `Handle`, and the new branch to state the null-return contract, the accepted v1 identity limitation (T-03-04), and the unbounded-channel rationale (REPL-03/Pitfall 4)
- `tests/DistributedCache.Tests/NodeServerTests.cs` - 3 new facts: `Set_WithPrimaryAssignedSeqOnReplicaOverRawSocket_AppliesToReplicaStore`, `Set_WithPrimaryAssignedSeqOnReplica_SendsNoResponseFrameAtAll`, `Set_WithNonZeroSeqOnPrimaryOverRawSocket_StillAssignsThePrimarysOwnSeq`; class-level doc comment updated to describe the expanded coverage

## Decisions Made
- Branch order inside `Handle` (`Op.Get` -> `!_isPrimary` -> `Seq > 0`) is preserved exactly as the plan specified and is now also protected by a regression fact, not just a line-number grep.
- `ApplyReplicated`'s `false` (idempotent no-op) return is intentionally discarded rather than logged/surfaced -- it is a correct re-delivery outcome (CONV-02), not an error condition this plan needed to report.
- No new message type, port, or `NodeServer` public member was added -- `NodeServer`'s public surface (constructor, `Port`, `IsPrimary`, `Store`, `BeforeHandle`, `Start`, `StopAsync`) is unchanged; only `Handle`'s private return type changed, consistent with 03-RESEARCH.md Open Question 2's resolution that `Program.cs` owns replication wiring in a later plan.

## Deviations from Plan

None - plan executed exactly as written. No Rule 1-4 deviations were needed; both tasks matched their acceptance criteria on the first implementation pass.

## Issues Encountered
- **Worktree/main branch divergence (resolved):** This worktree's branch was spawned from the commit at the end of Phase 2 (`0218c3a`), before plan 03-01's merge to `main` (`23d1e70`) and before Phase 3's planning artifacts (`03-02-PLAN.md`, `03-CONTEXT.md`, `03-RESEARCH.md`, `03-PATTERNS.md`, etc.) existed on this branch. Unlike plan 03-01's worktree (which resolved this read-only via `git show main:<path>`), this worktree had zero commits of its own yet (`git rev-list --left-right --count HEAD...main` reported `0 12`), so a `git merge --ff-only main` was safe and non-destructive -- it fast-forwarded this branch to `main`'s tip with no merge commit, no rebase, and no rewriting of any ref. This brought in plan 03-01's `KeyValueStore` changes (`ApplyReplicated`, `WaitForAppliedSeqAsync`, `LastAppliedSeq`) and all Phase 3 planning docs, exactly as this plan's `<interfaces>` section expected to consume them. No destructive git operation was used; `git merge --ff-only` was chosen specifically because it cannot produce a 3-way merge or touch history, only move the branch pointer forward when already a strict ancestor.

## User Setup Required

None - no external service configuration required.

## Next Phase Readiness
- `NodeServer.Handle`'s `Seq>0` routing and response suppression are in place for plan 03-03 (`ReplicationSender`'s producer/sender pair, which will dial each Replica's fixed port and write `CacheRequest` frames carrying the Primary-assigned `Seq`) to consume unmodified -- no further `NodeServer` changes are anticipated for that plan.
- `NodeServer`'s public surface is unchanged, so `Program.cs`'s replication wiring (03-RESEARCH.md Open Question 2) can be added in a later plan without touching this file again.
- No blockers. The worktree/main divergence noted above is expected to resolve naturally once the orchestrator merges this worktree's commits back into `main`; the next wave's worktree should be spawned after that merge to avoid repeating this fast-forward step.

---
*Phase: 03-replication-backpressure*
*Completed: 2026-12-14*

## Self-Check: PASSED

- FOUND: src/DistributedCache/Networking/NodeServer.cs
- FOUND: tests/DistributedCache.Tests/NodeServerTests.cs
- FOUND: .planning/phases/03-replication-backpressure/03-02-SUMMARY.md
- FOUND commit: a9e4965 (Task 1)
- FOUND commit: 9369f39 (Task 2)
- FOUND commit: 78e04d8 (SUMMARY.md)
