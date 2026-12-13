---
phase: 02-node-listeners-primary-writes-local-reads
plan: 03
subsystem: testing
tags: [tcp, xunit, integration-tests, taskcompletionsource, dotnet8]

requires:
  - phase: 02-node-listeners-primary-writes-local-reads
    plan: 01
    provides: NodeServer (accept loop, Op/role routing, BeforeHandle test seam), NodePorts fixed loopback constants, NodeClusterCollection serialized xUnit collection
  - phase: 02-node-listeners-primary-writes-local-reads
    plan: 02
    provides: CacheClient (RequestId-correlated async calls), NodeClusterFixture (per-test-class 3-node lifecycle)
provides:
  - "LocalReadTests: PRIM-02 proof on the Primary (latest local value + seq, NotFound for unwritten keys)"
  - "ReplicaLocalReadTests: PRIM-02 proof on a Replica (own pre-seeded store, absent on Primary, divergent between Replica B and Replica C)"
  - "ReplicaRejectsWritesTests: D-13/D-14 proof (NotPrimary on Set/Del, nothing applied, same connection still serves a following read)"
  - "PipeliningTests: D-15/D-16 proof (later request answered first on one connection, responses correlated only by RequestId, gated deterministically via BeforeHandle)"
affects: [03-replication-primary-to-replicas, 04-convergence-reconnect, 05-read-your-writes]

tech-stack:
  added: []
  patterns:
    - "Seeding a shared-per-class fixture store directly via ApplyLocal (not ApplyReplicated with an explicit seq) when multiple facts in one test class mutate the same NodeServer.Store instance -- ApplyReplicated's idempotent-apply gate compares against the store's single LastAppliedSeq counter, so two facts both seeding with the same explicit seq race depending on xUnit's fact execution order"
    - "BeforeHandle gate pattern for deterministic out-of-order proofs: a TaskCompletionSource confirms the slow request has been dispatched before the test starts the fast request, and a second TaskCompletionSource releases the slow handler only after the fast response has already been asserted incomplete -- no Task.Delay/Thread.Sleep anywhere"

key-files:
  created:
    - tests/DistributedCache.Tests/LocalReadTests.cs
    - tests/DistributedCache.Tests/ReplicaLocalReadTests.cs
    - tests/DistributedCache.Tests/ReplicaRejectsWritesTests.cs
    - tests/DistributedCache.Tests/PipeliningTests.cs
  modified: []

key-decisions:
  - "ApplyLocal used (not ApplyReplicated with an explicit seq) to seed ReplicaB.Store directly in ReplicaLocalReadTests, because the fixture's store is shared across every fact in the class and ApplyReplicated's seq-gate would otherwise race against fact execution order"
  - "PipeliningTests' BeforeHandle lambda avoids ConfigureAwait(false) (xUnit1030, enforced as an error by this project's -warnaserror build) even though it is not itself a [Fact] method -- removed to keep the whole file clean under the same build gate the rest of the suite uses"

requirements-completed: [PRIM-02]

duration: 7min
completed: 2026-12-13
---

# Phase 2 Plan 3: Local Reads, Replica Write Rejection & Pipelining Proofs Summary

**Four integration test classes over real loopback sockets, closing out Phase 2's remaining ROADMAP success criteria: PRIM-02 on both the Primary and a Replica, D-13/D-14 (Replica rejects writes with `NotPrimary`, connection survives), and D-15/D-16 (pipelined requests complete out of arrival order, correlated only by `RequestId`, proven deterministically via a `BeforeHandle` gate rather than a sleep).**

## Performance

- **Duration:** ~7 min (first task commit at 19:40, last task commit at 19:43 local clock; wall time including the two debugging fixes)
- **Tasks:** 3
- **Files modified:** 4 (4 created, 0 modified)

## Accomplishments

- `LocalReadTests` proves PRIM-02 on the Primary: a `Get` after two `Set`s on the same key returns the second write's value with the exact seq that write was assigned (not merely a matching value string), and a `Get` for a key nobody ever wrote returns `NotFound` -- the regression guard for RESEARCH.md Pitfall 1 (`Op.Get` must never reach `ApplyLocal`, which throws for it by design).
- `ReplicaLocalReadTests` proves PRIM-02 on a Replica: a key seeded directly on Replica B's own store (bypassing the network entirely) comes back over Replica B's listener while being absent from the Primary's store -- proof the read was served locally and not proxied. A second fact seeds a different key only on Replica B and asserts Replica C returns `NotFound` for it: two replicas with independent stores returning different answers for the same key is the sharpest available proof that nothing is shared or forwarded between nodes.
- `ReplicaRejectsWritesTests` proves D-13/D-14: a `Set` against a Replica returns `NotPrimary` (not a generic `Error`), the rejected key is never applied to that replica's store, and -- without reconnecting -- the same `CacheClient` instance still successfully completes a following `Get` on that connection, proving the rejection did not poison it. A separate fact covers `Del` returning `NotPrimary`, since the routing branch in `NodeServer.Handle` is shared and a regression special-casing only `Set` would otherwise pass undetected.
- `PipeliningTests` proves D-15/D-16 deterministically: `NodeServer.BeforeHandle` gates a "slow" `Set` on a `TaskCompletionSource` the test controls, confirmed-dispatched via a second completion signal (`slowDispatched`) so the ordering claim never depends on wall-clock timing. A "fast" `Set` on the same connection completes and is asserted `Ok` while the slow request is still provably incomplete (`slowTask.IsCompleted == false`), and each response's `Seq` is cross-checked against its *own* key's stamped store entry -- proving the correlation is by `RequestId`, not by completion position, even though the fast request was applied to the store second in wall-clock order but answered first.
- Full suite: 39/39 passed, run twice back-to-back with no `AddressInUse` failures. All four Phase 2 ROADMAP success criteria now have at least one automated test asserting them, and the repo-wide `Task.Delay`/`Thread.Sleep` ban check returns 0 across every Phase 2 test file.

## Task Commits

Each task was committed atomically:

1. **Task 1: Prove PRIM-02 local reads on the Primary and on a Replica** - `f077486` (test)
2. **Task 2: Prove a Replica rejects writes with NotPrimary and keeps the connection open** - `55580f8` (test)
3. **Task 3: Prove pipelined requests complete out of arrival order, correlated by RequestId** - `972126e` (test)

**Plan metadata:** (final docs commit recorded separately by orchestrator in worktree mode)

## Files Created/Modified

- `tests/DistributedCache.Tests/LocalReadTests.cs` - PRIM-02 proof on the Primary: latest local value + seq on GET, NotFound for an unwritten key
- `tests/DistributedCache.Tests/ReplicaLocalReadTests.cs` - PRIM-02 proof on a Replica: own pre-seeded store, absent on the Primary, divergent between Replica B and Replica C
- `tests/DistributedCache.Tests/ReplicaRejectsWritesTests.cs` - D-13/D-14 proof: NotPrimary on Set/Del, nothing applied, connection stays usable
- `tests/DistributedCache.Tests/PipeliningTests.cs` - D-15/D-16 proof: later request answered first on one connection, matched by RequestId, gated deterministically via BeforeHandle

## Decisions Made

- Switched `ReplicaLocalReadTests`'s seeding calls from `ApplyReplicated` (with an explicit seq, as the plan's primary suggestion) to `ApplyLocal` after discovering a real bug during execution: `NodeClusterFixture` is an `IClassFixture`, so `ReplicaB.Store` is one shared instance across every fact in the class. Two facts both calling `ApplyReplicated(..., seq: 1)` collide on the store's single `LastAppliedSeq` idempotency gate -- whichever fact's seed call runs second silently no-ops because `1 <= LastAppliedSeq` is already true. `ApplyLocal` self-allocates its own seq and carries no such gate, so it is safe regardless of xUnit's fact execution order. Documented in-code on both call sites.
- Removed `ConfigureAwait(false)` from two `await` calls in `PipeliningTests` (one in the `[Fact]` body, one inside the `BeforeHandle` lambda defined within it) after `dotnet build -warnaserror` failed on xUnit analyzer rule xUnit1030 ("test methods should not call ConfigureAwait(false)"). Kept the whole file consistent with the same build gate the rest of the suite already passes under, rather than special-casing the lambda.

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 1 - Bug] Fixed idempotency-gate race in `ReplicaLocalReadTests` seeding**
- **Found during:** Task 1 verification (`dotnet test --filter "FullyQualifiedName~LocalReadTests"`)
- **Issue:** Both facts in `ReplicaLocalReadTests` seeded `fixture.ReplicaB.Store` via `ApplyReplicated(Op.Set, key, value, seq: 1)` as the plan's primary suggestion described. Since the fixture's store is shared across facts in the class and `ApplyReplicated`'s apply gate is `seq <= LastAppliedSeq -> no-op`, whichever fact ran second with the same explicit seq `1` silently failed to apply, surfacing as the seeded key returning `NotFound` instead of `Ok`.
- **Fix:** Switched both seeding calls to `ApplyLocal` (the plan's explicitly sanctioned alternative), which self-allocates its own seq and has no idempotency gate to race against. Added an in-code comment on both call sites explaining the race and why `ApplyLocal` avoids it.
- **Files modified:** `tests/DistributedCache.Tests/ReplicaLocalReadTests.cs`
- **Verification:** `dotnet test --filter "FullyQualifiedName~LocalReadTests"` reports 4 passed, 0 failed; confirmed stable across repeated runs.
- **Committed in:** `f077486` (part of Task 1 commit)

**2. [Rule 3 - Blocking] Removed `ConfigureAwait(false)` flagged by xUnit1030 under `-warnaserror`**
- **Found during:** Task 3 (`dotnet build -warnaserror --no-incremental`)
- **Issue:** `PipeliningTests.cs` called `.ConfigureAwait(false)` on two `await` expressions inside the `[Fact]` method's lexical scope (one directly in the test body, one inside the `BeforeHandle` lambda it defines). The xUnit analyzer's xUnit1030 rule flags this because it may bypass xUnit's parallelization limits; the project's build treats all warnings as errors, so the build failed.
- **Fix:** Removed `.ConfigureAwait(false)` from both call sites.
- **Files modified:** `tests/DistributedCache.Tests/PipeliningTests.cs`
- **Verification:** `dotnet build tests/DistributedCache.Tests/DistributedCache.Tests.csproj -warnaserror --no-incremental` exits 0 with 0 warnings, 0 errors.
- **Committed in:** `972126e` (part of Task 3 commit)

---

**Total deviations:** 2 auto-fixed (1 bug, 1 blocking/build-gate issue)
**Impact on plan:** Both fixes are narrowly scoped to the new test files with no production code changes and no scope creep; both are exactly the kind of "discovered during execution" issue the plan's own `ReplicaLocalReadTests` task description anticipated by explicitly sanctioning the `ApplyLocal` alternative.

## Issues Encountered

None beyond the two auto-fixed issues above, both caught by the plan's own verification commands before any commit was made.

## User Setup Required

None - no external service configuration required.

## Next Phase Readiness

- All four Phase 2 ROADMAP success criteria (PRIM-01, PRIM-02 on Primary, PRIM-02 on Replica, D-13/D-14, D-15/D-16) now have automated test coverage; Phase 2 is feature- and test-complete per its plan map (02-01, 02-02, 02-03).
- `NodeServer.BeforeHandle` is now proven as a reusable deterministic-ordering test seam (demonstrated once in `PipeliningTests`) -- available for Phase 3/4's replication and convergence tests if they need similar gated-ordering proofs.
- No blockers. Phase 3 (replication primary-to-replicas) can proceed directly against `NodeServer.Store`, `NodePorts`, `CacheClient`, and `NodeClusterFixture` as established across all three Phase 2 plans.

## Self-Check: PASSED

- FOUND: tests/DistributedCache.Tests/LocalReadTests.cs
- FOUND: tests/DistributedCache.Tests/ReplicaLocalReadTests.cs
- FOUND: tests/DistributedCache.Tests/ReplicaRejectsWritesTests.cs
- FOUND: tests/DistributedCache.Tests/PipeliningTests.cs
- FOUND: commit f077486 (git log --oneline --all)
- FOUND: commit 55580f8 (git log --oneline --all)
- FOUND: commit 972126e (git log --oneline --all)
- FOUND: `dotnet test` passes 39/39, run twice back-to-back with no AddressInUse failures
- FOUND: `grep -rv '^\s*//' tests/DistributedCache.Tests/*.cs | grep -c -E 'Task\.Delay|Thread\.Sleep'` returns 0

---
*Phase: 02-node-listeners-primary-writes-local-reads*
*Completed: 2026-12-13*
