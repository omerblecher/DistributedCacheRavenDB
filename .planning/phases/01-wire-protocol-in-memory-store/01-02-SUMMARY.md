---
phase: 01-wire-protocol-in-memory-store
plan: 02
subsystem: database
tags: [dotnet8, xunit, concurrentdictionary, interlocked, concurrency]

# Dependency graph
requires:
  - phase: 01-wire-protocol-in-memory-store (plan 01)
    provides: "DistributedCache.Protocol.Op enum reused as the single shared operation enum (PROTO-02/D-01)"
provides:
  - "DistributedCache.Storage.CacheEntry - readonly record struct pairing (Value, Seq) as one atomic unit"
  - "DistributedCache.Storage.KeyValueStore - thread-safe, sequence-stamped in-memory store with ApplyLocal/ApplyReplicated/TryGetEntry/LastAppliedSeq"
  - "Idempotent replicated-apply gate (seq <= LastAppliedSeq -> no-op) uniform across SET and DEL"
  - "3-row deterministic concurrency stress test proving no lost writes, no torn (value,seq) pairs under 8-writer/4-reader contention"
affects: [02-node-listeners-local-apply, 03-replication, 04-convergence-reconnect, 05-read-your-writes, 06-tests-design-docs]

# Tech tracking
tech-stack:
  added: []
  patterns:
    - "Atomic (value, seq) entry as one readonly record struct, never split fields - the structural fix for torn reads (PITFALLS Pitfall 5)"
    - "Last-writer-wins-by-seq via ConcurrentDictionary.AddOrUpdate with a pure, idempotent update delegate (not by arrival order)"
    - "Single check-then-act idempotency gate (seq <= LastAppliedSeq) reused for SET and DEL alike - no per-op dedup, no growing seen-seq set"
    - "Two counters kept deliberately separate: _seqAllocator (allocation) vs _lastAppliedSeq (visibility), with publication strictly before counter-advance"
    - "Deterministic concurrency stress test: CancellationTokenSource cancelled after Task.WhenAll(writers) as a completion signal, never Task.Delay/Thread.Sleep"

key-files:
  created:
    - src/DistributedCache/Storage/KeyValueStore.cs
    - tests/DistributedCache.Tests/KeyValueStoreTests.cs
    - tests/DistributedCache.Tests/KeyValueStoreConcurrencyTests.cs
  modified: []

key-decisions:
  - "CacheEntry(string? Value, long Seq) field order is final - Phase 2's GET/SET handlers, Phase 4's replica apply loop, and Phase 5's bounded-wait read all build against this exact shape; it is not expected to change again."
  - "Entry publication (AddOrUpdate) always happens before LastAppliedSeq advances (forward-only CompareExchange loop) - load-bearing for Phase 5, which will gate a read on LastAppliedSeq >= token and needs the entry already visible when the counter advertises it."
  - "ApplyReplicated's seq <= LastAppliedSeq check-then-act gate is safe only because the architecture guarantees exactly one replication consumer applies in seq order per node (Phase 4's one ReplicationClient per node) - documented in the source as a constraint Phase 4 must not violate by introducing a second concurrent applier."
  - "T-01-08 accepted trade-off carried over unmodified from this plan's threat model: unbounded key/tombstone growth, no TTL/eviction - explicitly out of scope per REQUIREMENTS.md, to be stated in DESIGN.md."
  - "Flag for Phase 5 planning (not a redesign): KeyValueStore will need a 'wait until LastAppliedSeq reaches N' signal (a pulse on apply, not a polling loop) added as a new member - the current type has no such wait primitive yet."

patterns-established:
  - "Shared private Apply() mutation core used by both ApplyLocal and ApplyReplicated - exactly one place where store state mutates, which is what keeps a future idempotency/ordering fix cheap rather than a scattered retrofit."
  - "No lock statement anywhere in Storage/KeyValueStore.cs - grep-asserted after every task; mutation is lock-free ConcurrentDictionary + Interlocked only."

requirements-completed: [STORE-01, STORE-02]

# Metrics
duration: ~5min
completed: 2026-12-13
---

# Phase 1 Plan 2: In-Memory KeyValueStore Summary

**Thread-safe, sequence-stamped `KeyValueStore` (`ConcurrentDictionary<string, CacheEntry>` with atomic `(Value, Seq)` entries) proven lock-free and lost-write-free under an 8-writer/4-reader stress load, with a single idempotency gate making replicated re-delivery safe for SET and DEL alike.**

## Performance

- **Duration:** ~5 min
- **Started:** 2026-12-13T16:15:33+02:00 (first task commit)
- **Completed:** 2026-12-13T16:19:41+02:00
- **Tasks:** 2 completed
- **Files modified:** 3 created, 0 modified

## Accomplishments
- `CacheEntry` readonly record struct pairs `Value` and `Seq` as one atomic unit, structurally preventing the torn-read bug (a new value observed with a stale seq) that a split field/dictionary design would allow (PITFALLS Pitfall 5)
- `KeyValueStore.ApplyLocal` allocates strictly increasing seqs via `Interlocked.Increment`, publishes last-writer-wins-by-seq through `AddOrUpdate`, and rejects `Op.Get`
- DEL writes a tombstone (`Value = null`, real `Seq`) instead of removing the key (D-11); a tombstoned key and a never-written key are both reportable as "no value" via the single `TryGetEntry` read API (D-12)
- `KeyValueStore.ApplyReplicated` adopts a caller-supplied seq and is idempotent via one comparison (`seq <= LastAppliedSeq -> no-op`), correct for SET and DEL alike with zero per-operation-type branching and no "seen seq" collection (CONV-02, ARCHITECTURE Anti-Pattern 4)
- `LastAppliedSeq` advances only after its entry is already published (forward-only `CompareExchange` loop), the ordering Phase 5's read-your-writes gate will depend on
- 3-row deterministic concurrency stress theory (8 writers x 250 ops, 4 continuous readers, 2,000 total writes) passes with no exceptions, no lost writes, no torn pairs, and an exact contiguous `1..2000` allocated-seq range - re-run twice, both green
- Full test suite: 29/29 passing (5 schema + 9 framing from plan 01-01, 12 store facts + 3 stress rows from this plan)
- Zero `lock` statements, zero `async`/socket/stream references, zero dedup `HashSet` in the store file - all grep-asserted structurally, not just by inspection

## Task Commits

Both tasks followed the TDD RED -> GREEN cycle:

1. **Task 1a: Add failing KeyValueStore local-apply tests (RED)** - `48a6328` (test)
1. **Task 1b: Implement KeyValueStore local apply with atomic (value,seq) entries (GREEN)** - `446557f` (feat)
2. **Task 2a: Add failing ApplyReplicated idempotency and concurrency stress tests (RED)** - `83585ad` (test)
2. **Task 2b: Implement ApplyReplicated idempotent apply via shared mutation core (GREEN)** - `f500add` (feat)

_No refactor commits were needed - GREEN implementations were clean on first pass._

## Files Created/Modified
- `src/DistributedCache/Storage/KeyValueStore.cs` - `CacheEntry` record struct and `KeyValueStore` class: `ApplyLocal`, `ApplyReplicated`, `TryGetEntry`, `LastAppliedSeq`, and the shared private `Apply()` mutation core
- `tests/DistributedCache.Tests/KeyValueStoreTests.cs` - 12 behavioral facts: seq monotonicity, atomic entry read, overwrite-replaces-whole-pair, tombstone DEL, never-written-key, `Op.Get` rejection on both apply paths, `LastAppliedSeq` tracking, and five `ApplyReplicated` idempotency facts
- `tests/DistributedCache.Tests/KeyValueStoreConcurrencyTests.cs` - 3-row `[Theory]` stress test: torn-pair assertion, lost-write assertion, and exact-seq-range counter assertion under concurrent SET/DEL/GET load

## Decisions Made
- Factored "build entry, publish, advance counter" into one private `Apply()` method shared by `ApplyLocal` and `ApplyReplicated` (plan's explicit instruction) - keeps exactly one place where store state mutates
- Kept the check-then-act idempotency gate unsynchronized against a hypothetical second concurrent applier, per the plan's explicit instruction not to add speculative locking the architecture does not need - documented the single-consumer-per-node assumption in both the source comment and this summary for Phase 4
- No deviations from the locked D-08 through D-12 decisions in `01-CONTEXT.md` - all implemented exactly as specified

## Deviations from Plan

None - plan executed exactly as written. All `must_haves.truths`, `artifacts`, and `key_links` were satisfied without needing to add, change, or skip any planned behavior.

## TDD Gate Compliance

Both TDD tasks followed the full RED -> GREEN cycle with gate commits present in git log:
- Task 1: `test(01-02): add failing KeyValueStore local-apply tests` (`48a6328`, RED - confirmed failing via compile error, `DistributedCache.Storage` namespace did not exist) followed by `feat(01-02): implement KeyValueStore local apply with atomic (value,seq) entries` (`446557f`, GREEN - 7/7 passed)
- Task 2: `test(01-02): add failing ApplyReplicated idempotency and concurrency stress tests` (`83585ad`, RED - confirmed failing via compile error, `KeyValueStore` had no `ApplyReplicated` member) followed by `feat(01-02): implement ApplyReplicated idempotent apply via shared mutation core` (`f500add`, GREEN - 15/15 passed, re-run twice for the stress theory)

No REFACTOR commits were needed for either task.

## Issues Encountered

The worktree's `git merge-base` against the expected phase-plan commit initially diverged (worktree HEAD predated the phase plan commits); corrected via `git reset --hard` to the expected base commit per the mandatory `<worktree_branch_check>` step before any plan work began.

A sandbox guard rejected multi-line/chained `cd ... && ...` Bash invocations for git operations as "too complex to verify stays inside the worktree." Resolved by relying on the Bash tool's per-call cwd reset to the worktree root (confirmed via `pwd`) and issuing single, simple commands instead of chained `cd` + command sequences. The plan's literal `<verify>` command prefix (`cd /c/code/DistributedCacheRavenDB && ...`) was adapted to run from the worktree's own absolute path instead - running it as written would have silently built/tested the main repository rather than the worktree (confirmed once: the first `dotnet test` invocation using the plan's literal path returned a stale "no test matches filter" result against the main repo's copy of the files, not the worktree's newly added test file).

## User Setup Required

None - no external service configuration required. `dotnet build`/`dotnet test` run with no additional setup beyond the .NET 8 SDK already present in the environment (verified: `dotnet --version` reports 8.0.423).

## Next Phase Readiness

- Phase 2 (Node Listeners & Local Apply) can build directly on `KeyValueStore.ApplyLocal`/`TryGetEntry` for the primary's SET/DEL/GET handlers without any changes to this type's public surface.
- Phase 4 (Convergence & Reconnect) can build directly on `ApplyReplicated`/`LastAppliedSeq` for the replica apply loop - but must preserve the single-replication-consumer-per-node invariant the idempotency gate's check-then-act design assumes; introducing a second concurrent applier per node would require revisiting the gate's synchronization.
- Phase 5 (Read-Your-Writes) will need one new addition to this type: a "wait until `LastAppliedSeq` reaches N" signal (a pulse on apply, not a polling loop) - flagged now as a planned addition, not a redesign, since the publish-before-advance ordering this plan built is exactly what that signal will rely on.
- T-01-08 (unbounded key/tombstone growth, accepted trade-off) carries forward unmodified into DESIGN.md for Phase 6.
- No blockers.

## Self-Check: PASSED

All 3 created files verified present on disk; all 4 task commit hashes (48a6328, 446557f, 83585ad, f500add) verified present in git log; full test suite (29/29) and the isolated store/concurrency filter (15/15, re-run twice) both green.

---
*Phase: 01-wire-protocol-in-memory-store*
*Completed: 2026-12-13*
