---
phase: 04-convergence-reconnect
plan: 05
subsystem: networking
tags: [tcp, nodeserver, hello-protocol, convergence, gap-closure]

# Dependency graph
requires:
  - phase: 04-convergence-reconnect
    provides: "04-01's CONV-01 Hello/answerer contract and 04-REVIEW.md's CR-02 finding this plan closes"
provides:
  - "Op.Hello excluded from NodeServer.HandleConnectionAsync's inline replicated-apply fast-path routing condition, for any Seq, on any node role"
  - "Corrected comments in NodeServer.cs: no remaining claim that Handle always returns null for Seq > 0"
  - "Raw-socket regression fact proving a nonzero-Seq Hello on a Replica still gets a real reply instead of hanging"
affects: [04-VERIFICATION, 04-REVIEW]

# Tech tracking
tech-stack:
  added: []
  patterns: ["Op-level routing exclusions (Op.Get, Op.Hello) must both precede the Seq>0 role check in HandleConnectionAsync's inline fast-path condition"]

key-files:
  created: []
  modified:
    - src/DistributedCache/Networking/NodeServer.cs
    - tests/DistributedCache.Tests/NodeServerTests.cs

key-decisions:
  - "Took the exclusion approach (request.Op != Op.Hello in the routing condition) over the alternative of checking Handle's result and enqueueing it if non-null -- the inline branch exists specifically to apply a replicated write synchronously in wire order, and a Hello has no such ordering relationship with the op stream, so routing it through the normal pipelined dispatch is correct on the merits"
  - "Reversed 04-01-PLAN.md's explicit instruction not to add an Op.Hello exclusion -- that instruction's reasoning (a Hello carries Seq == 0 so it falls through anyway) was correct for the shipped ReplicationSender but wrong for the documented contract, which must hold regardless of the Seq value a caller sends"

requirements-completed: [CONV-01]

# Metrics
duration: ~20min
completed: 2026-12-14
---

# Phase 04 Plan 05: Hello Fast-Path Exclusion Summary

**Closed VERIFICATION gap 1 / CR-02 by excluding `Op.Hello` from `NodeServer.HandleConnectionAsync`'s inline replicated-apply fast path, so a Hello carrying a nonzero `Seq` is answered instead of silently hanging its caller forever.**

## Performance

- **Duration:** ~20 min
- **Started:** 2026-12-14T10:05:00Z (approx)
- **Completed:** 2026-12-14T10:25:29Z
- **Tasks:** 2 completed
- **Files modified:** 2

## Accomplishments
- `HandleConnectionAsync`'s inline fast-path condition now reads `!_isPrimary && request.Op != Op.Get && request.Op != Op.Hello && request.Seq > 0` — a Hello can no longer enter the inline-and-discard branch, on any node in any role, for any `Seq`.
- Removed the false premise ("Handle always returns null for Seq > 0") from both the inline branch's justification comment and the discard-site comment, replacing it with the actual invariant: the condition narrows this path to a replicated Set/Del specifically.
- Extended `Handle`'s `<summary>` with the routing invariant that makes its "always produces a reply" contract hold end-to-end, not just inside `Handle` itself.
- Added a raw-socket regression fact, `Hello_WithNonzeroSeqOnReplicaOverRawSocket_StillRepliesInsteadOfHanging`, proving a Hello with `Seq: 5` against a Replica seeded to `LastAppliedSeq == 7` returns `(Ok, null, 7, 99)`, leaves the store and connection untouched, and does not hang.
- Proved the fact is a genuine regression test: with the fix temporarily reverted, the fact fails by exhausting its 5-second deadlock guard (`OperationCanceledException` from `ReadMessageAsync`), not by an assertion mismatch — confirming the failure mode being regressed is the hang itself.

## Task Commits

Each task was committed atomically:

1. **Task 1: Exclude Op.Hello from the inline replicated-apply fast-path condition** - `90a7b08` (fix)
2. **Task 2: Regression fact — a nonzero-Seq Hello on a Replica still gets a real reply** - `27423df` (test)

**Plan metadata:** (pending — committed by orchestrator post-merge in worktree mode)

## Files Created/Modified
- `src/DistributedCache/Networking/NodeServer.cs` - Added `request.Op != Op.Hello` to the inline fast-path routing condition; corrected the condition's justification comment, the discard-site comment, and `Handle`'s `<summary>` to state the actual invariant instead of the false "always null" premise.
- `tests/DistributedCache.Tests/NodeServerTests.cs` - Added `Hello_WithNonzeroSeqOnReplicaOverRawSocket_StillRepliesInsteadOfHanging`; extended the class `<summary>` to document the new coverage.

## Decisions Made
- Exclusion approach over "check Handle's result and enqueue if non-null": the inline branch's whole reason for existing is synchronous in-order application of replicated writes; a Hello isn't part of that ordering domain, so it belongs in the normal pipelined dispatch path on the merits, not as a workaround.
- Deliberately reversed 04-01-PLAN.md's instruction against this exclusion, per this plan's explicit `<prior_decision_being_reversed>` directive — the earlier reasoning conflated "what the shipped sender happens to send" with "what the documented contract requires."

## Deviations from Plan

None — plan executed exactly as written. Both tasks' actions, verification steps, and acceptance criteria were followed as specified, including the mandatory red-state proof (fix reverted, fact fails on the deadlock guard; fix restored, fact passes).

## Issues Encountered

One procedural note (not a plan deviation): the initial grep/build/test verification commands were run from the main repository root instead of this worktree's root, which silently checked the wrong (already-merged) file content. Re-running every verification command with an explicit `cd` into the worktree directory resolved this — no code or test content was affected.

## Verification Results

- `dotnet build -warnaserror` exits 0 (0 warnings, 0 errors).
- `grep -n "request.Op != Op.Hello" src/DistributedCache/Networking/NodeServer.cs` — exactly 1 match, on the `HandleConnectionAsync` routing line, reading exactly `if (!_isPrimary && request.Op != Op.Get && request.Op != Op.Hello && request.Seq > 0)`.
- `grep -c "Handle always returns null for Seq > 0\|Always null here" src/DistributedCache/Networking/NodeServer.cs` — returns `0`.
- `dotnet test --filter "FullyQualifiedName~NodeServerTests"` — `Failed: 0`, 6 passed (one more than before this plan).
- Full `dotnet test` — `Failed: 0`, 57 passed, 0 skipped (no regressions in any pre-existing class, including `ReplicaRejectsWritesTests`, `PipeliningTests`, and every `Replication*` class).
- Red-state proof: with the `request.Op != Op.Hello` clause temporarily removed, the new fact failed after exhausting its 5-second `CancellationTokenSource` deadlock guard with `System.OperationCanceledException` thrown from the awaited `MessageFraming.ReadMessageAsync` call — exactly the hang this fact exists to catch. The clause was restored immediately after (confirmed via `git diff` showing no uncommitted changes against the Task 1 commit) before Task 2's commit.

## User Setup Required

None - no external service configuration required.

## Next Phase Readiness

- VERIFICATION gap 1 / CR-02 is closed: a Hello can no longer be routed into the inline-and-discard branch regardless of role or `Seq`.
- WR-02 (the inline branch's un-logged `catch (Exception)` swallow) remains unfixed and explicitly out of scope for this plan, as directed.
- T-04-02 (accepted v1 limitation: a local peer can still inject a nonzero-`Seq` Set/Del to a Replica's port) is unchanged by this plan — narrowed, not widened, and still carried forward to DESIGN.md Phase 6 (GUAR-01/DOC-02).
- No blockers for the remaining Phase 04 plans or for Phase 4 verification re-run.

## Threat Flags

None — this plan's changes are confined to the trust boundaries and threats (T-04-15, T-04-16, T-04-02, T-04-17, T-04-10) already enumerated in this plan's own `<threat_model>`; no new network endpoints, auth paths, file access patterns, or schema changes were introduced.

---
*Phase: 04-convergence-reconnect*
*Completed: 2026-12-14*

## Self-Check: PASSED

- FOUND: src/DistributedCache/Networking/NodeServer.cs
- FOUND: tests/DistributedCache.Tests/NodeServerTests.cs
- FOUND: .planning/phases/04-convergence-reconnect/04-05-SUMMARY.md
- FOUND: commit 90a7b08 (Task 1)
- FOUND: commit 27423df (Task 2)
- FOUND: commit 02e7cc7 (docs: plan metadata)
