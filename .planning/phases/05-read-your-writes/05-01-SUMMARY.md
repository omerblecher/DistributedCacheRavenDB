---
phase: 05-read-your-writes
plan: 01
subsystem: api
tags: [tcp, read-your-writes, interlocked, cache-client, node-server]

# Dependency graph
requires:
  - phase: 01-wire-protocol-in-memory-store
    provides: "KeyValueStore.LastAppliedSeq / WaitForAppliedSeqAsync, CacheRequest.Seq dual-purpose convention"
  - phase: 02-node-listeners-primary-writes-local-reads
    provides: "NodeServer.Handle routing, ResponseStatus.NotCaughtUp forward reference"
provides:
  - "CacheClient.LastWrittenSeq / RecordWrittenSeq ratcheting read-your-writes token, auto-attached on GetAsync"
  - "NodeServer.ReadYourWritesTimeout + HandleAsync bounded-wait Get path returning ResponseStatus.NotCaughtUp on timeout"
affects: [05-02, 05-03, phase-6-design-doc]

# Tech tracking
tech-stack:
  added: []
  patterns: ["Interlocked compare-exchange-to-max ratchet for a client-side watermark (mirrors KeyValueStore.LastAppliedSeq)", "CancellationTokenSource.CreateLinkedTokenSource + CancelAfter for a bounded async wait with a distinct timeout-vs-teardown exception filter"]

key-files:
  created: []
  modified:
    - src/DistributedCache/Networking/CacheClient.cs
    - src/DistributedCache/Networking/NodeServer.cs

key-decisions:
  - "D-34/D-35/D-36 implemented as specified: ratcheting max token, DEL counts as a write, GetAsync auto-attaches with no caller bookkeeping"
  - "D-37/D-38: ReadYourWritesTimeout fixed at 1000ms, static readonly on NodeServer"
  - "D-40: NotCaughtUp returned as a normal CacheResponse status, never a thrown exception"

patterns-established:
  - "Pattern 1: client-side monotonic watermark via Interlocked.Read + CompareExchange-to-max loop, same discipline as server-side LastAppliedSeq/LastSentSeq"
  - "Pattern 2: bounded async wait wrapper (HandleAsync) layered above an existing synchronous handler (Handle), with the wrapper owning timeout/cancellation translation so the synchronous core never changes"

requirements-completed: [RYW-01, RYW-02]

# Metrics
duration: 12min
completed: 2026-12-14
---

# Phase 5 Plan 01: Read-Your-Writes Wiring Summary

**CacheClient now tracks a ratcheting last-written-seq token and attaches it automatically to every GetAsync; NodeServer's Get path waits up to 1000ms against KeyValueStore.WaitForAppliedSeqAsync and answers NotCaughtUp on timeout instead of ever hanging or erroring.**

## Performance

- **Duration:** 12 min
- **Started:** 2026-12-14T16:38:00+02:00 (approx, worktree setup)
- **Completed:** 2026-12-14T16:50:00+02:00
- **Tasks:** 2
- **Files modified:** 2

## Accomplishments
- `CacheClient.LastWrittenSeq`/`RecordWrittenSeq` ratchet implemented and wired into `SetAsync`/`DelAsync`/`GetAsync` (RYW-01)
- `NodeServer.ReadYourWritesTimeout`/`HandleAsync` bounded-wait wrapper implemented and wired into the D-15 dispatch task (RYW-02)
- Full Phase 1-4 regression suite (57 tests) stays green, including the specific named tests called out in both tasks' acceptance criteria (`PipeliningTests`, `ReplicationReconnectTests`, `ReplicationProtocolFaultTests`, `ReplicaLocalReadTests`, `ReplicaRejectsWritesTests`, `LocalReadTests`)
- Zero new types, wire-protocol fields, enum members, or package references — exactly as the plan's success criteria require

## Task Commits

Each task was committed atomically:

1. **Task 1: CacheClient tracks and auto-attaches its ratcheting read token (RYW-01)** - `c0bde90` (feat)
2. **Task 2: NodeServer honours the read token with a bounded wait, answering NotCaughtUp on timeout (RYW-02)** - `0e43bd9` (feat)

_No TDD tasks in this plan (`tdd="false"` on both)._

## Files Created/Modified
- `src/DistributedCache/Networking/CacheClient.cs` - Added `_lastWrittenSeq` field, `LastWrittenSeq` property, `RecordWrittenSeq` forward-only ratchet; `SetAsync`/`DelAsync` now `async` methods that record the acked `Seq`; `GetAsync` passes `LastWrittenSeq` instead of the literal `0`; rewrote the three stale Phase-5-forward-reference doc comments
- `src/DistributedCache/Networking/NodeServer.cs` - Added `ReadYourWritesTimeout` named constant and `HandleAsync` async wrapper around the existing synchronous `Handle`; switched the D-15 dispatch task's call site to `await HandleAsync(request, ct)`; updated `Handle`'s doc comment to describe the new upstream wait

## Decisions Made
- Followed D-34 through D-40 exactly as locked in `05-CONTEXT.md` — no deviation from the plan's prescribed timeout value (1000ms), ratchet shape, or exception-filter discipline.
- Kept `RecordWrittenSeq` unconditional (no `Status` branch) per the plan's explicit reasoning: every non-`Ok` response carries `Seq == 0`, which the forward-only ratchet treats as a no-op, so branching on `Status` would be redundant code.

## Deviations from Plan

**Minor self-correction during Task 2 implementation (no Rule triggered — caught before commit):** While applying the plan's literal edit instructions, the first pass of the `old_string`/`new_string` edit placed the pre-existing `Handle` doc comment above the new `HandleAsync` method instead of above `Handle` itself (an artifact of how the edit's anchor text — the closing `</summary>` immediately preceding `private CacheResponse? Handle(...)` — was shared between the two insertions). This was caught immediately by re-reading the file before building, and corrected by restructuring so `HandleAsync` gets its own new doc comment and `Handle` keeps its original doc comment (updated per the plan's Task 2 step 5 to describe the new upstream wait). No functional code was affected — this was purely a documentation-placement mistake, fixed before the build/test/commit sequence ran. Not logged as a Rule 1/2/3 deviation because no shipped code or behavior was ever wrong; it is noted here only for transparency.

None - plan executed exactly as written otherwise. No auto-fixes under Rules 1-3, no architectural questions under Rule 4, no authentication gates encountered.

## Issues Encountered
None - both tasks built and passed the full test suite on the first attempt after the doc-comment correction above.

## User Setup Required
None - no external service configuration required.

## Next Phase Readiness
- RYW-01 and RYW-02 are both implemented in production code; Plan 02 (behavioral tests proving read-your-writes, including the deliberate-timeout fact) and Plan 03 can now build directly against `CacheClient.LastWrittenSeq`/`RecordWrittenSeq` and `NodeServer.ReadYourWritesTimeout`/`HandleAsync` with no further wiring needed.
- No blockers. The `src/` line-count overrun flagged in the plan's objective (already past the ~1,500-line soft ceiling before this phase) is unchanged by this plan's two targeted edits and remains a Phase 6 DESIGN.md "what I'd do differently" item (GUAR-01/DOC-02), not something this plan was scoped to address.

---
*Phase: 05-read-your-writes*
*Completed: 2026-12-14*

## Self-Check: PASSED

- FOUND: src/DistributedCache/Networking/CacheClient.cs
- FOUND: src/DistributedCache/Networking/NodeServer.cs
- FOUND: .planning/phases/05-read-your-writes/05-01-SUMMARY.md
- FOUND: commit c0bde90 (Task 1)
- FOUND: commit 0e43bd9 (Task 2)
- FOUND: commit fa0290f (SUMMARY metadata)
