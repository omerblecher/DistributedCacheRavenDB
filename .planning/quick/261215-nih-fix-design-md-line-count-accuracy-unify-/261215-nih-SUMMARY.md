---
phase: quick-261215-nih
plan: 01
subsystem: infra
tags: [tcp, channels, refactor, code-quality, documentation]

# Dependency graph
requires:
  - phase: 06-stress-testing-documentation-delivery
    provides: completed NodeServer.cs and ReplicationSender.cs connection-handling code to refactor
provides:
  - Unified catch-filter clauses on NodeServer.HandleConnectionAsync's frame-read loop and writer-task drain
  - Unified fault-catch filter on ReplicationSender.RunConnectionLoopAsync's attempt try (ProtocolException kept separate per CR-01)
  - Two extracted NodeServer private methods (ApplyReplicatedInlineAsync, DispatchClientRequest) carrying their relocated rationale comments
  - One extracted ReplicationSender private method (TeardownAttemptAsync) carrying the per-attempt teardown sequence
  - A timestamped log line on every NodeServer connection-close path
  - A timestamped log line on a previously-silent inline replicated-apply failure
  - An accurate DESIGN.md line-budget bullet reporting both total and code-only src/ line counts
affects: [documentation, code-review]

# Tech tracking
tech-stack:
  added: []
  patterns:
    - "Unified catch-filter clauses (catch (Exception ex) when (ex is A or B or C)) for groups of catches that share one plain body, replacing one catch block per exception type"
    - "Extracting an inline per-connection fast path (ApplyReplicatedInlineAsync) and a fire-and-forget dispatch helper (DispatchClientRequest) out of a large connection-handling method, with their XML-doc rationale moved onto the new method rather than duplicated"
    - "Per-attempt teardown extracted into its own async helper (TeardownAttemptAsync) parameterized by the attempt's locals, called from a `finally` block to keep ordering (cancel -> complete -> close -> drain -> dispose) in one place"

key-files:
  created: []
  modified:
    - src/DistributedCache/Networking/NodeServer.cs
    - src/DistributedCache/Networking/ReplicationSender.cs
    - DESIGN.md

key-decisions:
  - "Line counter showed total=1912 after Tasks 1-2 (over the 1904 pre-refactor ceiling), so an extra line-budget trim pass (tightening two XML doc comments) was done before Task 3, per the plan's own instruction to revisit Tasks 1-2 if the recount exceeds budget"
  - "Kept ProtocolException as a separate catch clause in ReplicationSender per the plan's explicit instruction, preserving its CR-01 rationale verbatim rather than merging it into the unified fault filter"

patterns-established: []

requirements-completed: [QUICK-261215-nih]

# Metrics
duration: ~20min
completed: 2026-12-15
---

# Phase quick-261215-nih Plan 01: Unify catch blocks, extract helpers, and fix DESIGN.md line-budget claim Summary

**Unified four-way catch filters and extracted two helper methods each in NodeServer.HandleConnectionAsync and ReplicationSender.RunConnectionLoopAsync, added two previously-missing log lines, and corrected DESIGN.md's line-budget bullet to report both total (1,901) and code-only (831) src/ line counts.**

## Performance

- **Duration:** ~20 min
- **Started:** 2026-12-15T17:00 (approx, first task commit 17:00:24+02:00)
- **Completed:** 2026-12-15T17:04:12+02:00 (last task commit)
- **Tasks:** 3/3 completed (plus one additional line-budget trim pass required by Task 3's action block)
- **Files modified:** 3 (NodeServer.cs, ReplicationSender.cs, DESIGN.md)

## Accomplishments
- NodeServer.HandleConnectionAsync's frame-read catch (4 clauses -> 1 filtered clause) and writer-drain catch (2 clauses -> 1 filtered clause) are unified; the inline replicated-apply fast path and the fire-and-forget client dispatch are extracted into `ApplyReplicatedInlineAsync` and `DispatchClientRequest`, each carrying its relocated rationale (ordering fix / CR-02 / CONV-01 / LastAppliedSeq race for the former; D-15/D-16 for the latter). The previously-silent inline-apply catch now logs one timestamped line before swallowing; every connection-close path now logs one timestamped line.
- ReplicationSender.RunConnectionLoopAsync's four plain fault catches (EndOfStreamException/IOException/SocketException/ObjectDisposedException) are unified into one filtered clause; `ProtocolException` stays a separate clause with its CR-01 rationale intact. The `finally` block's teardown sequence (fault flag + D-29 throttled log, cancel, complete channel, close socket, bounded drain, dispose) is extracted into `TeardownAttemptAsync`, called from the loop's `finally`, preserving the cancel -> complete -> close -> drain -> dispose ordering exactly.
- DESIGN.md's line-budget bullet now states both the total (1,901) and code-only (831) `src/` line counts, computed with the same awk-based counter used throughout, and is no longer stale against the post-refactor tree.
- All 64 existing xUnit tests pass after every task (ordering, backpressure, reconnect, read-your-writes scenarios all green).

## Task Commits

Each task was committed atomically:

1. **Task 1: Refactor NodeServer.HandleConnectionAsync (fixes 2a-2d + 4)** - `8c7f13e` (refactor)
2. **Task 2: Refactor ReplicationSender.RunConnectionLoopAsync (fixes 3a-3b)** - `6df6253` (refactor)
3. **Line-budget trim (required by Task 3's "revisit Tasks 1-2 if over budget" instruction)** - `ad3ad42` (refactor)
4. **Task 3: Update DESIGN.md line-budget bullet with recomputed total and code-only counts (fix 1)** - `1fc905c` (docs)

_Note: commit `ad3ad42` is an extra commit not explicitly named in the plan's task list, but is required by Task 3's own action text ("if it is higher, revisit Tasks 1-2 to remove added bulk before continuing"). See Deviations below._

## Files Created/Modified
- `src/DistributedCache/Networking/NodeServer.cs` - Unified catch filters, extracted `ApplyReplicatedInlineAsync` and `DispatchClientRequest`, added two log lines, tightened relocated XML doc wording
- `src/DistributedCache/Networking/ReplicationSender.cs` - Unified fault-catch filter (ProtocolException kept separate), extracted `TeardownAttemptAsync`, collapsed its parameter list formatting
- `DESIGN.md` - Line-budget bullet now reports total + code-only line counts matching the post-refactor tree

## Line Counter Baseline and Final Output

Counter (from the plan's context block, Git Bash, excludes `obj/`/`bin/`):

```
find /c/code/DistributedCacheRavenDB/src -name '*.cs' -not -path '*/obj/*' -not -path '*/bin/*' -print0 | xargs -0 awk '{t++} /^[[:space:]]*$/{b++; next} /^[[:space:]]*\/\//{c++; next} END{print "total="t, "blank="b, "comment="c, "code="t-b-c}'
```

- **Pre-refactor baseline (run before Task 1 edits):** `total=1904 blank=173 comment=888 code=843` — matches the plan's user-verified baseline (total=1904, code=843; comment count 888 vs. the plan's stated 886 is within the plan's stated tolerance).
- **After Task 1 + Task 2 (before the trim pass):** `total=1912 blank=176 comment=900 code=836` — over the 1904 ceiling, triggering Task 3's "revisit Tasks 1-2" instruction.
- **Final, post-trim, used in DESIGN.md:** `total=1901 blank=? comment=? code=831` (recomputed as `total=1901 code=831` via the Task 3 verify command) — within the 1904 ceiling, and exactly matching the numbers now written into DESIGN.md's line-budget bullet.

## Decisions Made
- Kept the trim pass's scope limited to wording/formatting (XML doc tightening, parameter-list formatting) rather than removing any rationale content — all CR-02, CONV-01, LastAppliedSeq-race, D-15, D-16, CR-01, and dotnet/runtime#107209 references remain present and were re-verified by grep after trimming.
- Chose to commit the trim as its own small `refactor(quick)` commit rather than folding it into the Task 1/2 commits (would require amending already-created commits, against the no-amend policy) or into the Task 3 `docs` commit (would mix a `.cs` behavior-preserving refactor into a documentation-only commit).

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 3 - Blocking, per plan's own instruction] Line counter exceeded the 1904 pre-refactor ceiling after Tasks 1-2**
- **Found during:** Task 3's action step (run the line counter on the post-refactor tree before editing DESIGN.md)
- **Issue:** After Tasks 1 and 2, the counter reported `total=1912`, above the plan's required `<= 1904` ceiling. The plan's own Task 3 action text says: "if it is higher, revisit Tasks 1-2 to remove added bulk before continuing."
- **Fix:** Tightened the XML doc wording on `ApplyReplicatedInlineAsync` (NodeServer.cs) and collapsed `TeardownAttemptAsync`'s parameter list onto fewer lines (ReplicationSender.cs), with no change to behavior or to any of the rationale terms required by the tasks' `<done>` criteria (CR-02, CONV-01, LastAppliedSeq race, D-15, D-16, CR-01, 107209 — all re-verified present by grep).
- **Files modified:** `src/DistributedCache/Networking/NodeServer.cs`, `src/DistributedCache/Networking/ReplicationSender.cs`
- **Verification:** Build succeeded, all 64 tests passed, every Task 1 and Task 2 grep check still returned >= 1, and the recomputed counter showed `total=1901 code=831`, within budget.
- **Committed in:** `ad3ad42`

---

**Total deviations:** 1 auto-fixed (1 blocking, explicitly anticipated by the plan's own Task 3 action text).
**Impact on plan:** No scope creep — the fix was wording/formatting only, explicitly anticipated and instructed by the plan itself, and did not touch any behavior, test, or the rationale content the plan's `<done>` criteria require to remain present.

## Issues Encountered
None beyond the line-budget overshoot documented above.

## User Setup Required
None - no external service configuration required.

## Next Phase Readiness
- `NodeServer.HandleConnectionAsync` and `ReplicationSender.RunConnectionLoopAsync` are both materially shorter and more legible, with identical behavior (plus the two new log lines) and all rationale intact in the extracted methods.
- DESIGN.md's line-budget claim is now accurate against the current tree.
- STATE.md's "Quick Tasks Completed" table has NOT been updated by this executor, per the orchestrator's explicit instruction to confirm with the user first — see the report back to the orchestrator for details.

---
*Phase: quick-261215-nih*
*Completed: 2026-12-15*

## Self-Check: PASSED

All created/modified files verified present (NodeServer.cs, ReplicationSender.cs, DESIGN.md, this SUMMARY.md, PLAN.md). All four commit hashes (8c7f13e, 6df6253, ad3ad42, 1fc905c) verified present in `git log`.
