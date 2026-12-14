---
phase: 04-convergence-reconnect
plan: 02
subsystem: api
tags: [tcp, replication, reconnect, backpressure, xunit]

# Dependency graph
requires:
  - phase: 04-convergence-reconnect
    provides: "Op.Hello wire value and NodeServer.Handle's Hello answerer (plan 04-01), ActiveClientsSnapshot D-31 test seam"
provides:
  - "ReplicationSender.RunConnectionLoopAsync: retry-forever supervisor (D-28) replacing dial-once-then-die (D-22/D-23)"
  - "ReplicationSender.ConnectAndHandshakeAsync/SendHelloAsync: Op.Hello round-trip on every (re)connect, clamped replay cursor (T-04-04 mitigation)"
  - "ReplicationSender.ReconnectAttempts (D-32) and live/clearable IsConnectionFaulted (D-33)"
  - "Per-attempt channel rebuild via CreateChannel(), eliminating stale-channel ordering gaps across reconnects"
affects: [04-03, 06-design-doc]

# Tech tracking
tech-stack:
  added: []
  patterns:
    - "Supervisor-owns-lifecycle: a single outer loop owns connect/handshake/run/teardown/retry; RunProducerAsync/RunSenderAsync only handle their own per-attempt teardown and let connection-fault exceptions propagate to the supervisor"
    - "Per-attempt resource rebuild (channel, CancellationTokenSource) instead of reuse, to make stale-state bugs unreachable by construction rather than by ordering luck"
    - "Math.Clamp on a wire-reported cursor as the concrete mitigation for a remote peer directly controlling local replay behavior"

key-files:
  created: []
  modified:
    - src/DistributedCache/Networking/ReplicationSender.cs

key-decisions:
  - "Merged the plan's two described try/catch regions (connect-failure branch and run-failure branch) into one try/catch/finally per supervisor loop iteration, using a single explicit exception catalog (EndOfStreamException before IOException, since the former derives from the latter). This keeps exactly one `catch (IOException)` in the file (the acceptance criterion's intent) while still satisfying every described behavior: eager-connect reuse on the first iteration, per-attempt increment-then-dial on every iteration after, throttled failure logging, and a single post-finally ReconnectDelay before looping."
  - "ReconnectAttempts increments only inside the 'current connection is null' branch, never for the pre-established first connection handed in from StartAsync -- satisfies D-32's exact counting rule (0 means dialled once and never faulted)."

patterns-established:
  - "A faulted replica connection is retried forever at a fixed ReconnectDelay; IsConnectionFaulted is live and clearable, ReconnectAttempts is the retry counter -- this is now the canonical reconnect lifecycle for any future outgoing connection in this codebase."

requirements-completed: [CONV-01, CONV-03]

# Metrics
duration: ~35min
completed: 2026-12-14
---

# Phase 4 Plan 02: Retry-Forever Reconnect Supervisor with Hello-Cursor Replay Summary

**ReplicationSender now retries a faulted replica forever on a 250ms fixed delay, re-handshakes via Op.Hello on every (re)connect, and resumes replay from the replica's own clamped LastAppliedSeq instead of a hardcoded 0 or a stale channel's leftover position.**

## Performance

- **Duration:** ~35 min
- **Completed:** 2026-12-14
- **Tasks:** 2/2 completed
- **Files modified:** 1

## Accomplishments
- `ReplicationSender.ReconnectDelay` (250ms, D-28) and `ReconnectLogInterval` (20, D-29) are named constants; a faulted connection is re-dialled forever with no attempt ceiling and no terminal "permanently down" state.
- `ReplicationSender.ReconnectAttempts` (D-32) is a new `Interlocked`-backed counter that only increments for genuine re-dials, never the eager first connect from `StartAsync`.
- `IsConnectionFaulted` (D-33) is now a live, clearable signal -- `true` while down/retrying, cleared back to `false` the moment a reconnect completes its Hello handshake -- superseding Phase 3's sticky "has ever faulted" meaning.
- `RunConnectionLoopAsync` is the new supervisor: owns connect -> `Op.Hello` handshake -> run -> teardown -> retry, forever. `SendHelloAsync` performs the one-shot Hello round-trip; `ConnectAndHandshakeAsync` clamps the reported cursor into `[0, primaryStore.LastAppliedSeq]` before using it as the replay start -- the concrete mitigation for a wire-reported value directly controlling local replay behavior (T-04-04).
- The per-replica channel is rebuilt from scratch via `CreateChannel()` on every attempt (never reused), so ops left in a previous attempt's channel can never be delivered out of order against `ApplyReplicated`'s idempotency gate.
- `RunSenderAsync` no longer swallows `IOException`/`ObjectDisposedException`/`SocketException` -- those now propagate out of the task so the supervisor's own try/catch is the single place that decides "this attempt is over, retry."
- The class-level doc comment and every stale D-22/D-23 reference ("dial once, no reconnect loop," "never cleared," "a dropped connection stays dropped") have been rewritten to describe the D-28/D-29/D-32/D-33 lifecycle.
- Full pre-existing test suite (53/53) passes unmodified and was re-run three times with no flakiness, including `ReplicationTests`, `ReplicationBackpressureTests`, and `ReplicationDisconnectedReplicaTests` -- the three regression gates the plan specifically calls out.

## Task Commits

Each task was committed atomically:

1. **Task 1: Observability surface and per-attempt plumbing (D-32, D-33, ReconnectDelay) -- build stays green** - `ebf3c17` (feat)
2. **Task 2: Retry-forever supervisor loop with the Op.Hello handshake and Hello-cursor replay (D-28/D-29/D-33, CONV-01)** - `09f7d7f` (feat)

_Plan metadata commit pending (this SUMMARY + any shared-file updates the orchestrator applies after merge)._

## Files Created/Modified
- `src/DistributedCache/Networking/ReplicationSender.cs` - Added `ReconnectDelay`/`ReconnectLogInterval` constants, `ReconnectAttempts` counter, mutable per-attempt `_channel` field with `CreateChannel()` helper, `fromSeqExclusive`/`channel` parameters on `RunProducerAsync`/`RunSenderAsync`, the `Connection` record struct, `SendHelloAsync`, `ConnectAndHandshakeAsync`, the `RunConnectionLoopAsync` supervisor, a rewritten `StartAsync` that dials eagerly then hands off to the supervisor, a `DisposeAsync` that drains `_supervisorTask`, and a rewritten class-level/`IsConnectionFaulted`/`LastSentSeq` doc comments retiring D-22/D-23's stale language.

## Decisions Made
- Merged the plan's two described per-iteration try/catch regions (one around the connect-failure branch, one around the run-failure branch) into a single try/catch/finally per supervisor loop iteration, using one explicit exception catalog. This was necessary to satisfy the acceptance criterion requiring exactly one `catch (IOException)` in the whole file -- two separate catch regions each containing `catch (IOException)` would have produced two matches. The merged design still implements every behavior the plan describes: the eager first connection is reused without re-dialling, every subsequent iteration increments `ReconnectAttempts` before dialling, a failed attempt (whether the failure happened during connect/handshake or during the run) sets the fault flag and logs on the D-29 throttled cadence, and exactly one `ReconnectDelay` wait happens before the next loop iteration.
- `EndOfStreamException` is caught ahead of `IOException` in the supervisor's catch chain because `EndOfStreamException : IOException` -- catching the base type first would make the derived clause unreachable (confirmed as a real `CS0160` compile error during Task 2, see Deviations).
- `ReconnectAttempts` increments strictly inside the "current connection is null" branch (i.e., never for the connection `StartAsync` already established), matching D-32's literal counting rule.

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 1 - Bug] `catch (IOException)` before `catch (EndOfStreamException)` is a compile error, not just a style choice**
- **Found during:** Task 2, first build after implementing `RunConnectionLoopAsync`
- **Issue:** `EndOfStreamException` derives from `IOException`. The plan's exception-catalog description lists `IOException, SocketException, ObjectDisposedException, EndOfStreamException` without specifying catch order; writing them as separate catch clauses in that literal order produces `CS0160: A previous catch clause already catches all exceptions of this or of a super type ('IOException')`, which fails under `-warnaserror`/by itself as a build error.
- **Fix:** Reordered the catch chain to put `catch (EndOfStreamException)` immediately before `catch (IOException)`, with a one-line comment explaining why the order matters. Behavior is unchanged -- both still set `attemptFailed = true`.
- **Files modified:** `src/DistributedCache/Networking/ReplicationSender.cs`
- **Verification:** `dotnet build -warnaserror` exits 0; `dotnet test` reports 53/53 passed.
- **Committed in:** `09f7d7f` (Task 2 commit)

**2. [Rule 1 - Bug] Two acceptance-criteria greps failed on first pass due to doc-comment phrasing echoing forbidden/duplicated literal text**
- **Found during:** Task 2, acceptance-criteria verification pass
- **Issue:** (a) The class-level doc comment's D-22/D-23 rewrite initially retained the literal phrase "a dropped connection stays dropped," which the plan's own acceptance criteria require to return a grep count of `0` (not merely "appended to," per Task 2 point 8's instruction to replace, not retain, that sentence). (b) `ConnectAndHandshakeAsync`'s doc comment initially restated the clamp expression as literal code (`Math.Clamp(reported, 0, _primaryStore.LastAppliedSeq)`), pushing the file's total `Math.Clamp` grep count to `2` against an acceptance criterion requiring exactly `1` (the actual code usage only).
- **Fix:** (a) Reworded the sentence to "with no mechanism to recover a faulted connection" instead of restating the forbidden phrase. (b) Reworded the doc comment to describe the clamp in prose ("clamped into the range `[0, _primaryStore.LastAppliedSeq]`") instead of echoing the exact `Math.Clamp(...)` call expression.
- **Files modified:** `src/DistributedCache/Networking/ReplicationSender.cs` (doc comments only, no behavior change)
- **Verification:** `grep -c "a dropped connection stays dropped"` returns `0`; `grep -c "Math.Clamp"` returns `1`; `dotnet build -warnaserror` exits 0; `dotnet test` reports 53/53 passed.
- **Committed in:** `09f7d7f` (Task 2 commit)

---

**Total deviations:** 2 auto-fixed (2 bugs -- one compile error, one acceptance-criterion-driven doc wording fix)
**Impact on plan:** No scope creep, no behavior change beyond the unavoidable catch-ordering fix (which was always required by C#'s exception-hierarchy rules regardless of how the plan phrased it). Both fixes were necessary to make the file compile and to satisfy the plan's own stated acceptance criteria.

## Issues Encountered
None beyond the deviations documented above.

## User Setup Required
None - no external service configuration required.

## Next Phase Readiness
- Plan 04-03 (reconnect test scenarios) now has a real retry-forever supervisor to exercise: `ActiveClientsSnapshot[0].Close()` (D-31, from plan 04-01) triggers an organic `IOException` on the Primary's next write, and the supervisor will detect it, set `IsConnectionFaulted`, retry on `ReconnectDelay`, re-handshake via `Op.Hello`, and replay from the replica's own clamped `LastAppliedSeq` -- exactly the behavior CONV-01/CONV-03 require.
- **Scope flag for the orchestrator/user:** `src/` is now 1,723 lines (`find src -name "*.cs" -not -path "*/bin/*" -not -path "*/obj/*" | xargs wc -l`), above CLAUDE.md/PROJECT.md's stated ~1,500-line hard ceiling (was 1,432 after Phase 3). The growth is concentrated in `ReplicationSender.cs`'s XML-doc density, which mirrors the repo-wide documentation convention this plan's own task instructions explicitly mandated line-by-line (decision-ID cross-referencing, correctness-argument comments on the per-attempt channel rebuild, etc.) -- trimming it was not in this plan's scope and was not attempted. Flagging for awareness ahead of Phase 6's DESIGN.md pass and the project's own "defensible over padded" calibration goal; no code was deleted to artificially reduce this number.
- No blockers. Full test suite green (53/53), zero test files touched, `KeyValueStore.cs` untouched, only `ReplicationSender.cs` modified across both tasks.

## Self-Check: PASSED

- FOUND: src/DistributedCache/Networking/ReplicationSender.cs
- FOUND commit: ebf3c17 (Task 1)
- FOUND commit: 09f7d7f (Task 2)

---
*Phase: 04-convergence-reconnect*
*Completed: 2026-12-14*
