---
phase: 01-wire-protocol-in-memory-store
plan: 01
subsystem: protocol
tags: [dotnet8, xunit, system.text.json, binaryprimitives, tcp-framing]

# Dependency graph
requires: []
provides:
  - "Buildable solution: DistributedCache.sln referencing src/DistributedCache and tests/DistributedCache.Tests"
  - "DistributedCache.Protocol.CacheRequest/CacheResponse - the one shared message schema (PROTO-02)"
  - "DistributedCache.Protocol.MessageFraming.WriteMessageAsync/ReadMessageAsync - length-prefixed framing over any Stream (PROTO-01)"
  - "DistributedCache.Protocol.ProtocolJson.Options - shared JsonSerializerOptions for all wire traffic"
  - "tests/DistributedCache.Tests/DribbleStream.cs - deterministic partial-read test harness, reusable by later phases"
affects: [02-node-listeners-local-apply, 03-replication, 04-convergence-reconnect, 05-read-your-writes, 06-tests-design-docs]

# Tech tracking
tech-stack:
  added: []
  patterns:
    - "Length-prefixed framing: [4-byte big-endian Int32 payload length][UTF-8 JSON payload], length excludes the 4 header bytes"
    - "Single shared message schema (CacheRequest) for both client-facing requests and primary-to-replica replication ops"
    - "Clean-EOF-returns-null vs truncated-frame-throws-EndOfStreamException convention for stream readers"
    - "DribbleStream-style deterministic partial-read harness instead of Task.Delay/Thread.Sleep timing tricks in tests"

key-files:
  created:
    - .gitignore
    - DistributedCache.sln
    - src/DistributedCache/DistributedCache.csproj
    - src/DistributedCache/Program.cs
    - src/DistributedCache/Protocol/Messages.cs
    - src/DistributedCache/Protocol/MessageFraming.cs
    - tests/DistributedCache.Tests/DistributedCache.Tests.csproj
    - tests/DistributedCache.Tests/ProtocolMessageTests.cs
    - tests/DistributedCache.Tests/MessageFramingTests.cs
    - tests/DistributedCache.Tests/DribbleStream.cs
  modified: []

key-decisions:
  - "MaxFrameBytes = 4 MiB (4 * 1024 * 1024) - largest plausible single cache value in this assignment is orders of magnitude smaller, so this fails fast on a corrupt/hostile length prefix without ever rejecting legitimate traffic. Enforced before the payload byte[] allocation (D-07)."
  - "CacheRequest field order/names: (Op Op, string Key, string? Value, long Seq, long RequestId) - Phase 2's connection handler and Phase 5's CacheClient build directly against this shape."
  - "CacheResponse field order/names: (ResponseStatus Status, string? Value, long Seq, long RequestId)."
  - "Clean EOF before any header byte returns null from ReadMessageAsync; a truncated header or payload throws EndOfStreamException - Phase 2's connection loop depends on this distinction to treat null as 'peer closed cleanly' vs an error."
  - "ArrayPool<byte> buffer pooling was considered and deliberately skipped - not worth the complexity at this message volume (PITFALLS.md Performance Traps); noted here for DESIGN.md in Phase 6."
  - "No global.json pinning the SDK version - avoids breaking dotnet build on a reviewer's machine with a newer SDK (DELIV-01)."

patterns-established:
  - "Pattern 1 (ARCHITECTURE.md): length-prefixed framing over a shared Protocol module - WriteMessageAsync/ReadMessageAsync are the only encode/decode path for every later phase's sockets."
  - "One request schema, no parallel replication-message type - grep-asserted in Task 2's acceptance criteria and re-verified in this plan's final verification."

requirements-completed: [PROTO-01, PROTO-02]

# Metrics
duration: ~10min
completed: 2026-12-13
---

# Phase 1 Plan 1: Wire Protocol Foundation Summary

**Length-prefixed JSON framing (4-byte big-endian prefix + System.Text.Json payload) over a single shared CacheRequest/CacheResponse schema, proven correct under partial reads, coalesced frames, and hostile length prefixes with 14 passing xUnit tests.**

## Performance

- **Duration:** ~10 min
- **Started:** 2026-12-13T14:05:00Z (approx, first task commit)
- **Completed:** 2026-12-13T14:08:28Z
- **Tasks:** 3 completed
- **Files modified:** 10 created, 0 modified

## Accomplishments
- Greenfield solution scaffolded: `DistributedCache.sln` referencing `src/DistributedCache` (net8.0 console app) and `tests/DistributedCache.Tests` (net8.0 xUnit v2.9.x), both with `Nullable` and `ImplicitUsings` enabled, zero NuGet packages in the src project
- One shared message schema (`CacheRequest`/`CacheResponse`) proven to carry both client-facing writes and primary-to-replica replication ops through the same type (PROTO-02), with dual-purpose `Seq` (D-02) and null-`Value` convention (D-03) documented in XML doc comments
- Length-prefixed framing codec (`MessageFraming.WriteMessageAsync`/`ReadMessageAsync`) that survives three frames written back-to-back, a 1-byte-at-a-time stream, a 256 KB payload across many reads, negative/zero/oversize length prefixes, a clean EOF, and a truncated payload (PROTO-01)
- `MaxFrameBytes` (4 MiB) guard verified by source order to run before the payload buffer allocation (D-07) - not just test-covered but structurally enforced
- Full test suite green: 14 tests (5 schema + 9 framing), 0 failures

## Task Commits

Each task was committed atomically; Tasks 2 and 3 followed the TDD RED -> GREEN cycle:

1. **Task 1: Scaffold the solution, src project, and test project** - `84550d5` (feat)
2. **Task 2a: Add failing schema round-trip tests (RED)** - `372aaec` (test)
2. **Task 2b: Implement CacheRequest/CacheResponse schema (GREEN)** - `39d9cd5` (feat)
3. **Task 3a: Add failing framing tests + DribbleStream harness (RED)** - `654539c` (test)
3. **Task 3b: Implement MessageFraming (GREEN)** - `86235c5` (feat)

_No refactor commits were needed - GREEN implementations were clean on first pass._

## Files Created/Modified
- `.gitignore` - standard `dotnet new gitignore` output (bin/, obj/)
- `DistributedCache.sln` - solution referencing both projects
- `src/DistributedCache/DistributedCache.csproj` - net8.0 console app, Nullable enable, RootNamespace DistributedCache, zero NuGet packages
- `src/DistributedCache/Program.cs` - one-line placeholder noting node bootstrap arrives in Phase 2
- `src/DistributedCache/Protocol/Messages.cs` - `Op`, `ResponseStatus`, `CacheRequest`, `CacheResponse` records and `ProtocolJson.Options`
- `src/DistributedCache/Protocol/MessageFraming.cs` - `ProtocolException`, `MessageFraming.WriteMessageAsync`/`ReadMessageAsync`, `MaxFrameBytes`
- `tests/DistributedCache.Tests/DistributedCache.Tests.csproj` - net8.0 xUnit project, RootNamespace DistributedCache.Tests, references src project
- `tests/DistributedCache.Tests/ProtocolMessageTests.cs` - 5 schema round-trip tests
- `tests/DistributedCache.Tests/MessageFramingTests.cs` - 9 framing tests
- `tests/DistributedCache.Tests/DribbleStream.cs` - deterministic partial-read `Stream` harness

## Decisions Made
- `MaxFrameBytes = 4 MiB` - see key-decisions above; this value and its justification are recorded here for DESIGN.md in Phase 6
- Clean-EOF-returns-null vs truncated-frame-throws convention adopted exactly as specified in the plan's `<action>` for `ReadMessageAsync` - implemented by reading the first header byte with a plain `ReadAsync` before committing to `ReadExactlyAsync` for the rest
- `ArrayPool<byte>` buffer pooling considered and explicitly skipped (not worth the complexity at this message volume) - noted for DESIGN.md
- No deviations from the locked D-01 through D-07 decisions in `01-CONTEXT.md` - all implemented exactly as specified

## Deviations from Plan

None - plan executed exactly as written. All `must_haves.truths`, `artifacts`, and `key_links` were satisfied without needing to add, change, or skip any planned behavior.

## TDD Gate Compliance

Both TDD tasks followed the full RED -> GREEN cycle with gate commits present in git log:
- Task 2: `test(01-01): add failing schema round-trip tests...` (`372aaec`, RED - confirmed failing via compile error, `Protocol` namespace did not exist) followed by `feat(01-01): implement shared CacheRequest/CacheResponse message schema...` (`39d9cd5`, GREEN - 5/5 passed)
- Task 3: `test(01-01): add failing framing tests and DribbleStream...` (`654539c`, RED - confirmed failing via compile error, `MessageFraming` did not exist) followed by `feat(01-01): implement length-prefixed message framing...` (`86235c5`, GREEN - 9/9 passed)

No REFACTOR commits were needed for either task.

## Issues Encountered

None. The worktree's `git merge-base` against the expected phase-plan commit initially diverged (worktree HEAD predated the phase plan commits); corrected via `git reset --hard` to the expected base commit per the mandatory `<worktree_branch_check>` step before any plan work began. No other issues.

## User Setup Required

None - no external service configuration required. `dotnet build`/`dotnet test` run with no additional setup beyond the .NET 8 SDK already present in the environment (verified: `dotnet --version` reports 8.0.423).

## Next Phase Readiness

- Phase 2 (Node Listeners & Local Apply) can build directly on `MessageFraming.WriteMessageAsync`/`ReadMessageAsync` and the `CacheRequest`/`CacheResponse` shapes without any changes - both are explicitly designed to be the target interface for TCP socket handlers.
- The clean-EOF-returns-null convention from `ReadMessageAsync` is ready for Phase 2's connection accept loop to treat as "peer closed."
- No blockers. Plan `01-02` (the Store) is independent of this plan's code (per its own threat model note that unbounded key/memory growth is dispositioned there, not here) and can proceed without depending on anything added in this plan beyond the repo/solution layout.

## Self-Check: PASSED

All 10 created files verified present on disk; all 5 task commit hashes (84550d5, 372aaec, 39d9cd5, 654539c, 86235c5) verified present in git log.

---
*Phase: 01-wire-protocol-in-memory-store*
*Completed: 2026-12-13*
