---
phase: 06-stress-testing-documentation-delivery
reviewed: 2026-12-14T00:00:00Z
depth: standard
files_reviewed: 4
files_reviewed_list:
  - .gitignore
  - DESIGN.md
  - README.md
  - tests/DistributedCache.Tests/ConcurrentStressTests.cs
findings:
  critical: 0
  warning: 3
  info: 1
  total: 4
status: issues_found
---

# Phase 6: Code Review Report

**Reviewed:** 2026-12-14T00:00:00Z
**Depth:** standard
**Files Reviewed:** 4
**Status:** issues_found

## Summary

Reviewed `.gitignore`, `DESIGN.md`, `README.md`, and `ConcurrentStressTests.cs` at standard depth. To verify DESIGN.md's and README's factual claims rather than take them at face value, I cross-checked every concrete claim against the actual source tree: the `1,904`-line `src/` count, the `62`-fact/`20`-file test suite count, the `1000ms`/`256`/`250ms` constants, the `15001-15003` ports, the `BeforeHandle`/`BeforeSend` test seams, the `.sln` project wiring, and the test project's package list. All of these checked out as accurate — the documentation is unusually well-maintained and does not contain factual drift from the code it describes. `.gitignore` is a stock `dotnet new gitignore` plus one defensible project-specific entry (the assignment PDF) and has no gaps (`.env` is ignored, no secret-bearing file types are un-ignored).

Given that accuracy, the findings below are not "the docs lie about the code" — they are a hard constraint violation that DESIGN.md itself discloses but does not resolve, an avoidable production-code exposure that DESIGN.md frames as unavoidable, a real documentation gap in README (no instructions for running the actual 3-node system), and one minor clarity issue in the stress test's cancellation wiring. No critical/blocker findings: nothing here is a security vulnerability, crash, or data-loss risk in these four files.

## Warnings

### WR-01: `src/` exceeds CLAUDE.md's stated hard ceiling by ~27%, unresolved

**File:** `DESIGN.md:53`
**Issue:** CLAUDE.md states a "hard ceiling ~1,500" lines for `src/`, explicitly calling out that exceeding it "signals over-build." DESIGN.md self-reports `src/` at "1,904 lines against a stated ~400-600 target and ~1,500 ceiling" — I independently verified this via `git ls-files 'src/*.cs' | xargs wc -l`, which returns exactly 1904. The doc discloses the overrun honestly but ships it as-is; "what I'd change with more time" is not the same as fixing a stated hard constraint before delivery. For a graded take-home where the assignment brief and CLAUDE.md both treat this ceiling as load-bearing for scope calibration, this is a real compliance gap, not just a style note.
**Fix:** Either trim `src/` back under 1,500 lines before submission (the doc itself identifies the reconnect/replay supervisor and the test-seam/observability surface as the main growth areas — e.g. the `BeforeHandle`/`BeforeSend`/`ActiveClientsSnapshot` seams and related XML-doc bulk could move out of the shipped type, see WR-02), or explicitly flag in the submission email/cover note that the ceiling was knowingly exceeded and why, so the reviewer isn't the one who discovers the gap.

### WR-02: Public, permanently-settable test-interception seams on production types — the "accepted cost" had an available mitigation

**File:** `DESIGN.md:49`
**Issue:** DESIGN.md frames `ReplicationSender.BeforeSend` and `NodeServer.BeforeHandle` as "a cost I accepted" for deterministic backpressure testing. I checked the actual declarations (`NodeServer.cs:86`, `ReplicationSender.cs:196`): both are `public` settable `Func<...>?` properties with no access restriction, justified in-code as "Public, not internal: this assembly has no `InternalsVisibleTo` for the test project." That justification describes the chosen design, not a constraint — `InternalsVisibleTo` plus `internal` is a one-line `AssemblyInfo`/csproj change that would have closed this gap entirely while preserving the exact same test seam. As shipped, any caller in any process that references `DistributedCache.dll` can install an arbitrary async delegate that runs before every dispatched request (`BeforeHandle`) or every replication send (`BeforeSend`) — on a production type, with no build-time separation between "test scaffolding" and "shipped API." The single-process/loopback-only deployment model keeps the practical blast radius low here, but the doc's framing ("a cost I accepted," implying no cheaper alternative existed) overstates the unavoidability of the tradeoff.
**Fix:** Mark `BeforeHandle`, `BeforeSend`, and `ActiveClientsSnapshot` `internal`, and add `[assembly: InternalsVisibleTo("DistributedCache.Tests")]` to `src/DistributedCache/DistributedCache.csproj` (or an `AssemblyInfo.cs`). This removes the public surface while keeping every existing test unchanged, and also trims a few lines toward WR-01.

### WR-03: README has no instructions for running the actual 3-node system

**File:** `README.md:37-53`
**Issue:** README documents `dotnet build` and `dotnet test` but never mentions that `src/DistributedCache` is itself a runnable console entry point (`Program.cs` starts all three nodes, logs their ports, and waits on Ctrl+C). A reviewer who wants to see the live system run — the actual deliverable, not just its test suite — has no documented path to do so. Worse, because the wire protocol is a custom length-prefixed binary format (per DESIGN.md's "What NOT to Use" conventions — no newline framing), there is no `telnet`/`nc`-based manual testing path either; the only way to talk to a running instance is to write a TCP client against the framing in `Protocol/MessageFraming.cs`, and the README doesn't say so.
**Fix:** Add a "Run the cluster" section, e.g.:
```bash
dotnet run --project src/DistributedCache/DistributedCache.csproj
```
and a sentence noting that the protocol is a custom binary length-prefixed format with no shipped CLI client, so manual verification is via the test suite's `CacheClient` (or a small ad-hoc client against `Protocol/MessageFraming.cs`) rather than `telnet`/`nc`.

## Info

### IN-01: `Task.Run(..., cts.Token)` cancellation wiring is decorative and could mislead a maintainer

**File:** `tests/DistributedCache.Tests/ConcurrentStressTests.cs:86`, `:125`
**Issue:** `Task.Run(async () => { ... }, cts.Token)` passes the deadlock-guard token as `Task.Run`'s own cancellation parameter. That parameter only prevents the delegate from starting if cancellation is already requested before the task is scheduled — once the delegate body is running (which it will be almost immediately here), this token has no effect on it; the task will not stop just because `cts` is cancelled later. The file's header comment (lines 19-24) states "the only real synchronization primitives used are awaiting the actual client calls... [CancellationTokenSource] is a deadlock guard only" — true, but that guarantee comes entirely from `cts.Token` being passed into the individual `SetAsync`/`GetAsync`/`DelAsync` calls inside the loop (lines 95, 100, 108, 118, 121), not from the outer `Task.Run` token. As written, a future reader could reasonably assume the `Task.Run` token is load-bearing for the deadlock guard and remove one of the inner per-call tokens as "redundant," silently weakening the actual guard.
**Fix:** Either drop the second argument from `Task.Run` (it adds no real protection here) or add a one-line comment at the `Task.Run` call site clarifying that this token only guards against the task never starting, and that the real deadlock guard is the `cts.Token` passed into each awaited call inside the loop.

---

_Reviewed: 2026-12-14T00:00:00Z_
_Reviewer: Claude (gsd-code-reviewer)_
_Depth: standard_
