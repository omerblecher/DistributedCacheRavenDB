---
phase: 05-read-your-writes
verified: 2026-12-14T18:30:00Z
status: passed
score: 9/9 must-haves verified
overrides_applied: 0
---

# Phase 5: Read-Your-Writes Verification Report

**Phase Goal:** A client that writes a key to the Primary and immediately reads it from any node never observes a state older than its own write, even when replication is delayed or a replica is degraded
**Verified:** 2026-12-14T18:30:00Z
**Status:** passed
**Re-verification:** No — initial verification

## Goal Achievement

### Observable Truths

| # | Truth | Status | Evidence |
|---|-------|--------|----------|
| 1 | `CacheClient` tracks a ratcheting last-written seq and auto-attaches it on `GetAsync` with no caller bookkeeping (RYW-01 / Roadmap SC1) | ✓ VERIFIED | `CacheClient.cs:25,59,80-91,130-131` — `_lastWrittenSeq`, `LastWrittenSeq`, `RecordWrittenSeq` forward-only CAS ratchet; `GetAsync` passes `LastWrittenSeq` not `0`. Proven over real TCP by `ReadYourWritesTests.SetThenDelOnPrimary_TokenRatchetsToLatestSeqAndIsAttachedToTheNextGet` and `GetFromAClientThatNeverWrote_CarriesZeroTokenAndIsServedImmediately` (both pass). |
| 2 | A GET whose token exceeds the serving node's `LastAppliedSeq` waits (bounded) rather than answering from a stale store (RYW-02 / Roadmap SC2) | ✓ VERIFIED | `NodeServer.cs:351-368` `HandleAsync` — `Op.Get && Seq>0` awaits `_store.WaitForAppliedSeqAsync` under a linked, `CancelAfter(ReadYourWritesTimeout)`-bounded token. Proven by `ReadYourWritesTests.WriteOnPrimaryThenGetFromLaggingReplica_WaitsThenReturnsTheUpToDateValue` — key proven absent from Replica B two independent ways (store `TryGetEntry`=false, protocol-level `NotFound`), tokened GET then returns `Ok` with the fresh value. |
| 3 | A GET whose token never catches up within the timeout answers `NotCaughtUp`, never hangs/throws/`Error` (RYW-02 / Roadmap SC3) | ✓ VERIFIED | `NodeServer.cs:362-365` — `catch (OperationCanceledException) when (!ct.IsCancellationRequested)` returns `new CacheResponse(ResponseStatus.NotCaughtUp, ...)`. Proven by `ReadYourWritesTests.GetWhoseTokenNeverCatchesUp_ReturnsNotCaughtUpAndLeavesTheConnectionUsable` — asserts `NotCaughtUp`, then a retry on the *same* connection succeeds, proving it is a per-request outcome not a connection fault. |
| 4 | A GET carrying `Seq == 0` never waits at all | ✓ VERIFIED | `NodeServer.cs:353` guards the wait on `request.Seq > 0` explicitly. Proven by `GetFromAClientThatNeverWrote_CarriesZeroTokenAndIsServedImmediately` (observed wire-level `Seq==0`, immediate `NotFound`, no deadlock-guard trip). |
| 5 | With one replica's connection severed (but listener/store alive), the Primary keeps accepting writes and serving its own read-your-writes; the healthy replica keeps converging/serving RYW; the severed replica resumes RYW once it self-reconnects (RYW-03 / Roadmap SC4, shape 1) | ✓ VERIFIED | `ReadYourWritesSeveredReplicaTests.ReplicaSocketSevered_PrimaryAndHealthyReplicaKeepServingReadYourWrites` closes exactly one tracked socket on ReplicaB (`ActiveClientsSnapshot`/`.Close()`), then asserts 5 Primary writes `Ok` with strictly increasing seqs, Primary's own tokened GET `Ok`, ReplicaC's tokened GET `Ok`, and ReplicaB's tokened GET `Ok` after it reconnects — test passes. |
| 6 | With one replica's listener fully stopped, the Primary keeps accepting writes/reads with no exception escaping, and the healthy replica keeps converging/serving RYW (RYW-03 / Roadmap SC4, shape 2) | ✓ VERIFIED | `ReadYourWritesStoppedReplicaTests.ReplicaListenerStopped_PrimaryAndHealthyReplicaKeepServingReadYourWrites` calls `ReplicaB.StopAsync`, then 10 Primary writes all `Ok` with increasing seqs, Primary + ReplicaC tokened GETs `Ok`, fresh connect to ReplicaB throws `SocketException`, `ReplicaB.Store.LastAppliedSeq < lastSeq` — test passes. |
| 7 | No shipped production doc comment still describes Phase 5's RYW wiring as unbuilt | ✓ VERIFIED | `grep -rn "until Phase 5\|exists yet\|Not implemented now" src/` returns zero matches (run directly, not from SUMMARY claim). `KeyValueStore.WaitForAppliedSeqAsync` and `Messages.cs`'s `NotCaughtUp` comments rewritten to state what is now true. |
| 8 | `Handle` stays synchronous; D-15 pipelining, D-16 out-of-order delivery, Op.Hello handling, inline replicated-apply path unchanged | ✓ VERIFIED | `NodeServer.cs:409` `Handle` signature unchanged (`private CacheResponse? Handle(CacheRequest request)`); inline fast path untouched; full regression suite (`PipeliningTests`, `ReplicationReconnectTests`, `ReplicationProtocolFaultTests`, `ReplicaLocalReadTests`, etc.) passes within the 63-test full run. |
| 9 | Zero new types/wire fields/enum members/package references | ✓ VERIFIED | `ResponseStatus` enum order unchanged (`Ok, NotFound, NotCaughtUp, Error, NotPrimary` — `NotCaughtUp` pre-existed from Phase 1/2 as a forward reference). No new `.csproj` references; `dotnet build` shows no new packages. |

**Score:** 9/9 truths verified

### Required Artifacts

| Artifact | Expected | Status | Details |
|----------|----------|--------|---------|
| `src/DistributedCache/Networking/CacheClient.cs` | Ratcheting read-token + auto-attach on GetAsync | ✓ VERIFIED | `_lastWrittenSeq`/`LastWrittenSeq`/`RecordWrittenSeq` present; `SetAsync`/`DelAsync` now async, record acked seq; `GetAsync` passes `LastWrittenSeq`. All acceptance-criteria greps from 05-01-PLAN.md pass (verified directly, not from SUMMARY). |
| `src/DistributedCache/Networking/NodeServer.cs` | `ReadYourWritesTimeout` + async bounded-wait Get path | ✓ VERIFIED | `ReadYourWritesTimeout = TimeSpan.FromMilliseconds(1000)`, `HandleAsync` wrapper, single call site `await HandleAsync(request, ct)` replacing `response = Handle(request);`, inline fast path's bare `Handle(request);` call untouched. All greps pass. |
| `tests/DistributedCache.Tests/ReadYourWritesTests.cs` | RYW-01/RYW-02 behavioral proofs, ≥110 lines, contains `ResponseStatus.NotCaughtUp` | ✓ VERIFIED | 256 lines, 4 facts, all pass (`dotnet test --filter`). Contains `ResponseStatus.NotCaughtUp` (3 occurrences). Zero `Task.Delay`/`Thread.Sleep`/`Stopwatch`/`IsCompleted`. |
| `tests/DistributedCache.Tests/ReadYourWritesSeveredReplicaTests.cs` | RYW-03 severed-connection proof, contains `ActiveClientsSnapshot` | ✓ VERIFIED | 119 lines, 1 fact, passes. `ActiveClientsSnapshot` present (2 occurrences), `StopAsync` absent (0, as required — this fact must not stop any node). |
| `tests/DistributedCache.Tests/ReadYourWritesStoppedReplicaTests.cs` | RYW-03 fully-stopped-replica proof, contains `StopAsync` | ✓ VERIFIED | 102 lines, 1 fact, passes. `StopAsync` present (1 occurrence), `ActiveClientsSnapshot` absent (0, as required — distinct trigger from the severed-replica fact). |

### Key Link Verification

| From | To | Via | Status | Details |
|------|-----|-----|--------|---------|
| `CacheClient.GetAsync` | `CacheRequest.Seq` on `Op.Get` | `SendAsync(Op.Get, key, null, LastWrittenSeq, ct)` | ✓ WIRED | Exact pattern found at `CacheClient.cs:131`; literal-`0` Get call site count is `0`. |
| `NodeServer.HandleAsync` | `KeyValueStore.WaitForAppliedSeqAsync` | Bounded wait via linked CTS cancelled after `ReadYourWritesTimeout` | ✓ WIRED | `NodeServer.cs:355-364`. |
| `NodeServer.HandleConnectionAsync` dispatch task | `HandleAsync` | `await HandleAsync(request, ct)` replacing synchronous `Handle(request)` call | ✓ WIRED | `NodeServer.cs:275`; count of `response = Handle(request);` is `0`. |
| `ReadYourWritesTests.cs` | `ReplicationSender.BeforeSend` | Deterministic replication pause on `SenderToB` (no sleeps) | ✓ WIRED | Confirmed in Facts C/D; `grep -c "Task.Delay\|Thread.Sleep"` is `0`. |
| `ReadYourWritesTests.cs` | `NodeServer.BeforeHandle` | Observing the Seq the node received on Get; gate release on tokened-GET arrival | ✓ WIRED | Facts A-D all use this seam; all 6 tests pass end to end. |
| `ReadYourWritesSeveredReplicaTests.cs` / `...StoppedReplicaTests.cs` | `CacheClient.RecordWrittenSeq` / `GetAsync` | Token carried across connection boundary to healthy/healed replica | ✓ WIRED | Both facts call `RecordWrittenSeq(lastSeq)` before the cross-node GET; both pass. |

### Behavioral Spot-Checks

| Behavior | Command | Result | Status |
|----------|---------|--------|--------|
| ReadYourWrites test suite executes and passes (not just claimed in SUMMARY) | `dotnet test DistributedCache.sln --filter "FullyQualifiedName~ReadYourWrites"` | 6 passed, 0 failed | ✓ PASS |
| Full regression suite passes, run directly by verifier | `dotnet test DistributedCache.sln` (run twice consecutively) | 63 passed, 0 failed, both runs | ✓ PASS |
| Build has zero warnings/errors | `dotnet build DistributedCache.sln` | 0 Warning(s), 0 Error(s) | ✓ PASS |
| No stale "unbuilt" forward references remain in src/ | `grep -rn "until Phase 5\|exists yet\|Not implemented now" src/` | no matches | ✓ PASS |
| `ResponseStatus` enum ordinals unchanged (D-14 stability invariant) | Read `Messages.cs:31-46` | `Ok, NotFound, NotCaughtUp, Error, NotPrimary` — order preserved | ✓ PASS |

### Requirements Coverage

| Requirement | Source Plan | Description | Status | Evidence |
|-------------|------------|-------------|--------|----------|
| RYW-01 | 05-01, 05-02 | Client tracks last-written seq, presents as read token | ✓ SATISFIED | `CacheClient.LastWrittenSeq`/`RecordWrittenSeq`/`GetAsync` auto-attach; proven by Facts A & B. |
| RYW-02 | 05-01, 05-02 | GET with read token waits (bounded) until node catches up, else bounded failure | ✓ SATISFIED | `NodeServer.HandleAsync`/`ReadYourWritesTimeout`; proven by Facts C & D. |
| RYW-03 | 05-03 | Primary/healthy replica continue serving writes/reads when one replica is down/behind | ✓ SATISFIED | `ReadYourWritesSeveredReplicaTests` + `ReadYourWritesStoppedReplicaTests`, both pass. |

**Note (informational, not a phase-5 defect):** `.planning/REQUIREMENTS.md`'s checkbox list and Traceability table still show `RYW-01`/`RYW-02`/`RYW-03` as `[ ]`/"Pending". This is a pre-existing, project-wide documentation-sync gap — the same table also still shows `PROTO-01/02`, `STORE-01/02`, `PRIM-01/02`, and `REPL-01/02/03` as "Pending" despite Phases 1-3 being marked complete in ROADMAP.md, so it predates and is not specific to this phase. Flagged here for whoever owns updating REQUIREMENTS.md (likely folded into Phase 6's DOC-02 pass); not treated as a gap against Phase 5's goal since the code/test evidence for RYW-01/02/03 is unambiguous and independently verified above. No orphaned requirements found: all three IDs mapped to Phase 5 in REQUIREMENTS.md are claimed and covered across the three plans.

### Anti-Patterns Found

| File | Line | Pattern | Severity | Impact |
|------|------|---------|----------|--------|
| `src/DistributedCache/Networking/NodeServer.cs` | 291-299 | Unhandled `OperationCanceledException` on response-channel write during concurrent shutdown (pre-existing path, reachable through Phase 5's `HandleAsync`) | ℹ️ Info (documented in 05-REVIEW.md as WR-01, no critical/blocker) | Shutdown-race-only; does not affect RYW correctness under normal or degraded-but-running operation. Not required to fix for Phase 5 goal achievement. |
| `src/DistributedCache/Networking/CacheClient.cs` | 144-175, 213-253 | Theoretical permanent-hang race between `DisposeAsync` and concurrent `SendAsync` (pre-existing pattern) | ℹ️ Info (documented in 05-REVIEW.md as WR-02) | Same disposition — not a regression introduced by this phase's RYW token-tracking additions, and not exercised by the phase's own test suite's teardown pattern. |
| `.planning/phases/05-read-your-writes/05-PATTERNS.md` | — | Untracked in git (`git status` shows `??`) despite being referenced as required reading by all three PLAN.md files | ℹ️ Info | Planning-artifact process note, not a code defect; does not affect verification of shipped code or test behavior. |

No `TBD`/`FIXME`/`XXX`/`TODO`/`HACK`/`PLACEHOLDER` markers found in any file modified by this phase (`CacheClient.cs`, `NodeServer.cs`, `KeyValueStore.cs`, `Messages.cs`, and all three new test files) — checked directly with grep, not inferred from SUMMARY.

### Human Verification Required

None. All four Roadmap Phase 5 success criteria are proven by deterministic, non-sleep-based xUnit facts over real loopback TCP sockets, independently executed by the verifier (not taken from SUMMARY.md's claims), with the full 63-test regression suite passing twice consecutively with no port leakage or cross-test seam leakage.

### Gaps Summary

No gaps. All 9 derived observable truths (covering ROADMAP Phase 5's 4 stated success criteria plus the plan-level must-haves for RYW-01/02/03) are verified directly against the codebase: the production wiring exists exactly as specified in `CacheClient.cs`/`NodeServer.cs`, the three test files exist and their facts pass when run independently by the verifier, the stale forward-reference comments are swept, build is clean with zero warnings, and the full regression suite is green across two consecutive runs. The two code-review findings (WR-01, WR-02) are pre-existing edge-case patterns in connection/shutdown lifecycle handling that the reviewer explicitly rated as warnings (not critical) and that do not bear on the read-your-writes guarantee this phase's goal is about. The REQUIREMENTS.md traceability staleness is a documentation-process note affecting all prior phases equally, not a Phase-5-specific regression.

---

_Verified: 2026-12-14T18:30:00Z_
_Verifier: Claude (gsd-verifier)_
