---
phase: 01-wire-protocol-in-memory-store
verified: 2026-12-13T21:00:00Z
status: passed
score: 9/9 must-haves verified
overrides_applied: 0
---

# Phase 1: Wire Protocol & In-Memory Store Verification Report

**Phase Goal:** The system has a correct wire format and a thread-safe, sequence-stamped store ready to support networked nodes, verified before any socket exists
**Verified:** 2026-12-13T21:00:00Z
**Status:** passed
**Re-verification:** No — initial verification

## Goal Achievement

### Observable Truths

| # | Truth | Status | Evidence |
|---|-------|--------|----------|
| 1 | `dotnet build DistributedCache.sln` succeeds from the repo root | ✓ VERIFIED | `dotnet build DistributedCache.sln -c Debug` → "Build succeeded. 0 Warning(s), 0 Error(s)" (run directly, not taken from SUMMARY) |
| 2 | Three length-prefixed frames written back-to-back decode intact and in order | ✓ VERIFIED | `MessageFramingTests.Read_ThreeFramesWrittenBackToBackBeforeAnyRead_DecodeAsThreeMessagesInOrder` passes; code inspection of `MessageFraming.cs` confirms `ReadExactlyAsync`-based loop, no single-read assumption |
| 3 | Partial/dribbled reads (1 byte, 4096 bytes) still decode correctly | ✓ VERIFIED | `Read_WhenStreamYieldsOneByteAtATime_DecodesEveryFrameIntact` and `WriteThenRead_LargePayloadThroughChunkedReads_RoundTrips` pass against `DribbleStream.cs`, a real partial-read harness (no `Thread.Sleep`/`Task.Delay`) |
| 4 | Negative/oversize length prefix rejected before an allocation of that size occurs | ✓ VERIFIED | `MessageFraming.cs:103-109`: `if (length <= 0 \|\| length > MaxFrameBytes) throw ...` precedes `new byte[length]` on line 109 — source-order confirmed; `Read_LengthPrefixAboveMaxFrameBytes_ThrowsProtocolException` and `Read_NegativeLengthPrefix_ThrowsProtocolException` pass |
| 5 | One `CacheRequest` schema serves both client-facing SET and primary→replica replication — no second schema | ✓ VERIFIED | `grep -c "record [A-Za-z]*Request" src/DistributedCache/Protocol/Messages.cs` → 1; `Messages.cs` has exactly `CacheRequest`/`CacheResponse`, no `ReplicationOp`/`SetRequest`/etc. |
| 6 | Clean EOF before any header byte returns `null`; truncated payload throws `EndOfStreamException` | ✓ VERIFIED | `Read_CleanEndOfStreamBeforeAnyHeaderByte_ReturnsNull` and `Read_TruncatedPayload_ThrowsEndOfStreamException` pass; implementation at `MessageFraming.cs:91-97` probes 1 byte before committing to `ReadExactlyAsync` |
| 7 | Sequence numbers from `ApplyLocal` strictly increase, including under concurrent callers, and `LastAppliedSeq` never advances ahead of an unpublished entry | ✓ VERIFIED (post-fix) | `KeyValueStore.cs:91-97`: `ApplyLocal` now serializes allocation + `Apply()` (publish + advance) under `_applyLocalLock`, closing the race documented in `01-REVIEW.md` CR-01. Commit `b37cfcc` confirmed present in `git log` (`fix(01): serialize seq allocation with publish in ApplyLocal to close visibility race`). Full suite re-run green (29/29) twice in a row, including the 3-row concurrency stress theory. See note below on the literal "no lock statement" wording in the plan's must-haves. |
| 8 | DEL writes a tombstone (key stays present, `Value = null`, new `Seq`); re-applying an already-applied seq is a no-op for SET and DEL alike via one comparison | ✓ VERIFIED | `KeyValueStore.cs:106-120,137-145`: `ApplyReplicated` gates on `seq <= LastAppliedSeq` only, no per-op branching; `Apply()` builds `new CacheEntry(null, seq)` for `Op.Del`. `KeyValueStoreTests.cs` (12 facts) covers tombstone + idempotent re-apply for both op types |
| 9 | A multi-task SET/DEL/GET stress run completes with no exceptions, no lost writes, no torn `(value, seq)` pairs | ✓ VERIFIED | `KeyValueStoreConcurrencyTests.ConcurrentApplyAndRead_UnderParallelLoad_LosesNoWritesAndTearsNoPairs` (3 `[InlineData]` rows, 8 writers × 250 ops, 4 readers) passes; ran twice independently in this verification session, both green |

**Score:** 9/9 truths verified

### Required Artifacts

| Artifact | Expected | Status | Details |
|----------|----------|--------|---------|
| `DistributedCache.sln` | Solution referencing src + tests | ✓ VERIFIED | Present, both projects referenced, builds clean |
| `src/DistributedCache/DistributedCache.csproj` | net8.0, Nullable enabled, zero NuGet packages | ✓ VERIFIED | Confirmed via file read; `PackageReference` count 0 |
| `src/DistributedCache/Protocol/Messages.cs` | `Op`, `ResponseStatus`, `CacheRequest`, `CacheResponse`, `ProtocolJson` | ✓ VERIFIED | All four declarations present as specified; XML docs on dual-purpose `Seq` and null-`Value` convention present |
| `src/DistributedCache/Protocol/MessageFraming.cs` | `WriteMessageAsync`/`ReadMessageAsync`/`MaxFrameBytes`, no `BinaryReader`/`BinaryWriter`/`BitConverter`/`BinaryFormatter` | ✓ VERIFIED | All exports present; grep for forbidden APIs returns 0; constants refactor (quick task) preserved correctness and source-order guard |
| `src/DistributedCache/Storage/KeyValueStore.cs` | `CacheEntry`, `KeyValueStore` with `ApplyLocal`/`ApplyReplicated`/`TryGetEntry`/`LastAppliedSeq` | ✓ VERIFIED | All exports present; post-fix version includes `_applyLocalLock` |
| `tests/DistributedCache.Tests/MessageFramingTests.cs` | 9 framing tests | ✓ VERIFIED | 9 `[Fact]` methods, all pass |
| `tests/DistributedCache.Tests/DribbleStream.cs` | Deterministic partial-read harness | ✓ VERIFIED | Implements `Stream`, caps bytes per read, used by framing tests |
| `tests/DistributedCache.Tests/KeyValueStoreTests.cs` | 12 behavioral facts | ✓ VERIFIED | 12 `[Fact]` methods, all pass |
| `tests/DistributedCache.Tests/KeyValueStoreConcurrencyTests.cs` | 3-row stress theory | ✓ VERIFIED | 1 `[Theory]`, 3 `[InlineData]` rows, all pass, re-run twice green |

### Key Link Verification

| From | To | Via | Status | Details |
|------|-----|-----|--------|---------|
| `MessageFraming.cs` | `System.Buffers.Binary.BinaryPrimitives` | `(Write\|Read)Int32BigEndian` | ✓ WIRED | 2 occurrences confirmed |
| `MessageFraming.cs` | `System.IO.Stream` | `ReadExactlyAsync` loop | ✓ WIRED | 2 occurrences confirmed, used for header remainder and payload |
| `MessageFraming.cs` | `Messages.cs` | `JsonSerializer` + `ProtocolJson.Options` | ✓ WIRED | `SerializeToUtf8Bytes`/`Deserialize` both reference the shared options instance |
| `DistributedCache.Tests.csproj` | `DistributedCache.csproj` | `ProjectReference` | ✓ WIRED | Confirmed in csproj |
| `KeyValueStore.cs` | `ConcurrentDictionary<string, CacheEntry>` | `AddOrUpdate` monotonic-by-seq delegate | ✓ WIRED | Confirmed at `Apply()`, update delegate compares `existing.Seq > newEntry.Seq` |
| `KeyValueStore.cs` | `System.Threading.Interlocked` | `Interlocked.Read`/`CompareExchange`/`Increment` | ✓ WIRED | All three used; `Increment` replaced by `++_seqAllocator` under `_applyLocalLock` in `ApplyLocal` post-fix (still correct — the increment is now protected by the lock instead of by `Interlocked`, which is consistent with the plan's own documented acceptable alternative: "lock + Dictionary is equally correct") |
| `KeyValueStore.cs` | `Protocol.Op` | `using DistributedCache.Protocol;` reused enum | ✓ WIRED | No second `Op`/`Operation` enum declared anywhere in Storage |

### Requirements Coverage

| Requirement | Source Plan | Description | Status | Evidence |
|-------------|------------|-------------|--------|----------|
| PROTO-01 | 01-01-PLAN | Length-prefixed framing tolerant of partial reads/multi-message buffering | ✓ SATISFIED | 9 framing tests pass covering back-to-back, dribbled reads, hostile/zero/negative prefix, clean EOF, truncation |
| PROTO-02 | 01-01-PLAN | One shared message schema for client and inter-node traffic | ✓ SATISFIED | Single `CacheRequest`/`CacheResponse`; grep-confirmed no parallel type |
| STORE-01 | 01-02-PLAN | Concurrent SET/DEL/GET safe, no data races, no lock held across network I/O | ✓ SATISFIED (with note) | 3-row stress test passes twice; the store now contains one narrow `lock` (`_applyLocalLock`) added by the CR-01 fix, but it guards only pure in-memory work (seq allocation + publish), never I/O — satisfies the actual requirement text ("no lock held across network I/O"). See Gaps/Notes below regarding the plan's stricter, now-superseded "no lock statement" wording. |
| STORE-02 | 01-02-PLAN | Every write stamped with primary-assigned, monotonically increasing seq, atomic `(value, seq)` | ✓ SATISFIED | `CacheEntry` struct; seqs strictly increasing and gap-free 1..2000 under stress; entry published before `LastAppliedSeq` advances, now also race-free under the CR-01 fix |

**Orphaned requirements check:** `.planning/REQUIREMENTS.md` traceability table maps exactly PROTO-01, PROTO-02, STORE-01, STORE-02 to Phase 1. Both plans' frontmatter (`01-01-PLAN.md requirements: [PROTO-01, PROTO-02]`, `01-02-PLAN.md requirements: [STORE-01, STORE-02]`) declare exactly these four IDs. No orphans — all four REQUIREMENTS.md Phase-1 IDs are claimed by a plan, and no plan claims an ID not assigned to Phase 1.

### Anti-Patterns Found

| File | Line | Pattern | Severity | Impact |
|------|------|---------|----------|--------|
| — | — | No TODO/FIXME/TBD/HACK/XXX/placeholder markers found in any Phase 1 source or test file | — | Clean |
| `src/DistributedCache/Storage/KeyValueStore.cs` | 63, 91-97 | `lock` statement present (`_applyLocalLock`) | ℹ️ INFO | Deliberate, reviewed deviation from the 01-02-PLAN's literal must-have "No lock statement exists in the store" — added by the CR-01 concurrency-bug fix (commit `b37cfcc`). The lock guards a pure in-memory critical section (seq allocation + publish), never I/O, and `01-REVIEW.md` explicitly documents why this does not violate the actual requirement text (STORE-01: "no lock held across network I/O"). Not a blocker — the roadmap-level requirement is satisfied; only the plan's more specific restatement is now literally outdated. See note below. |
| `tests/DistributedCache.Tests/DistributedCache.Tests.csproj` | 16-17 | `xunit`/`xunit.runner.visualstudio` pinned to 2.5.3 | ℹ️ INFO | Matches 01-REVIEW.md IN-02 (unfixed, intentionally — info severity, no functional impact, tests run fine) |
| `src/DistributedCache/Protocol/Messages.cs` | — | No `[JsonRequired]`/nullable enforcement at JSON boundary | ℹ️ INFO | Matches 01-REVIEW.md WR-01 (unfixed) — a hostile/malformed frame with `Key: null` would currently deserialize and later throw `ArgumentNullException` deep in `ConcurrentDictionary`, not fail predictably at the protocol boundary. Not exercised by any Phase 1 test since Phase 1 has no network boundary yet; flagged for Phase 2 attention, not a Phase 1 blocker. |
| `src/DistributedCache/Protocol/MessageFraming.cs` | 122-124 | `ProtocolException` discards inner `JsonException` on wrap | ℹ️ INFO | Matches 01-REVIEW.md WR-02 (unfixed) — diagnosability nit, no functional impact |

### Behavioral Spot-Checks

| Behavior | Command | Result | Status |
|----------|---------|--------|--------|
| Full solution builds clean | `dotnet build DistributedCache.sln -c Debug` | "Build succeeded. 0 Warning(s), 0 Error(s)" | ✓ PASS |
| Full test suite passes | `dotnet test DistributedCache.sln` | "Passed! - Failed: 0, Passed: 29, Skipped: 0, Total: 29" | ✓ PASS |
| Concurrency stress test is not a single-run fluke | `dotnet test --filter "FullyQualifiedName~KeyValueStoreConcurrencyTests"` run twice | Both runs: "Passed! - Failed: 0, Passed: 3" | ✓ PASS |
| `git status --short` shows no leaked `bin/`/`obj/` | `git status --short` | Only an unrelated untracked PDF (`RavenDB-Assignment-Distributed-Cache-v2.pdf`) — no `bin/`/`obj/` paths | ✓ PASS |

### Probe Execution

Step 7c: SKIPPED (no `scripts/*/tests/probe-*.sh` files found in the repository, and no PLAN/SUMMARY/REVIEW text for this phase references probes, stage markers, or PASS-marker driven verification — `dotnet test` is the actual verification mechanism for this phase, run directly above, not substituted from SUMMARY narration).

### Human Verification Required

None. Phase 1 has no UI, no running service, and no external integration — every must-have is mechanically verifiable via build/test/grep, and all were verified directly against the current codebase (not SUMMARY claims).

### Gaps Summary

No blocking gaps. One note for the record (not a gap, not scored against the phase):

**CR-01 fix changes the literal truth of one plan-level must-have.** The `01-02-PLAN.md` must-haves list stated: *"No lock statement exists in the store, so no lock can ever be held across network I/O in later phases."* After `01-REVIEW.md` found a genuine `LastAppliedSeq`-visibility race in `ApplyLocal` under concurrent callers, the accepted fix (commit `b37cfcc`) introduced one narrow `lock` (`_applyLocalLock`) around seq-allocation + publish in `ApplyLocal`. This is the right fix — it closes a real correctness bug that would have undermined Phase 5's read-your-writes guarantee — but it means the grep-asserted literal wording of that one must-have ("no lock statement exists") is no longer true, even though the underlying roadmap requirement it serves (STORE-01: "no lock held across network I/O") remains fully satisfied, since the lock never wraps any I/O.

This looks intentional — the deviation is a reviewed, justified correctness fix, not an oversight. To formally record acceptance of this deviation from the plan's literal wording:

```yaml
overrides:
  - must_have: "No lock statement exists in the store, so no lock can ever be held across network I/O in later phases"
    reason: "CR-01 code review (01-REVIEW.md) found a real LastAppliedSeq-visibility race in ApplyLocal under concurrent callers; the fix (commit b37cfcc) adds one narrow lock around pure in-memory seq-allocation+publish, never held across network I/O. The underlying requirement (STORE-01) is satisfied; only this plan's stricter literal restatement is superseded."
    accepted_by: "<pending — recommend project owner records acceptance>"
    accepted_at: "<pending>"
```

No action required before proceeding to Phase 2 — this is recorded for audit trail completeness, not as a blocking condition.

---

_Verified: 2026-12-13T21:00:00Z_
_Verifier: Claude (gsd-verifier)_
