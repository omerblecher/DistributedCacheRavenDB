---
phase: 02-node-listeners-primary-writes-local-reads
verified: 2026-12-13T00:00:00Z
status: passed
score: 14/14 must-haves verified
overrides_applied: 0
---

# Phase 2: Node Listeners — Primary Writes & Local Reads Verification Report

**Phase Goal:** A test client can connect to any node over real TCP and get correct, immediate read/write behavior from the Primary, with every node serving reads from its own store
**Verified:** 2026-12-13
**Status:** passed
**Re-verification:** No — initial verification

## Goal Achievement

### Observable Truths

| # | Truth | Status | Evidence |
|---|-------|--------|----------|
| 1 | A TCP client connecting to the Primary's fixed port and sending a framed SET receives an Ok response carrying the sequence number `KeyValueStore.ApplyLocal` assigned | ✓ VERIFIED | `NodeServerTests.Set_OnPrimaryOverRawSocket_AcksOkWithAssignedSeq` connects a raw `TcpClient` to `NodePorts.Primary`, asserts `Seq == 1`, cross-checks `server.Store.TryGetEntry` returns the same seq/value. `NodeServer.Handle` (lines 230-249) applies via `_store.ApplyLocal` and returns the assigned seq. Test run: PASS. |
| 2 | A Replica answers a Set/Del request with `ResponseStatus.NotPrimary` and leaves the connection usable for a following request | ✓ VERIFIED | `ReplicaRejectsWritesTests.SetThenGet_OnReplicaOverOneConnection_ReturnsNotPrimaryThenStillServesTheGet` issues `SetAsync` (asserts `NotPrimary`) then a follow-up `GetAsync` on the **same** client instance (asserts `Ok`). `Del_OnReplica_ReturnsNotPrimary` covers DEL separately. `NodeServer.Handle` line 239-243 implements the routing. Tests: PASS. |
| 3 | A GET request is routed to `KeyValueStore.TryGetEntry` and never reaches `ApplyLocal`/`ApplyReplicated` | ✓ VERIFIED | `NodeServer.Handle` checks `Op.Get` first (line 232), before any role check — source order confirmed by reading. `LocalReadTests.Get_OnPrimaryForUnwrittenKey_ReturnsNotFound` is an explicit regression guard (NotFound, not Error/hang). Test: PASS. |
| 4 | A connection's reader loop dispatches each request without awaiting the previous one, and exactly one task per connection writes bytes to that connection's stream | ✓ VERIFIED | `HandleConnectionAsync` dispatches via discarded `Task.Run(...)` (line 172-200) without awaiting inside the read loop; exactly one `writerTask` (line 131-137) is the sole call site for `WriteMessageAsync` — confirmed via `grep -v '^\s*//' NodeServer.cs \| grep -c WriteMessageAsync` = 1. `PipeliningTests` proves this behaviorally (later request answered first on one connection). Test: PASS. |
| 5 | Per-connection request dispatch is unbounded (D-17); the unbounded response `Channel<CacheResponse>` is the concrete expression of that decision | ✓ VERIFIED | `Channel.CreateUnbounded<CacheResponse>(new UnboundedChannelOptions { SingleReader = true, SingleWriter = false })` at line 128-129 — flags correctly oriented (channel has many writers/handler tasks, one reader/drain task). |
| 6 | All three nodes start in-process on fixed named ports and release those ports on `StopAsync` | ✓ VERIFIED | `Program.cs` constructs 3 `NodeServer`s on `NodePorts.Primary/ReplicaB/ReplicaC`, each with its own `KeyValueStore`. Full `dotnet test` suite run twice back-to-back: 39/39 passed both times, no `AddressInUse` — proves `StopAsync` actually releases fixed ports across 7+ fixed-port test classes. |
| 7 | A test can call SetAsync/DelAsync/GetAsync on a CacheClient and get back the CacheResponse for exactly that call | ✓ VERIFIED | `CacheClient.SetAsync/DelAsync/GetAsync` (lines 56-72) delegate to `SendAsync`, which registers a `TaskCompletionSource` keyed by `RequestId` before sending (line 94, before line 103's write). Used throughout `PrimaryWriteTests`/`LocalReadTests`/etc. |
| 8 | Multiple CacheClient calls can be in flight on one connection and each resolves against its own RequestId, never by arrival position | ✓ VERIFIED | `PipeliningTests.TwoRequestsOnOneConnection_SlowFirst_FastSecondCompletesFirstAndEachMatchesItsOwnRequestId` — "fast" SET completes while "slow" SET (started first) is still incomplete, each response's `Seq` cross-checked against its own key's stamped store entry. Test: PASS. |
| 9 | A SET on the Primary returns Ok with a sequence number, and a following DEL returns Ok with the next sequence number | ✓ VERIFIED | `PrimaryWriteTests.SetThenDel_OnPrimary_AckWithConsecutiveAssignedSeqs` asserts `delResponse.Seq == setResponse.Seq + 1` and cross-checks the tombstone entry in `Primary.Store`. Test: PASS. |
| 10 | A test class can stand up all three nodes on fixed ports and tear them down so the next test class can bind the same ports | ✓ VERIFIED | `NodeClusterFixture` (`IAsyncLifetime`) starts/stops all three nodes per test class; 7 fixed-port test classes run sequentially under the `NodeCluster` collection with `DisableParallelization = true`, confirmed by two full clean test runs (39/39 both times). |
| 11 | A GET on the Primary returns the most recently applied local value with its seq, and a GET for a never-written key returns NotFound | ✓ VERIFIED | `LocalReadTests.Get_OnPrimaryAfterSet_ReturnsLatestLocalValueAndSeq` (asserts second SET's value+seq, not the first) and `Get_OnPrimaryForUnwrittenKey_ReturnsNotFound`. Tests: PASS. |
| 12 | A GET sent directly to a Replica's listener returns a value present only in that Replica's own store, proving the read was served locally and not proxied | ✓ VERIFIED | `ReplicaLocalReadTests.Get_OnReplicaWithPreSeededStore_ReturnsFromOwnStoreNotProxied` seeds `ReplicaB.Store` directly (bypassing network), reads it back over Replica B's listener, and asserts `Primary.Store` does NOT have the key. Second fact proves Replica C returns `NotFound` for a key only on Replica B. Tests: PASS. |
| 13 | A Set or Del sent to a Replica returns NotPrimary and the same connection still answers a following request | ✓ VERIFIED | Same as truth #2 — `ReplicaRejectsWritesTests`, both facts. Tests: PASS. |
| 14 | Two requests pipelined on one connection complete out of arrival order and each caller receives the response matching its own RequestId | ✓ VERIFIED | Same as truth #8 — `PipeliningTests`. Test: PASS. |

**Score:** 14/14 truths verified

### Required Artifacts

| Artifact | Expected | Status | Details |
|----------|----------|--------|---------|
| `src/DistributedCache/Networking/NodePorts.cs` | Fixed named port constants (D-20) | ✓ VERIFIED | `public const int Primary = 15001; ReplicaB = 15002; ReplicaC = 15003;` — exact values, substantive XML-doc. |
| `src/DistributedCache/Networking/NodeServer.cs` | Accept loop, pipelined dispatch, fan-in response channel, Op/role routing, StopAsync | ✓ VERIFIED | 294 lines (min 110). All required behaviors present and wired (see truths 1-6). |
| `src/DistributedCache/Protocol/Messages.cs` | `ResponseStatus.NotPrimary` (D-14) | ✓ VERIFIED | Appended last in enum, preserves ordinal stability, D-14 comment present. |
| `src/DistributedCache/Program.cs` | 3-node in-process bootstrap on fixed ports | ✓ VERIFIED | Constructs 3 `NodeServer`s with 3 separate `KeyValueStore`s, starts all, graceful Ctrl-C shutdown. 32 lines (bootstrap, as intended). |
| `tests/DistributedCache.Tests/NodeClusterCollection.cs` | xUnit collection, `DisableParallelization = true` (D-21) | ✓ VERIFIED | `[CollectionDefinition("NodeCluster", DisableParallelization = true)]` present. |
| `tests/DistributedCache.Tests/NodeServerTests.cs` | Raw-socket proof of Primary SET ack | ✓ VERIFIED | 54 lines (min 25). Substantive test, passes. |
| `src/DistributedCache/Networking/CacheClient.cs` | TcpClient client with reader loop + RequestId correlation (D-18/D-19) | ✓ VERIFIED | 195 lines (min 90). Exports `ConnectAsync/SetAsync/DelAsync/GetAsync/DisposeAsync` — all present. |
| `tests/DistributedCache.Tests/NodeClusterFixture.cs` | Per-test-class 3-node cluster lifecycle | ✓ VERIFIED | 74 lines (min 45). `IAsyncLifetime`, exposes `Primary/ReplicaB/ReplicaC`, tracks/disposes clients. |
| `tests/DistributedCache.Tests/PrimaryWriteTests.cs` | PRIM-01 proof (consecutive seqs) | ✓ VERIFIED | 63 lines (min 30). 2 facts, both pass. |
| `tests/DistributedCache.Tests/LocalReadTests.cs` | PRIM-02 proof on Primary | ✓ VERIFIED | 55 lines (min 30). 2 facts, both pass. |
| `tests/DistributedCache.Tests/ReplicaLocalReadTests.cs` | PRIM-02 proof on Replica | ✓ VERIFIED | 67 lines (min 30). 2 facts, both pass. |
| `tests/DistributedCache.Tests/ReplicaRejectsWritesTests.cs` | D-13/D-14 proof | ✓ VERIFIED | 59 lines (min 25). 2 facts, both pass. |
| `tests/DistributedCache.Tests/PipeliningTests.cs` | D-15/D-16 proof, gated deterministically | ✓ VERIFIED | 88 lines (min 35). 1 fact, passes; no `Task.Delay`/`Thread.Sleep` in real code (only inside doc comments). |

### Key Link Verification

| From | To | Via | Status | Details |
|------|-----|-----|--------|---------|
| `NodeServer.cs` | `MessageFraming.cs` | `ReadMessageAsync<CacheRequest>`/`WriteMessageAsync` | ✓ WIRED | Both calls present, exactly one `WriteMessageAsync` call site (the drain task). |
| `NodeServer.cs` | `KeyValueStore.cs` | `ApplyLocal` for Set/Del on Primary, `TryGetEntry` for Get on any node | ✓ WIRED | Confirmed in `Handle` method, correct branch order (Get first). |
| `Program.cs` | `NodePorts.cs` | three `NodeServer`s constructed with `NodePorts` constants | ✓ WIRED | Confirmed in `Program.cs` lines 6-8. |
| `CacheClient.cs` | `MessageFraming.cs` | `WriteMessageAsync`/`ReadMessageAsync<CacheResponse>` | ✓ WIRED | Confirmed; write serialized under `_sendLock`, read in dedicated reader loop. |
| `CacheClient.cs` | `CacheResponse.RequestId` | `ConcurrentDictionary<long, TaskCompletionSource<CacheResponse>>` | ✓ WIRED | `_pending` dictionary, register-before-send ordering confirmed (line 94 before line 103). |
| `NodeClusterFixture.cs` | `NodeServer.cs` | three `NodeServer` instances started/stopped | ✓ WIRED | Confirmed; `InitializeAsync`/`DisposeAsync` implemented correctly, ordering (clients before servers) matches plan intent. |
| `ReplicaLocalReadTests.cs` | `NodeServer.Store` (ReplicaB) | direct `ApplyLocal` pre-seed bypassing network | ✓ WIRED | Confirmed (switched from `ApplyReplicated` to `ApplyLocal` per documented fixture-sharing fix, functionally equivalent proof). |
| `PipeliningTests.cs` | `NodeServer.BeforeHandle` | test-controlled `TaskCompletionSource` gate | ✓ WIRED | Confirmed; gate releases after fast response already observed incomplete-for-slow. |

### Behavioral Spot-Checks

| Behavior | Command | Result | Status |
|----------|---------|--------|--------|
| Full build with warnings-as-errors | `dotnet build -warnaserror` | 0 warnings, 0 errors | ✓ PASS |
| Full test suite (run 1) | `dotnet test` | 39/39 passed | ✓ PASS |
| Full test suite (run 2, port-release check) | `dotnet test` | 39/39 passed, no AddressInUse | ✓ PASS |
| No real Task.Delay/Thread.Sleep in Phase 2 test files | `grep -v '^\s*///\?' ... \| grep -E 'Task\.Delay\|Thread\.Sleep'` | 0 matches outside doc comments | ✓ PASS |
| Single WriteMessageAsync call site in NodeServer.cs | `grep -v '^\s*//' NodeServer.cs \| grep -c WriteMessageAsync` | 1 | ✓ PASS |

### Requirements Coverage

| Requirement | Source Plan | Description | Status | Evidence |
|-------------|------------|-------------|--------|----------|
| PRIM-01 | 02-01, 02-02 | Primary accepts connections, applies SET/DEL locally, acks with assigned seq immediately, no replica wait | ✓ SATISFIED | `NodeServer.Handle`, `NodeServerTests`, `PrimaryWriteTests` (both facts) |
| PRIM-02 | 02-01, 02-03 | Any node serves GET from its own local store | ✓ SATISFIED | `NodeServer.Handle` (Op.Get branch), `LocalReadTests`, `ReplicaLocalReadTests` |

No orphaned requirements: REQUIREMENTS.md maps exactly PRIM-01 and PRIM-02 to Phase 2, both are declared in plan frontmatter and covered by tests above.

**Note (info, non-blocking):** `REQUIREMENTS.md`'s traceability table still shows `PRIM-01`/`PRIM-02` status as "Pending" rather than updated to reflect Phase 2 completion. This is a documentation bookkeeping lag, not a code gap — all observable behavior is proven. Recommend updating REQUIREMENTS.md status column in a follow-up docs commit.

### Anti-Patterns Found

No debt markers (`TBD`/`FIXME`/`XXX`) or stub patterns (`placeholder`, `not yet implemented`, empty-body handlers) found in any file this phase created or modified.

The phase's own code review (`02-REVIEW.md`, dated same day) found 0 critical issues and 5 warnings + 3 info findings, all classified as latent robustness gaps in cancellation/shutdown edge cases and diagnostics — none exercised by, or blocking, the phase's stated goal/success criteria:

| File | Issue | Severity | Impact on Phase Goal |
|------|-------|----------|----------------------|
| `CacheClient.cs:40-46` | `ConnectAsync` leaks the socket on connect failure (no try/finally around connect) | ⚠️ Warning | None — connect failures are not part of this phase's happy-path scope; no test exercises this path |
| `CacheClient.cs:85-116` | Caller-supplied `ct` passed into the framing write itself could tear a partial frame on cancellation mid-write | ⚠️ Warning | None — no caller currently cancels mid-write; latent correctness risk for future phases |
| `NodeServer.cs:192-199` | Response write-back catches only `ChannelClosedException`, not `OperationCanceledException`, during shutdown | ⚠️ Warning | None — shutdown is best-effort per CLAUDE.md ("do something reasonable and move on"); does not affect read/write correctness while running |
| `NodeServer.cs:141-163,203-218` | `OperationCanceledException` from shutdown not caught in read loop / writer-flush await | ⚠️ Warning | None — same as above, shutdown-only |
| `NodeServer.cs:172-200` | Handler exceptions swallowed with no diagnostic logging | ⚠️ Warning | None — functional correctness unaffected; observability-only |
| `NodeServer.cs:34-36,260-293` | `_activeClients`/`_connectionTasks` grow unboundedly; `_cts` never disposed | ℹ️ Info | None — single-process, short-lived test/assignment scope |
| `CacheClient.cs:173-194` | `DisposeAsync` cancels reader token before closing socket, contradicting its own stated rationale | ℹ️ Info | None — `Close()` still runs immediately after and unblocks the read in practice |
| `Messages.cs:60` | `CacheRequest.Key` non-nullable by type but not enforced at deserialization boundary | ℹ️ Info | None — loopback-only, no adversarial principal per threat model; not part of PRIM-01/PRIM-02 |

These are legitimate, previously-surfaced findings worth addressing before final delivery (Phase 6 hardening/polish), but none prevent Phase 2's stated goal — real TCP connect/read/write correctness — from being true today, and none involve stub/placeholder code.

### Human Verification Required

None. Phase 2 is backend socket/protocol logic with no visual, UX, or external-service surface; every observable truth is asserted by automated tests running over real loopback TCP sockets (not mocks), consistent with the project's TEST-01/TEST-02 philosophy.

### Gaps Summary

No gaps. All 14 derived observable truths (merged from ROADMAP success criteria and all three plans' `must_haves.truths`) are verified against actual running code: `dotnet build -warnaserror` is clean, the full 39-test suite passes twice in a row with no port-reuse flakiness, and every artifact/key-link claimed in the three plan frontmatters exists, is substantive, and is wired exactly as described. The phase's own code review surfaced real but non-blocking robustness gaps (shutdown-path cancellation handling, diagnostics, a connect-failure socket leak) that do not affect the stated Phase 2 goal and are appropriate to track for later hardening rather than block this phase.

---

*Verified: 2026-12-13*
*Verifier: Claude (gsd-verifier)*
