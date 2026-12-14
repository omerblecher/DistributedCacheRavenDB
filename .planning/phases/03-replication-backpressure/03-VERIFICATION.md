---
phase: 03-replication-backpressure
verified: 2026-12-14T00:00:00Z
status: passed
score: 9/9 must-haves verified
overrides_applied: 0
---

# Phase 3: Replication & Backpressure Verification Report

**Phase Goal:** Every write applied on the Primary reaches both Replicas, and a slow or disconnected replica cannot degrade the Primary, the other replica, or local reads
**Verified:** 2026-12-14
**Status:** passed
**Re-verification:** No — initial verification

## Goal Achievement

### Observable Truths

| # | Truth | Status | Evidence |
|---|-------|--------|----------|
| 1 | A SET/DEL applied on the Primary eventually appears in both Replica stores with the Primary-assigned seq (ROADMAP SC1 / REPL-01) | VERIFIED | `ReplicationTests.SetThenDel_OnPrimary_EventuallyAppliesOnBothReplicas` (passes) asserts `entry.Seq == setResponse.Seq` on both replicas, and a tombstone (`Value == null`, key still present) on DEL. Ran green; code path confirmed in `KeyValueStore.ApplyLocal`→`_opLog`→`ReplicationSender` producer/sender→`NodeServer.Handle`'s `Seq>0` branch→`ApplyReplicated`. |
| 2 | Multiple writes flow over one persistent, never-redialled connection per replica | VERIFIED | `ReplicationTests.MultipleWritesOnPrimary_AreDeliveredOverOnePersistentConnectionPerReplica` passes; asserts `IsConnectionFaulted == false` and `LastSentSeq >= lastSeq` after 5 writes. `ReplicationSender.StartAsync` dials once with no loop (confirmed: only one real `ConnectAsync` call site, not inside a loop). |
| 3 | A paused/slow replica's sender never blocks the Primary's client-facing ack path (ROADMAP SC2 / REPL-02) | VERIFIED | `ReplicationBackpressureTests.OneReplicaSenderPaused_PrimaryAckAndOtherReplicaAndLocalReadsAreUnaffected` pauses `SenderToB.BeforeSend`, issues 306 sequential writes, asserts all ack `Ok` with strictly increasing `Seq`. Test passed; architecture confirmed — zero references to `ReplicationSender` inside `NodeServer.cs`/`KeyValueStore.cs` (grep count 0 in both), i.e. the client apply/ack path cannot reach the blocking channel write. |
| 4 | A paused replica does not block delivery to the other, healthy replica | VERIFIED | Same fact asserts `ReplicaC.Store.WaitForAppliedSeqAsync(lastSeq, ...)` completes and `SenderToC.IsConnectionFaulted == false` while B is paused. Passed. |
| 5 | A paused replica does not block local GETs on the Primary or the healthy replica | VERIFIED | Same fact asserts `client.GetAsync("bp-1")` and a GET against `NodePorts.ReplicaC` both return `Ok` with correct value while B is paused. Passed. |
| 6 | A disconnected or fully-backpressured replica's channel stays at its fixed, named capacity and does not grow Primary memory unboundedly (ROADMAP SC3 / REPL-03) | VERIFIED | `ReplicationBackpressureTests.OneReplicaSenderPausedUnderSustainedWrites_ChannelStaysAtNamedCapacity` fills the channel then issues 200 further writes, asserting `ChannelCount == ReplicationSender.ChannelCapacity` throughout and `maxObservedChannelCount <= ChannelCapacity`. Passed. Channel is `Channel.CreateBounded<ReplicatedOp>(256, FullMode.Wait, SingleWriter=true)` — confirmed in source. |
| 7 | Backpressure delays delivery, never loses it — releasing the pause converges the backlogged replica fully | VERIFIED | Both backpressure facts release the gate and assert `WaitForAppliedSeqAsync` completes with first/last burst keys present with correct values on `ReplicaB.Store`. Passed. |
| 8 | A genuinely disconnected replica (listener stopped, not simulated) is handled by the same mechanism as a fully-backpressured one, with no disconnect-specific branch | VERIFIED | `ReplicationDisconnectedReplicaTests.ReplicaListenerStopped_PrimaryKeepsServingAndHealthyReplicaKeepsConverging` stops `ReplicaB`'s real listener, issues 356 writes, asserts Primary keeps acking, `ReplicaC` keeps converging, local reads work, and `IsConnectionFaulted \|\| IsChannelFull` holds (disjunction, no branch-specific assertion). Passed, 5/5 consecutive runs green. |
| 9 | Exactly one producer task per replica is blocked by a stuck replica, not one task per write (bounded task growth, not just bounded channel growth) | VERIFIED | Sustained-write fact asserts `LastSentSeq < lastSeq - ChannelCapacity` after 200 further writes against a full channel — the observable signature of a single parked producer. `ReplicationSender` source: `SingleWriter = true` on the channel, one `Task.Run` per replica for the producer, one for the sender — no per-op task spawn exists anywhere in the type. |

**Score:** 9/9 truths verified

### Required Artifacts

| Artifact | Expected | Status | Details |
|----------|----------|--------|---------|
| `src/DistributedCache/Storage/KeyValueStore.cs` | `ReplicatedOp`, `_opLog`, `_appliedSignal`, `FollowFromAsync`, `WaitForAppliedSeqAsync` | VERIFIED | All present exactly as declared in 03-01-PLAN's interfaces; op-log append precedes `Apply()` call inside the lock (line 142 before line 143); `ApplyReplicated` contains no `_opLog` reference (grep confirmed 0). |
| `src/DistributedCache/Networking/NodeServer.cs` | `Handle` returns `CacheResponse?`, `Seq>0` routes to `ApplyReplicated`, response suppressed | VERIFIED | Confirmed branch order `Op.Get` → `!_isPrimary` → `Seq>0`; `response is not null` guard present; plus a Rule-1 fix (inline synchronous apply for replicated writes on a Replica connection, replacing fire-and-forget `Task.Run`) found and applied during 03-05 to fix an ordering race, verified by 5/5 stable runs. |
| `src/DistributedCache/Networking/ReplicationSender.cs` | Bounded 256-capacity `Wait` channel, producer/sender tasks, `BeforeSend`, D-27 observability, `IAsyncDisposable` | VERIFIED | Exact public surface matches 03-03-PLAN's `<interfaces>` block: `ChannelCapacity`, `ReplicaName`, `LastSentSeq`, `Lag`, `ChannelCount`, `IsChannelFull`, `IsConnectionFaulted`, `BeforeSend`, `StartAsync`, `DisposeAsync`. One `MessageFraming.WriteMessageAsync` call site; one `ConnectAsync` call site, not inside a loop (no reconnect). |
| `src/DistributedCache/Program.cs` | Bootstrap extended with 2 `ReplicationSender`s dialled after listeners, disposed before `StopAsync` | VERIFIED | `senderToB`/`senderToC` both constructed from `primary.Store`; `StartAsync` calls after all three `Start()`; `DisposeAsync` calls precede the three `StopAsync` calls. |
| `tests/DistributedCache.Tests/NodeClusterFixture.cs` | `SenderToB`/`SenderToC` wired identically to `Program.cs` | VERIFIED | Both constructed from `Primary.Store`; started in `InitializeAsync` after all three `Start()` calls; disposed in `DisposeAsync` before client/listener teardown. |
| `tests/DistributedCache.Tests/ReplicationTests.cs` | REPL-01 convergence facts | VERIFIED | 2 real facts (not scaffolds), both passing, zero `Task.Delay`/`Thread.Sleep`. |
| `tests/DistributedCache.Tests/ReplicationBackpressureTests.cs` | REPL-02/REPL-03 facts via `BeforeSend` gate | VERIFIED | 2 real facts, both passing 5/5 consecutive runs, zero literal `256`, zero sleeps. |
| `tests/DistributedCache.Tests/ReplicationDisconnectedReplicaTests.cs` | D-23 disconnected-replica proof, own fixture-isolated class | VERIFIED | 1 real fact, passing 5/5 consecutive runs, no `BeforeSend` used (genuine disconnect). |
| `tests/DistributedCache.Tests/NodeServerTests.cs` | Raw-socket facts proving A1/A2 routing | VERIFIED | 3 new facts (4 total), all passing. |
| `tests/DistributedCache.Tests/KeyValueStoreTests.cs` | Unit facts for `FollowFromAsync`/`WaitForAppliedSeqAsync` | VERIFIED | 5 new facts present and passing. |

### Key Link Verification

| From | To | Via | Status | Details |
|------|-----|-----|--------|---------|
| `KeyValueStore.ApplyLocal` | `_opLog` | append inside `_applyLocalLock`, before `Apply(...)` | WIRED | Confirmed by line order (142 before 143) and by passing ordered-catch-up unit facts in `KeyValueStoreTests.cs`. |
| `ReplicationSender` producer task | `KeyValueStore.FollowFromAsync` | `await foreach` from independent cursor `0` | WIRED | Confirmed in `RunProducerAsync`; proven end-to-end by `ReplicationTests` facts. |
| `ReplicationSender` sender task | `MessageFraming.WriteMessageAsync` | sole socket writer, drains `ReadAllAsync` | WIRED | One call site confirmed by grep; proven by socket-level convergence facts. |
| `Program.cs`/`NodeClusterFixture` | `NodePorts.ReplicaB`/`ReplicaC` | `ReplicationSender.StartAsync` dialling fixed ports once | WIRED | Both wirings mirror each other exactly (constructor args, ordering); confirmed via source read and passing full-suite regression. |
| `NodeServer.Handle` (Replica, `Seq>0`) | `KeyValueStore.ApplyReplicated` | nested inside `!_isPrimary` guard | WIRED | Confirmed branch order and null-return suppression; proven by `NodeServerTests` and `ReplicationTests` facts. |
| Client apply/ack path | `ReplicationSender` channel/socket | (must NOT be wired — isolation requirement) | CORRECTLY UNWIRED | `grep -c "ReplicationSender" src/DistributedCache/Networking/NodeServer.cs src/DistributedCache/Storage/KeyValueStore.cs` returns 0 in both — the apply/ack path has zero reference to the replication subsystem, which is exactly what REPL-02's isolation guarantee requires. |

### Behavioral Spot-Checks

| Behavior | Command | Result | Status |
|----------|---------|--------|--------|
| Full test suite green | `dotnet test` | 52/52 passed, run twice consecutively | PASS |
| Backpressure facts stable | `dotnet test --filter "FullyQualifiedName~ReplicationBackpressureTests"` x3 | 2/2 passed each run | PASS |
| Disconnected-replica fact stable | `dotnet test --filter "FullyQualifiedName~ReplicationDisconnectedReplicaTests"` x5 | 1/1 passed each run | PASS |
| Build clean | `dotnet build` | 0 warnings, 0 errors | PASS |
| No new NuGet packages | `git diff --stat HEAD~20 -- *.csproj` | empty | PASS |
| Client apply/ack path isolation | `grep -c "ReplicationSender" NodeServer.cs/KeyValueStore.cs` | 0/0 | PASS |

### Requirements Coverage

| Requirement | Source Plan | Description | Status | Evidence |
|-------------|------------|-------------|--------|----------|
| REPL-01 | 03-01, 03-02, 03-03, 03-04 | Primary replicates every applied write to both Replicas over persistent TCP streams | SATISFIED | `ReplicationTests.cs` facts pass over real sockets; `ReplicationSender`/`NodeServer` wiring confirmed in source. |
| REPL-02 | 03-03, 03-05 | Per-replica bounded channel with `Wait` backpressure; full channel pauses only that replica, never the client ack path, the other replica, or local reads | SATISFIED | `ReplicationBackpressureTests.OneReplicaSenderPaused...` passes; architectural isolation confirmed (zero cross-references). |
| REPL-03 | 03-02, 03-03, 03-05 | Disconnected/fully-backpressured replica cannot cause unbounded Primary memory growth | SATISFIED | `ReplicationBackpressureTests.OneReplicaSenderPausedUnderSustainedWrites...` and `ReplicationDisconnectedReplicaTests` both pass; channel capped at named constant 256, single producer task per replica confirmed. |

No orphaned requirements — REQUIREMENTS.md maps only REPL-01/02/03 to Phase 3, and all three appear in at least one plan's `requirements:` frontmatter.

### Anti-Patterns Found

None. Scanned all phase-modified files (`KeyValueStore.cs`, `NodeServer.cs`, `ReplicationSender.cs`, `Program.cs`, `NodeClusterFixture.cs`, `ReplicationTests.cs`, `ReplicationBackpressureTests.cs`, `ReplicationDisconnectedReplicaTests.cs`, `NodeServerTests.cs`, `KeyValueStoreTests.cs`, `PrimaryWriteTests.cs`) for `TBD`/`FIXME`/`XXX`/`TODO`/`HACK`/`PLACEHOLDER` — zero matches. No `Task.Delay`/`Thread.Sleep` in any Phase 3 test file. No literal `256` in any Phase 3 test file (capacity referenced only via `ReplicationSender.ChannelCapacity`).

One notable finding, already resolved by the executor and verified here: plan 03-05 surfaced a real concurrency bug in `NodeServer`'s fire-and-forget dispatch of replicated writes on a Replica connection (out-of-order apply under sustained load), and fixed it by applying those writes inline/synchronously. This fix is present in the current source and the regression it targets (flaky convergence under sustained writes) did not reproduce across 5 consecutive runs during this verification.

### Human Verification Required

None. All observable truths for this phase are mechanically verifiable via deterministic socket-level tests (no `Task.Delay`/`Thread.Sleep`, real completion signals throughout), and all were independently re-run during this verification with passing, stable results.

### Gaps Summary

No gaps. All 9 derived observable truths are verified against actual, currently-passing test code and source wiring — not merely against SUMMARY.md claims. The build is clean, the full 52-test suite passes twice consecutively, and the three REPL-0x requirements are each backed by a real socket-level test that was independently executed during this verification (not just trusted from the SUMMARY). The phase goal — "every write applied on the Primary reaches both Replicas, and a slow or disconnected replica cannot degrade the Primary, the other replica, or local reads" — is achieved and demonstrated.

---
*Verified: 2026-12-14*
*Verifier: Claude (gsd-verifier)*
