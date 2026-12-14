# Phase 6: Stress Testing, Documentation & Delivery - Pattern Map

**Mapped:** 2026-12-14
**Files analyzed:** 4 (1 new test file, 2 new docs, 1 config edit)
**Analogs found:** 1 strong (tests) / 3 no-analog (new docs + config edit, by design)

## File Classification

| New/Modified File | Role | Data Flow | Closest Analog | Match Quality |
|--------------------|------|-----------|-----------------|----------------|
| `tests/DistributedCache.Tests/ConcurrentStressTests.cs` (exact name Claude's discretion) | test | event-driven / CRUD (concurrent) | `tests/DistributedCache.Tests/ReplicationBackpressureTests.cs` + `ReplicationReconnectTests.cs` + `ReadYourWritesStoppedReplicaTests.cs` | exact (role), composite (no single prior test is *concurrent multi-task*, so this is a synthesis of 3 analogs) |
| `DESIGN.md` (repo root, new) | doc | transform (source docs → narrative) | none in repo — content is fully determined by `.planning/PROJECT.md` §Key Decisions + `.planning/REQUIREMENTS.md` §v2 Requirements | no analog (new doc type) |
| `README.md` (repo root, new) | doc | transform | none in repo (no README.md currently exists — confirmed via search) | no analog (new doc type) |
| `.gitignore` (repo root, modify) | config | transform (append one line) | the file itself — append-only edit to existing structure | exact (self-analog, trivial edit) |

## Pattern Assignments

### `tests/DistributedCache.Tests/ConcurrentStressTests.cs` (test, concurrent CRUD)

**Analogs:** `ReplicationBackpressureTests.cs`, `ReplicationReconnectTests.cs`, `ReadYourWritesStoppedReplicaTests.cs`, `NodeClusterFixture.cs`

**Imports pattern** (from `ReplicationBackpressureTests.cs` lines 1-5):
```csharp
using DistributedCache.Networking;
using DistributedCache.Protocol;
using Xunit;

namespace DistributedCache.Tests;
```

**Class/fixture scaffolding pattern** (from `ReplicationBackpressureTests.cs` lines 24-33, identical shape across every socket-integration test class in the suite):
```csharp
[Collection("NodeCluster")]
[Trait("Category", "Integration")]
public class ConcurrentStressTests : IClassFixture<NodeClusterFixture>
{
    private readonly NodeClusterFixture _fixture;

    public ConcurrentStressTests(NodeClusterFixture fixture)
    {
        _fixture = fixture;
    }
}
```
`[Collection("NodeCluster")]` is mandatory (see `NodeClusterCollection.cs`): every test class binding the fixed loopback ports must carry it or xUnit's parallel-by-class execution will collide on `AddressInUse`. `IClassFixture<NodeClusterFixture>` gives a fresh 3-node cluster with empty stores — seq numbers start from a known state for this class.

**Deadlock-guard-only CancellationTokenSource pattern** (used identically in every analog, e.g. `ReplicationReconnectTests.cs` line 68, `ReadYourWritesStoppedReplicaTests.cs` line 48):
```csharp
using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15)); // Deadlock guard only.
```
Scale the duration to the work: `ReplicationReconnectTests` uses 30s because it performs several hundred round-trips plus a reconnect cycle — the new stress test (20-50 concurrent tasks x N iterations) should size its guard similarly generously (e.g. 30-60s), never tightly, since the guard's only job is to fail fast on a genuine deadlock, not to bound real work.

**Connecting clients to specific nodes** (from `ReplicationBackpressureTests.cs` lines 47, 82; `ReadYourWritesStoppedReplicaTests.cs` lines 54, 88):
```csharp
var client = await _fixture.ConnectAsync(NodePorts.Primary);
var replicaCClient = await _fixture.ConnectAsync(NodePorts.ReplicaC);
```
`_fixture.ConnectAsync` (not the static `CacheClient.ConnectAsync`) tracks the client for automatic disposal in `NodeClusterFixture.DisposeAsync` — every test in the suite uses this, and the new stress test's ~20-50 concurrent client connections should too, so the fixture's teardown closes all of them without per-test bookkeeping.

**Named-constant convention for volume/capacity** (from `ReplicationBackpressureTests.cs` line 49, `ReplicationDisconnectedReplicaTests.cs` line 64):
```csharp
const int writeCount = ReplicationSender.ChannelCapacity + 50; // Named constant, never a literal magic capacity.
```
The stress test's task count and per-task iteration count should be `const int` fields at the top of the test method (or class), with an inline comment stating *why* that number (e.g. "~20-50 concurrent tasks — enough to stress the lock/channel paths without flaking on loopback-in-one-process"), mirroring this suite's convention of never using bare magic numbers for scale decisions.

**Concurrent task fan-out pattern** — no existing test in the suite drives genuinely concurrent client tasks (every existing fact is sequential `await` in a `for` loop, e.g. `ReplicationBackpressureTests.cs` lines 53-58). The new stress test is the first to need `Task.WhenAll` over many tasks. Compose from the sequential-loop body pattern above, parallelized:
```csharp
var tasks = new List<Task>();
for (var t = 0; t < taskCount; t++)
{
    var taskIndex = t; // capture
    tasks.Add(Task.Run(async () =>
    {
        var client = await _fixture.ConnectAsync(NodePorts.Primary);
        for (var i = 0; i < iterationsPerTask; i++)
        {
            var response = await client.SetAsync(key, value, cts.Token);
            Assert.Equal(ResponseStatus.Ok, response.Status); // D-44.3: no task throws/faults
        }
    }, cts.Token));
}
await Task.WhenAll(tasks); // D-44.1: completing within the bounded timeout proves no deadlock
```
Note: `_fixture.ConnectAsync` is not documented as thread-safe for concurrent calls from multiple tasks — check `NodeClusterFixture._clients` (a plain `List<CacheClient>`, not thread-safe) before calling it concurrently from many tasks; either connect all clients sequentially before fan-out, or guard the shared list, or have each task use its own `CacheClient.ConnectAsync` (static, untracked) and dispose it itself in a `finally`.

**Convergence/read-your-writes-aware wait pattern** (from `ReplicationBackpressureTests.cs` line 74, `ReplicationReconnectTests.cs` line 125, `ReadYourWritesStoppedReplicaTests.cs` line 87 — reused, never re-implemented):
```csharp
await _fixture.ReplicaB.Store.WaitForAppliedSeqAsync(lastSeq, cts.Token);
await _fixture.ReplicaC.Store.WaitForAppliedSeqAsync(lastSeq, cts.Token);
```
This is the exact mechanism D-44.2 and D-44.4 require — bounded-wait-then-assert, never a polling/sleep loop. For the stress test's per-disjoint-key lost-write check (D-44.2), call this on all 3 nodes' `Store` before reading the entry back; for the shared-key convergence check (D-44.4), call it on all 3 nodes then compare `(value, seq)` tuples read via `TryGetEntry`.

**Per-key exact-value assertion after convergence** (from `ReplicationReconnectTests.cs` lines 130-134):
```csharp
for (var i = 1; i <= outageWriteCount; i++)
{
    Assert.True(_fixture.ReplicaB.Store.TryGetEntry($"gap-{i}", out var entry));
    Assert.Equal($"v-{i}", entry.Value);
}
```
Directly reusable shape for D-44.2's "every disjoint-key write is readable with its exact expected value from every node" — loop over all 3 nodes' stores (Primary, ReplicaB, ReplicaC), not just one.

**Shared-key cross-node convergence assertion** (new composition — no existing test asserts 3-way `(value, seq)` equality on a single key; closest precedent is `ReplicationReconnectTests.cs` lines 142-143's 2-way `LastAppliedSeq` equality):
```csharp
Assert.True(_fixture.Primary.Store.TryGetEntry(sharedKey, out var onPrimary));
Assert.True(_fixture.ReplicaB.Store.TryGetEntry(sharedKey, out var onB));
Assert.True(_fixture.ReplicaC.Store.TryGetEntry(sharedKey, out var onC));
Assert.Equal(onPrimary.Value, onB.Value);
Assert.Equal(onPrimary.Seq, onB.Seq);
Assert.Equal(onPrimary.Value, onC.Value);
Assert.Equal(onPrimary.Seq, onC.Seq);
```
This directly exercises D-44.4 ("all 3 nodes' views of the shared keys eventually converge to the same `(value, seq)`") — wait for `WaitForAppliedSeqAsync(lastSeq, ...)` on both replicas first, same as above.

**"No task throws/faults" assertion style (D-44.3)** — existing tests prove "no exception escapes" implicitly by the `await` completing and the response `Status` being `Ok` (e.g. `ReadYourWritesStoppedReplicaTests.cs` lines 65-69, comment: "The awaits above completing at all... is D-39's 'no exception escapes' invariant"). For a `Task.WhenAll` over many tasks, be explicit: `Task.WhenAll` surfaces the *first* faulted task's exception by default — if the stress test needs every task's fault reported (not just the first), use `Task.WhenAll(tasks).ContinueWith(...)` or collect `tasks.Select(t => t.Exception)` after `WhenAll` with `ContinueWith(TaskContinuationOptions.OnlyOnFaulted)`, or simply let `Task.WhenAll` throw an `AggregateException`/single exception on the first fault — acceptable since a single uncaught fault already proves D-44.3's assertion false regardless of how many tasks also failed.

**GET mixed across nodes** (combine `ReplicationBackpressureTests.cs` lines 78-85's pattern of GET-from-Primary and GET-from-a-Replica in the same fact):
```csharp
var primaryGet = await client.GetAsync(key, cts.Token);
Assert.Equal(ResponseStatus.Ok, primaryGet.Status);

var replicaClient = await _fixture.ConnectAsync(NodePorts.ReplicaC);
var replicaGet = await replicaClient.GetAsync(key, cts.Token);
Assert.Equal(ResponseStatus.Ok, replicaGet.Status);
```
Per D-44.2/CONTEXT.md, reads should mix Primary and both Replicas; for a replica read to reliably reflect a very recent write rather than racing it, either rely on `GetAsync`'s automatic read-your-writes token (`CacheClient.LastWrittenSeq` from the same connection that wrote) or call `WaitForAppliedSeqAsync` before reading via a different connection — do not add a sleep.

**Write-only-on-Primary enforcement (per D-43)**: every `SetAsync`/`DelAsync` call in the new test must target `_fixture.ConnectAsync(NodePorts.Primary)` — never `NodePorts.ReplicaB`/`ReplicaC`. Precedent for what happens if you get this wrong exists in `ReplicaRejectsWritesTests.cs` (not read in full here, but its name and D-13 references elsewhere in this codebase confirm writes against a Replica return `NotPrimary`, not success) — the stress test must not attempt this path at all, per CONTEXT.md D-43.

**Cleanup/`finally` pattern for any installed test seam** (if the stress test chooses to use `BeforeSend`/`BeforeHandle` for a deliberate slowdown per D-47's option — not required by D-43/D-44, but available): from `ReplicationBackpressureTests.cs` lines 112-118 and `ReadYourWritesTests.cs` lines 193-198, every fact that installs a seam resets it in a `finally` so a failing assertion never leaves it installed for a sibling fact:
```csharp
try
{
    _fixture.SenderToB.BeforeSend = _ => releaseGate.Task;
    // ... test body ...
}
finally
{
    releaseGate.TrySetResult();
    _fixture.SenderToB.BeforeSend = null;
}
```

---

### `DESIGN.md` (doc, new — no code analog)

**No analog found.** Content is fully determined by locked decisions rather than discovered from code. Source material and exact mapping:

- **GUAR-01 "what a client can/cannot rely on" sentences (D-50)** — one sentence each, sourced from `.planning/PROJECT.md` §Key Decisions (rows 4-5) and the corresponding `CONTEXT.md` D-numbers named in `06-CONTEXT.md`'s canonical_refs:
  - Read-your-writes mechanism: `CacheClient.LastWrittenSeq` (ratcheting token, D-34) + `NodeServer.ReadYourWritesTimeout` (bounded wait, ~1000ms per `src/DistributedCache/Networking/NodeServer.cs` line 70, D-37/D-38) + `ResponseStatus.NotCaughtUp` (D-40).
  - Backpressure full-mode policy: `ReplicationSender.ChannelCapacity = 256` (line 52) with `BoundedChannelOptions`/`Wait` mode (D-24).
  - Degraded-replica handling: retry-forever reconnect via `ReplicationSender.ReconnectDelay` (line 62) and `IsConnectionFaulted` (D-28/D-33).
  - Replay-log retention: `KeyValueStore`'s `_opLog` (no pruning, D-26/CONV-03).
- **"What was deliberately left out" (D-46)** — pull verbatim, one line each, from `.planning/REQUIREMENTS.md` §v2 Requirements (lines 59-91): `REPL-V2-01`, `TOPO-V2-01`, `TOPO-V2-02`, `DUR-V2-01`, `SEC-V2-01`, `CACHE-V2-01`, `CACHE-V2-02`, `PROTO-V2-01`, `OBS-V2-01`.
- **"Awkward testing scenarios" (D-47)** — cite `ReplicationSender.BeforeSend` (src/DistributedCache/Networking/ReplicationSender.cs line 196) and `NodeServer.BeforeHandle` (src/DistributedCache/Networking/NodeServer.cs line 86) as the deterministic seams that replaced real network delay; cite the disconnected-vs-backpressured equivalence documented in `ReplicationDisconnectedReplicaTests.cs`'s class summary (lines 8-19) as the "unobservable by design" point.
- **"What I'd change with more time" (D-48/D-49)** — exactly 2 items: the line-budget note (src/ is 1,938 lines vs. the ~1,500 ceiling stated in `.planning/PROJECT.md` line 72's Key Decisions row and `CLAUDE.md` §Constraints) and `REPL-V2-01` (already defined above).
- **Test section (D-42)** — name these 5 facts explicitly:
  1. `PrimaryWriteTests.Set_OnPrimary_AcksFromLocalApplyThenReplicasEventuallyConverge` (or `SetThenDel_OnPrimary_AckWithConsecutiveAssignedSeqs`) — happy path.
  2. `ReplicationReconnectTests.ReplicaSocketSeveredThenManyWrites_SenderReconnectsAndReplicaCatchesUpWithNoGaps` — reconnect + convergence + re-delivery.
  3. `ReadYourWritesTests.WriteOnPrimaryThenGetFromLaggingReplica_WaitsThenReturnsTheUpToDateValue` — read-your-writes under injected delay.
  4. `ReadYourWritesStoppedReplicaTests.ReplicaListenerStopped_PrimaryAndHealthyReplicaKeepServingReadYourWrites` (or the severed-replica equivalent) — degraded-replica correctness.
  5. The new stress test (this phase).

### `README.md` (doc, new — no analog; none currently exists in repo root)

**No analog found** (confirmed: no `README.md` anywhere in the repo via file search). Per D-52, content is two parts:
1. One short orienting paragraph: "3-node primary/replica cache over raw TCP" — reuse `.planning/PROJECT.md`'s "What This Is" section (line 5) near-verbatim, condensed.
2. Build/test steps: `git clone` → `dotnet build` → `dotnet test`, stating the .NET 8 SDK prerequisite. The solution file `DistributedCache.sln` at repo root and the two projects (`src/DistributedCache/DistributedCache.csproj`, `tests/DistributedCache.Tests/DistributedCache.Tests.csproj`) confirm standard `dotnet build`/`dotnet test` from repo root will work with no special flags.

Does not duplicate DESIGN.md content beyond that one paragraph (D-52).

### `.gitignore` (config, modify)

**Analog: the file itself.** Current file (`C:\code\DistributedCacheRavenDB\.gitignore`, 485 lines, standard VS/.NET `dotnet new gitignore` template) has no existing entry for PDF files or for this specific filename. Per D-51, append a new entry (anywhere after the templated content, e.g. at end of file or in a small new "# Project-specific" section) for:
```
RavenDB-Assignment-Distributed-Cache-v2.pdf
```
This is an append-only edit — do not reorder or remove any existing lines in the templated section.

## Shared Patterns

### No-sleep / deterministic-wait discipline
**Source:** Every existing integration test class (`ReplicationBackpressureTests.cs`, `ReplicationDisconnectedReplicaTests.cs`, `ReplicationReconnectTests.cs`, `ReadYourWritesTests.cs`, `ReadYourWritesStoppedReplicaTests.cs`) states this explicitly in its class summary.
**Apply to:** The new stress test, unconditionally (CLAUDE.md "What NOT to Use", D-44.1).
```csharp
using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30)); // Deadlock guard only — never the primary sync mechanism.
await _fixture.ReplicaB.Store.WaitForAppliedSeqAsync(lastSeq, cts.Token); // Real completion signal.
```

### `[Collection("NodeCluster")]` + `IClassFixture<NodeClusterFixture>`
**Source:** `tests/DistributedCache.Tests/NodeClusterCollection.cs`, `NodeClusterFixture.cs`.
**Apply to:** The new stress test class — no new fixture/infrastructure needed per CONTEXT.md's canonical_refs.

### Named constants for all scale/timing decisions
**Source:** `ReplicationSender.ChannelCapacity` (= 256), `ReplicationSender.ReconnectDelay`, `NodeServer.ReadYourWritesTimeout`, and every test's `const int writeCount = ...` pattern.
**Apply to:** The stress test's task count, iteration count, and timeout — declare as named `const` fields with a one-line rationale comment, never bare literals.

### Status-based (not exception-based) expected-negative outcomes
**Source:** `ResponseStatus.NotFound`/`NotPrimary`/`NotCaughtUp`, asserted via `Assert.Equal(ResponseStatus.X, response.Status)` throughout the suite.
**Apply to:** D-44.3's "no task throws/faults" assertion is specifically about *unexpected* exceptions escaping a task — an `Ok`-vs-other-status check on every response is the existing idiom for confirming no unexpected failure occurred, reused as the per-operation assertion inside each concurrent task.

## No Analog Found

| File | Role | Data Flow | Reason |
|------|------|-----------|--------|
| `DESIGN.md` | doc | transform | No prior DESIGN.md in repo; content is derived from `.planning/PROJECT.md` and `.planning/REQUIREMENTS.md` (see Pattern Assignments above), not from code structure. |
| `README.md` | doc | transform | No README.md exists anywhere in the repo currently (confirmed by search); this is a greenfield doc. |
| Concurrent multi-task fan-out shape in the stress test | test (sub-pattern) | event-driven | No existing test drives genuinely parallel `CacheClient` tasks — every existing fact is a sequential `for`+`await` loop. The fan-out (`Task.WhenAll`) is synthesized from the sequential loop body pattern, not copied from an existing concurrent test. |

## Metadata

**Analog search scope:** `tests/DistributedCache.Tests/*.cs` (18 files), `src/DistributedCache/Networking/*.cs`, `src/DistributedCache/Storage/KeyValueStore.cs`, repo root (`.gitignore`, absence of `README.md`/`DESIGN.md`), `.planning/PROJECT.md`, `.planning/REQUIREMENTS.md`.
**Files scanned:** 9 read in full/targeted (NodeClusterFixture.cs, NodeClusterCollection.cs, ReplicationBackpressureTests.cs, ReplicationDisconnectedReplicaTests.cs, ReadYourWritesTests.cs, PrimaryWriteTests.cs, ReadYourWritesStoppedReplicaTests.cs, ReplicationReconnectTests.cs, CacheClient.cs, KeyValueStore.cs) + 2 grepped for signatures (ReplicationSender.cs, NodeServer.cs) + 2 planning docs read in full (PROJECT.md, REQUIREMENTS.md) + repo-wide file listing + .gitignore read in full.
**Pattern extraction date:** 2026-12-14
