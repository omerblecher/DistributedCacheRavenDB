# Phase 3: Replication & Backpressure - Pattern Map

**Mapped:** 2026-12-13
**Files analyzed:** 8 (1 modified storage file, 1 new service file, 1 modified networking file, 1 modified bootstrap file, 2 new test files, 1 modified test-infra file, 1 existing test file to re-verify unchanged)
**Analogs found:** 8 / 8 (greenfield op-log/producer-sender plumbing has no exact same-shape analog yet, so for `ReplicationSender.cs` the closest matches are this repo's own `CacheClient.cs` connect pattern and `NodeServer.HandleConnectionAsync`'s fan-in channel, exactly as RESEARCH.md Pattern 1/2/3 already worked out)

## File Classification

| New/Modified File | Role | Data Flow | Closest Analog | Match Quality |
|-------------------|------|-----------|-----------------|---------------|
| `src/DistributedCache/Storage/KeyValueStore.cs` (modified) | model/store | CRUD + event-driven (op-log append + broadcast signal) | itself — `ApplyLocal`'s existing `_applyLocalLock` critical section | exact (additive to an already-read, already-locked critical section in the same file) |
| `src/DistributedCache/Networking/ReplicationSender.cs` (new) | service (background producer/consumer pair) | streaming / event-driven, request-response (one-way) | `src/DistributedCache/Networking/CacheClient.cs` (connect pattern) + `src/DistributedCache/Networking/NodeServer.cs`'s `HandleConnectionAsync` (single-writer-per-socket fan-in channel) | role-match — no prior "one-way streaming sender" exists; this is the direct architectural descendant of both files' patterns |
| `src/DistributedCache/Networking/NodeServer.cs` (modified `Handle`/`HandleConnectionAsync`) | controller | request-response (now partially fire-and-forget: some requests produce no response) | itself — existing `Handle(CacheRequest)` op/role branching (lines 230-249) and existing dispatch-task response write (lines 172-200) | exact (same file, same method, additive branch) |
| `src/DistributedCache/Program.cs` (modified) | config/bootstrap | event-driven (process startup) | itself — Phase 2's current bootstrap | exact (file being extended in place) |
| `tests/DistributedCache.Tests/ReplicationTests.cs` (new) | test (integration, socket-based) | request-response / convergence | `tests/DistributedCache.Tests/PrimaryWriteTests.cs` | role-match — same fixture, same Arrange/Act/Assert shape, same `[Collection("NodeCluster")]` convention |
| `tests/DistributedCache.Tests/ReplicationBackpressureTests.cs` (new) | test (integration, deterministic concurrency proof) | event-driven / backpressure | `tests/DistributedCache.Tests/KeyValueStoreConcurrencyTests.cs` (no-sleep discipline) + `tests/DistributedCache.Tests/NodeServerTests.cs`'s `BeforeHandle` deterministic-gate precedent | role-match — this is the first "fill a bounded channel and observe backpressure" test in the repo; closest shape is the existing deterministic-gate convention |
| `tests/DistributedCache.Tests/NodeClusterFixture.cs` (modified) | test (fixture/harness) | request-response (test setup/teardown) | itself — current `InitializeAsync`/`DisposeAsync` | exact (same file, extended to also own two `ReplicationSender`s on the Primary) |
| `tests/DistributedCache.Tests/ReplicaRejectsWritesTests.cs` (read, verify-unchanged) | test (integration) | request-response | itself | exact — confirm Phase 3's `Seq > 0` routing change does not regress this; `CacheClient` always sends `Seq == 0` for Set/Del (see `CacheClient.cs:56-57,63-64`), so no edit needed here, only re-run |

## Pattern Assignments

### `src/DistributedCache/Storage/KeyValueStore.cs` (model/store, CRUD + event-driven)

**Analog:** itself — `ApplyLocal`'s existing critical section (`src/DistributedCache/Storage/KeyValueStore.cs:80-97`)

**Existing critical section to extend (copy its discipline, do not restructure it):**
```csharp
// src/DistributedCache/Storage/KeyValueStore.cs:91-96
lock (_applyLocalLock)
{
    var seq = ++_seqAllocator;
    Apply(op, key, value, seq);
    return seq;
}
```

**Apply as (D-26 — add the op-log append and broadcast signal inside this exact lock, nothing else changes):**
```csharp
lock (_applyLocalLock)
{
    var seq = ++_seqAllocator;
    Apply(op, key, value, seq);
    _opLog[seq] = new ReplicatedOp(op, key, value, seq);            // D-26 append -- pure in-memory
    var old = Interlocked.Exchange(
        ref _opAvailable, new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously));
    old.TrySetResult(true);                                          // wake every follower
    return seq;
}
```

**Existing `Interlocked`-based atomic-read discipline to mirror for the new field (`LastAppliedSeq`'s pattern, lines 67-72):**
```csharp
// src/DistributedCache/Storage/KeyValueStore.cs:72
public long LastAppliedSeq => Interlocked.Read(ref _lastAppliedSeq);
```
Apply the same "no plain field read" discipline to anything new that's read across threads outside the lock (the `_opAvailable` field itself is read via a direct volatile/field snapshot per RESEARCH.md Pattern 1 — follow RESEARCH.md's exact snapshot-before-recheck ordering, Pitfall 2 in 03-RESEARCH.md, to avoid the lost-wakeup race).

**XML-doc density to copy** — every existing public member in this file carries a `<summary>` citing a `D-NN` decision and explaining *why*, e.g.:
```csharp
// src/DistributedCache/Storage/KeyValueStore.cs:55-63
/// <summary>
/// Guards <see cref="ApplyLocal"/>'s "allocate the next seq, then publish it" sequence as
/// one atomic unit. ... The critical section is pure in-memory work
/// (no I/O, no network, no awaits), so this lock is never held across a socket write.
/// </summary>
private readonly object _applyLocalLock = new();
```
New members (`_opLog`, `_opAvailable`, `ReplicatedOp`, `FollowFromAsync`) must carry the same density, citing D-26 and cross-referencing RESEARCH.md's Pitfall 3 (never let this lock touch anything async/blocking).

**Pitfall to avoid (do not copy the wrong structure):** do NOT use a `List<ReplicatedOp>` for the op log — this file's own existing `_entries` field (line 53) is already a `ConcurrentDictionary`, establishing the project's standing choice for "one writer under a lock, many lock-free concurrent readers." Use `ConcurrentDictionary<long, ReplicatedOp>` keyed by seq to match.

---

### `src/DistributedCache/Networking/ReplicationSender.cs` (service, streaming/event-driven — NEW FILE)

**No same-role analog exists** — build per RESEARCH.md Pattern 2 (03-RESEARCH.md lines 189-236), which is fully worked out and cites this repo's own files. Two closest real analogs to copy mechanical pieces from:

**Connect pattern — copy from `CacheClient.ConnectAsync` (`src/DistributedCache/Networking/CacheClient.cs:40-46`):**
```csharp
public static async Task<CacheClient> ConnectAsync(int port, CancellationToken ct = default)
{
    var tcpClient = new TcpClient();
    await tcpClient.ConnectAsync(IPAddress.Loopback, port, ct).ConfigureAwait(false);
    tcpClient.NoDelay = true;
    return new CacheClient(tcpClient);
}
```
Apply identically for each replica's outgoing connection in `Program.cs`'s bootstrap — same `IPAddress.Loopback`, same `NoDelay = true` reasoning (loopback request/response traffic, avoid Nagle buffering).

**Single-writer-per-socket fan-in discipline — copy the *shape* (not the exact unbounded channel) from `NodeServer.HandleConnectionAsync` (`src/DistributedCache/Networking/NodeServer.cs:128-137`):**
```csharp
// src/DistributedCache/Networking/NodeServer.cs:128-137 -- shape to mirror, bounded instead of unbounded
var responses = Channel.CreateUnbounded<CacheResponse>(
    new UnboundedChannelOptions { SingleReader = true, SingleWriter = false });

var writerTask = Task.Run(async () =>
{
    await foreach (var response in responses.Reader.ReadAllAsync(ct).ConfigureAwait(false))
    {
        await MessageFraming.WriteMessageAsync(stream, response, ct).ConfigureAwait(false);
    }
}, ct);
```
For `ReplicationSender`, invert the bound/mode per D-24/D-25 (capacity 256, `FullMode = BoundedChannelFullMode.Wait`, `SingleWriter = true` since exactly one producer task per replica):
```csharp
// Per RESEARCH.md Pattern 2, 03-RESEARCH.md:199-205
private readonly Channel<ReplicatedOp> _channel = Channel.CreateBounded<ReplicatedOp>(
    new BoundedChannelOptions(256)
    {
        FullMode = BoundedChannelFullMode.Wait,   // D-24
        SingleReader = true,
        SingleWriter = true                        // D-25
    });
```

**Framing call — identical pattern, reused verbatim (same as every other networking file in this repo):**
```csharp
// Source: src/DistributedCache/Protocol/MessageFraming.cs:61
await MessageFraming.WriteMessageAsync(outgoingStream, request, ct).ConfigureAwait(false);
```
Build the outgoing `CacheRequest` with `Seq = op.Seq` (the Primary-assigned seq, carried per D-02's dual-purpose field) and `RequestId: 0` (no correlation needed — Phase 3 sends no acks, per A2).

**Error handling / exit-on-failure (D-23) — copy the project's existing socket-closure-not-cancellation discipline, applied to the sender's own catch block (no exact prior analog for "exit permanently on IOException," but `NodeServer.HandleConnectionAsync`'s read-loop catch clauses at lines 148-163 establish the project's catalog of expected-and-swallowed exception types):**
```csharp
// src/DistributedCache/Networking/NodeServer.cs:148-163 -- catalog of exceptions to mirror
catch (EndOfStreamException) { break; }
catch (IOException) { break; }
catch (ObjectDisposedException) { break; }
catch (ProtocolException) { break; }
```
Apply the same catalog in the sender task's drain loop, per D-23: catching any of these means "this connection failed, exit the task permanently, do not resume draining" — never a retry/reconnect loop (that's Phase 4).

**D-27 observability — no prior analog (new surface); copy RESEARCH.md Pattern 3 verbatim (03-RESEARCH.md lines 244-247):**
```csharp
// Source: https://learn.microsoft.com/en-us/dotnet/api/system.threading.channels.channelreader-1.count
var depth = reader.CanCount ? reader.Count : -1; // -1 sentinel if counting unsupported
public bool IsChannelFull => _channel.Reader.CanCount && _channel.Reader.Count >= 256;
public long Lag(KeyValueStore primaryStore) => primaryStore.LastAppliedSeq - Interlocked.Read(ref _lastSentSeq);
```

**Test-only deterministic seam (`BeforeSend`) — copy `NodeServer.BeforeHandle`'s exact shape (`src/DistributedCache/Networking/NodeServer.cs:58-65`):**
```csharp
// src/DistributedCache/Networking/NodeServer.cs:58-65
/// <summary>
/// Test-only deterministic seam (RESEARCH.md Pitfall 5 / Assumption A1): when set, awaited at
/// the top of each dispatched request's handler task, before routing. ... Default <c>null</c>
/// -- production/bootstrap paths never set this.
/// </summary>
public Func<CacheRequest, CancellationToken, Task>? BeforeHandle { get; set; }
```
Apply as `public Func<CancellationToken, Task>? BeforeSend { get; set; }` awaited at the top of the sender task's drain loop body, per RESEARCH.md Pitfall 5 — this is the mechanism `ReplicationBackpressureTests.cs` uses to pause a sender deterministically without `Task.Delay`.

---

### `src/DistributedCache/Networking/NodeServer.cs` (modified — controller, request-response)

**Analog:** itself — existing `Handle` (lines 230-249) and existing dispatch-task response write (lines 172-200)

**Existing method to extend — copy the existing Op.Get-first / role-check-second structure exactly, inserting only the new `Seq > 0` branch:**
```csharp
// src/DistributedCache/Networking/NodeServer.cs:230-249 (current)
private CacheResponse Handle(CacheRequest request)
{
    if (request.Op == Op.Get) { /* unchanged */ }

    if (!_isPrimary)
    {
        // D-13/D-14: reject, keep the connection open, same RequestId.
        return new CacheResponse(ResponseStatus.NotPrimary, null, 0, request.RequestId);
    }

    var seq = _store.ApplyLocal(request.Op, request.Key, request.Value);
    return new CacheResponse(ResponseStatus.Ok, request.Value, seq, request.RequestId);
}
```

**Apply as (per RESEARCH.md Code Examples, 03-RESEARCH.md lines 300-328 — A1's `Seq > 0` routing; method becomes `CacheResponse?`):**
```csharp
private CacheResponse? Handle(CacheRequest request)
{
    if (request.Op == Op.Get) { /* unchanged */ }

    if (!_isPrimary)
    {
        if (request.Seq > 0)
        {
            // Replicated write from the Primary (D-02's dual-purpose Seq) -- apply idempotently,
            // no response needed (Pitfall 4): the Primary's sender task never reads this socket.
            _store.ApplyReplicated(request.Op, request.Key, request.Value, request.Seq);
            return null;
        }

        return new CacheResponse(ResponseStatus.NotPrimary, null, 0, request.RequestId); // D-13/D-14, unchanged
    }

    var seq = _store.ApplyLocal(request.Op, request.Key, request.Value);
    return new CacheResponse(ResponseStatus.Ok, request.Value, seq, request.RequestId);
}
```

**Caller site to update — the existing dispatch task's response write (`src/DistributedCache/Networking/NodeServer.cs:172-200`), skip the write when `Handle` returns null:**
```csharp
// src/DistributedCache/Networking/NodeServer.cs:172-200 (current — response is always non-null)
_ = Task.Run(async () =>
{
    CacheResponse response;
    try
    {
        if (BeforeHandle is not null) { await BeforeHandle(request, ct).ConfigureAwait(false); }
        response = Handle(request);
    }
    catch (Exception)
    {
        response = new CacheResponse(ResponseStatus.Error, null, 0, request.RequestId);
    }

    try { await responses.Writer.WriteAsync(response, ct).ConfigureAwait(false); }
    catch (ChannelClosedException) { }
}, ct);
```
Apply as: change the local variable to `CacheResponse? response`, and guard the write — `if (response is not null) { await responses.Writer.WriteAsync(response, ct)... }` — else skip entirely (Pitfall 4: never enqueue a response nobody reads).

---

### `src/DistributedCache/Program.cs` (modified — config/bootstrap)

**Analog:** itself (Phase 2's current 32-line bootstrap, `src/DistributedCache/Program.cs:1-32`)

**Current state to extend (unchanged lines 1-16 stay as-is):**
```csharp
// src/DistributedCache/Program.cs:1-16
var primary = new NodeServer(isPrimary: true, new KeyValueStore(), NodePorts.Primary);
var replicaB = new NodeServer(isPrimary: false, new KeyValueStore(), NodePorts.ReplicaB);
var replicaC = new NodeServer(isPrimary: false, new KeyValueStore(), NodePorts.ReplicaC);

primary.Start();
replicaB.Start();
replicaC.Start();
```

**Shape to add after `Start()` calls (per RESEARCH.md Code Examples, 03-RESEARCH.md lines 333-346, mirroring `CacheClient.ConnectAsync`'s connect/`NoDelay` pattern):**
```csharp
// Primary only -- Replicas never create a ReplicationSender in Phase 3 (no reconnect loop, D-22)
var senderB = new ReplicationSender();
var senderC = new ReplicationSender();

var tcpB = new TcpClient();
await tcpB.ConnectAsync(IPAddress.Loopback, NodePorts.ReplicaB);
tcpB.NoDelay = true; // same reasoning as CacheClient.ConnectAsync

_ = Task.Run(() => senderB.RunProducerAsync(primary.Store, cts.Token));
_ = Task.Run(() => senderB.RunSenderAsync(tcpB.GetStream(), cts.Token));
// ... mirrored for ReplicaC
```
**Note (RESEARCH.md Open Question 2, keep `NodeServer` unchanged in shape):** `Program.cs` owns the two `ReplicationSender` instances directly, passing `primary.Store` into each — `NodeServer` itself gets no new constructor params or fields for this (matches how `CacheClient` is already a free-standing collaborator, not something `NodeServer` constructs internally).

---

### `tests/DistributedCache.Tests/ReplicationTests.cs` (new — integration, convergence)

**Analog:** `tests/DistributedCache.Tests/PrimaryWriteTests.cs` (`src/.../PrimaryWriteTests.cs:1-63`)

**Fixture/class shape to copy verbatim:**
```csharp
// tests/DistributedCache.Tests/PrimaryWriteTests.cs:13-22
[Collection("NodeCluster")]
[Trait("Category", "Integration")]
public class PrimaryWriteTests : IClassFixture<NodeClusterFixture>
{
    private readonly NodeClusterFixture _fixture;

    public PrimaryWriteTests(NodeClusterFixture fixture)
    {
        _fixture = fixture;
    }
}
```

**Arrange/Act/Assert shape to copy, extended to assert convergence on both replicas' own stores (REPL-01):**
```csharp
// Modeled on tests/DistributedCache.Tests/PrimaryWriteTests.cs:46-62 and
// tests/DistributedCache.Tests/ReplicaRejectsWritesTests.cs:40 (direct store inspection)
[Fact]
public async Task SetThenDel_OnPrimary_EventuallyAppliesOnBothReplicas()
{
    var client = await _fixture.ConnectAsync(NodePorts.Primary);
    var setResponse = await client.SetAsync("gamma", "three");

    // No sleep: poll/await via a real completion signal (e.g. a WaitAsync loop against
    // ReplicationSender.Lag or the replica's own LastAppliedSeq) per CLAUDE.md's ban on
    // Task.Delay-based test synchronization -- see ReplicationBackpressureTests pattern for
    // the deterministic-gate convention to reuse instead of sleeping here.

    Assert.True(_fixture.ReplicaB.Store.TryGetEntry("gamma", out var entryB));
    Assert.Equal("three", entryB.Value);
    Assert.True(_fixture.ReplicaC.Store.TryGetEntry("gamma", out var entryC));
    Assert.Equal("three", entryC.Value);
}
```
Naming convention to copy (from 02-PATTERNS.md, still in force): `MethodOrScenario_Condition_ExpectedResult`.

---

### `tests/DistributedCache.Tests/ReplicationBackpressureTests.cs` (new — integration, deterministic backpressure proof)

**Analog:** `tests/DistributedCache.Tests/KeyValueStoreConcurrencyTests.cs` (no-sleep discipline, `src/.../KeyValueStoreConcurrencyTests.cs:1-13,61-63`) + `tests/DistributedCache.Tests/NodeServerTests.cs`'s deterministic-gate precedent (uses `BeforeHandle`-style hook, mirrored here via `ReplicationSender.BeforeSend`)

**No-sleep header comment convention to copy:**
```csharp
// tests/DistributedCache.Tests/KeyValueStoreConcurrencyTests.cs:8-11
/// <summary>
/// Repeated multi-task stress proof for <see cref="KeyValueStore"/> (STORE-01). Deterministic:
/// no Thread.Sleep/Task.Delay anywhere -- the CancellationTokenSource is a completion signal
/// from Task.WhenAll(writers), not a timing-based wait (CLAUDE.md "What NOT to Use").
/// </summary>
```

**Deterministic completion-signal pattern to copy (`Task.WhenAll` as the sync primitive, not a sleep):**
```csharp
// tests/DistributedCache.Tests/KeyValueStoreConcurrencyTests.cs:61-63
await Task.WhenAll(writers);
cts.Cancel();
await Task.WhenAll(readers);
```
**Apply as the REPL-02/REPL-03 proof shape** (per RESEARCH.md Pitfall 5, 03-RESEARCH.md lines 292-296): set `replicationSender.BeforeSend = _ => uncompletedTcs.Task;` to pause one replica's sender deterministically, fill its channel with real writes (via the Primary's `client.SetAsync` calls — real traffic, not synthetic injection) until `IsChannelFull` is observed, assert the Primary's own ack latency and the *other* replica's delivery are unaffected (REPL-02), then `uncompletedTcs.TrySetResult()` to release the paused sender and assert catch-up and that the channel never exceeded capacity 256 (REPL-03) via `IsChannelFull`/`Count`, never memory profiling.

---

### `tests/DistributedCache.Tests/NodeClusterFixture.cs` (modified — test fixture)

**Analog:** itself — current `InitializeAsync`/`DisposeAsync` (`tests/DistributedCache.Tests/NodeClusterFixture.cs:35-73`)

**Current lifecycle to extend:**
```csharp
// tests/DistributedCache.Tests/NodeClusterFixture.cs:29-41
public NodeServer Primary { get; } = new(isPrimary: true, new KeyValueStore(), NodePorts.Primary);
public NodeServer ReplicaB { get; } = new(isPrimary: false, new KeyValueStore(), NodePorts.ReplicaB);
public NodeServer ReplicaC { get; } = new(isPrimary: false, new KeyValueStore(), NodePorts.ReplicaC);

public Task InitializeAsync()
{
    Primary.Start();
    ReplicaB.Start();
    ReplicaC.Start();
    return Task.CompletedTask;
}
```

**Apply as:** add two `ReplicationSender` properties (`SenderToB`, `SenderToC`), open the two outgoing `TcpClient` connections and start the producer/sender tasks inside `InitializeAsync` (mirroring `Program.cs`'s bootstrap wiring exactly, per RESEARCH.md Wave 0 Gaps note — this is the one piece flagged as needing a small fixture extension so tests can reach `IsChannelFull`/`Lag` without duplicating `Program.cs`'s wiring by hand in every test file). Extend `DisposeAsync` (`tests/DistributedCache.Tests/NodeClusterFixture.cs:62-73`) to also cancel/await those two tasks and close the two `TcpClient`s before stopping the three `NodeServer`s, preserving the existing ordering comment ("clients first, then listeners... otherwise sequential test classes intermittently fail with `AddressInUse`").

---

## Shared Patterns

### MessageFraming calls (every networking file, including the new `ReplicationSender`)
**Source:** `src/DistributedCache/Protocol/MessageFraming.cs:61,82`
**Apply to:** `ReplicationSender.cs`'s sender task — identical call, no new framing logic:
```csharp
await MessageFraming.WriteMessageAsync(stream, message, ct).ConfigureAwait(false);
```

### Op-before-role branching discipline (unchanged invariant, now with a third branch)
**Source:** `src/DistributedCache/Networking/NodeServer.cs:232-249` (current `Handle`)
**Apply to:** the modified `Handle` — `Op.Get` is still checked first, exactly as before; the new `Seq > 0` check is nested *inside* the existing `!_isPrimary` branch, never ahead of it or replacing it.

### Single-writer-per-socket (NetworkStream concurrency rule)
**Source:** CLAUDE.md "What NOT to Use" table + `src/DistributedCache/Networking/NodeServer.cs:128-137` (existing fan-in channel) + `src/DistributedCache/Networking/CacheClient.cs:100-108` (`_sendLock`-guarded write)
**Apply to:** `ReplicationSender.cs` — exactly one sender task is ever allowed to call `WriteMessageAsync` on a given replica's outgoing stream (D-25 is this same rule applied to the producer side of the channel, not the socket).

### Socket-closure-not-cancellation teardown
**Source:** `src/DistributedCache/Networking/NodeServer.cs:251-259` (`StopAsync` doc comment) + `src/DistributedCache/Networking/CacheClient.cs:165-172` (`DisposeAsync` doc comment)
**Apply to:** `ReplicationSender`'s teardown and `NodeClusterFixture.DisposeAsync`'s extension — close the `TcpClient`, don't rely on `CancellationToken` to unblock a pending socket read/write (RESEARCH.md Pitfall 2 / `dotnet/runtime#107209`).

### `_applyLocalLock` purity (never hold a lock across anything that could block)
**Source:** `src/DistributedCache/Storage/KeyValueStore.cs:55-63` (doc comment) + RESEARCH.md Pitfall 3 (03-RESEARCH.md lines 280-284)
**Apply to:** the D-26 op-log append — keep it exactly as fast/synchronous as the existing `Apply(...)` call; no `await`, no I/O, no calls into `ReplicationSender`/`Channel<T>`/`Stream` from inside this lock.

### XML-doc density and decision-ID cross-referencing
**Source:** every existing file in this repo (`Messages.cs`, `MessageFraming.cs`, `KeyValueStore.cs`, `NodeServer.cs`, `CacheClient.cs`)
**Apply to:** all new/modified Phase 3 files — cite `D-22` through `D-27` as appropriate (e.g. the op-log append cites `D-26`, the channel capacity/mode cites `D-24`, the single-producer rule cites `D-25`, the observability surface cites `D-27`).

### Deterministic test synchronization (no Task.Delay/Thread.Sleep)
**Source:** `tests/DistributedCache.Tests/KeyValueStoreConcurrencyTests.cs:1-13` + `tests/DistributedCache.Tests/NodeServerTests.cs:14-17` (deadlock-guard-only `CancellationTokenSource` usage)
**Apply to:** `ReplicationTests.cs` and `ReplicationBackpressureTests.cs` — use the `BeforeSend` injectable hook (new, mirrors `NodeServer.BeforeHandle`) as the one sanctioned "simulate slow" mechanism; any `Task.Delay`/`Thread.Sleep` outside a `CancellationTokenSource` deadlock-guard constructor argument should be rejected in review.

## No Analog Found

| File | Role | Data Flow | Reason |
|------|------|-----------|--------|
| `src/DistributedCache/Networking/ReplicationSender.cs` | service (producer/sender pair) | streaming/event-driven | First one-way, no-ack streaming sender in the repo. Use RESEARCH.md Pattern 1/2/3 (03-RESEARCH.md lines 135-247, fully worked, cites this repo's own `CacheClient.cs`/`NodeServer.cs`) as the authoritative source, mechanically combining the connect pattern and the fan-in-channel pattern documented above. |
| `tests/DistributedCache.Tests/ReplicationBackpressureTests.cs` | test (integration, backpressure) | event-driven | First "fill a bounded channel deterministically and assert isolation" test in the repo. Closest precedent is the `BeforeHandle`/deterministic-gate convention (`NodeServer.cs:58-65`) generalized to a new `BeforeSend` hook on `ReplicationSender`, per RESEARCH.md Pitfall 5. |

## Metadata

**Analog search scope:** `src/DistributedCache/**/*.cs`, `tests/DistributedCache.Tests/**/*.cs` (excluding `obj/`/`bin/` generated files)
**Files scanned:** `Storage/KeyValueStore.cs`, `Networking/NodeServer.cs`, `Networking/CacheClient.cs`, `Networking/NodePorts.cs`, `Protocol/Messages.cs`, `Protocol/MessageFraming.cs`, `Program.cs`, `tests/NodeClusterFixture.cs`, `tests/NodeClusterCollection.cs`, `tests/DribbleStream.cs`, `tests/KeyValueStoreConcurrencyTests.cs`, `tests/PrimaryWriteTests.cs`, `tests/NodeServerTests.cs`, `tests/ReplicaRejectsWritesTests.cs`
**Pattern extraction date:** 2026-12-13
