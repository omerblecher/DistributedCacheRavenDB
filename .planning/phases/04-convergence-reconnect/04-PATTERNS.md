# Phase 4: Convergence & Reconnect - Pattern Map

**Mapped:** 2026-12-14
**Files analyzed:** 6 (1 modified protocol file, 1 modified networking service file, 1 modified controller file, 1 modified storage file [no change needed, verified], 1 new test file, 1 modified test-infra file)
**Analogs found:** 6 / 6 (no file in this phase is fully greenfield — every change is additive to a file Phase 2/3 already established a pattern in, which is the strongest possible analog: itself, pre-change)

## File Classification

| New/Modified File | Role | Data Flow | Closest Analog | Match Quality |
|-------------------|------|-----------|-----------------|---------------|
| `src/DistributedCache/Protocol/Messages.cs` (modified) | model (wire schema / enum) | request-response | itself — D-14's `ResponseStatus.NotPrimary` additive-enum precedent (same file) | exact |
| `src/DistributedCache/Networking/ReplicationSender.cs` (modified) | service (background producer/sender pair) | streaming/event-driven, now with a retry loop | itself — Phase 3's `StartAsync`/`RunProducerAsync`/`RunSenderAsync`/`IsConnectionFaulted` (same file) | exact (same file, same methods, D-28/D-29/D-32/D-33 extend them in place) |
| `src/DistributedCache/Networking/NodeServer.cs` (modified `Handle`/connection tracking) | controller | request-response (one new branch: `Op.Hello` gets a reply; everything else unchanged) | itself — existing `Handle` op-then-role branching (lines 298-327) and `_activeClients`/`StopAsync`'s force-close precedent (lines 338-371) | exact (same file, additive branch + narrow new accessor) |
| `src/DistributedCache/Storage/KeyValueStore.cs` (read-only, no change) | model/store | CRUD + event-driven | itself — `ApplyReplicated`'s idempotency gate, `FollowFromAsync`'s cursor parameter | exact — confirmed no edit needed; `FollowFromAsync(fromSeqExclusive, ct)` and `ApplyReplicated`'s `seq <= LastAppliedSeq` gate (CONV-02) already support any starting cursor, including a nonzero Hello-reported one |
| `tests/DistributedCache.Tests/ReplicationReconnectTests.cs` (new) | test (integration, socket-based) | request-response / convergence after outage | `tests/DistributedCache.Tests/ReplicationDisconnectedReplicaTests.cs` | exact — same fixture, same "real socket failure, not a simulated hook" discipline, same `ReplicationTestWaits.UntilAsync` convention, extended with an actual reconnect+replay assertion this file's Phase-3 predecessor explicitly declined to make |
| `tests/DistributedCache.Tests/NodeClusterFixture.cs` (modified, narrow accessor only) | test (fixture/harness) | request-response (test setup/teardown) | itself — current `InitializeAsync`/`DisposeAsync`/`SenderToB`/`SenderToC` wiring | exact (same file; add a narrow accessor to close one replica's accepted replication socket from the replica side, per D-31) |

## Pattern Assignments

### `src/DistributedCache/Protocol/Messages.cs` (model, request-response)

**Analog:** itself — D-14's additive `ResponseStatus.NotPrimary` precedent (`src/DistributedCache/Protocol/Messages.cs:21-32`)

**Existing additive-enum precedent to copy exactly:**
```csharp
// src/DistributedCache/Protocol/Messages.cs:21-32
public enum ResponseStatus
{
    Ok,
    NotFound,
    NotCaughtUp,
    Error,

    // D-14: additive -- appended last so existing ordinals stay stable. Returned by a Replica
    // for a Set/Del request: this node does not accept writes, retry the same request against
    // the Primary. The connection stays open; this is not a fatal error for the connection.
    NotPrimary
}
```

**Apply identically to `Op` (append `Hello` last, same doc-comment density, cite D-14 and the discretion note in 04-CONTEXT.md):**
```csharp
// src/DistributedCache/Protocol/Messages.cs:11-16 (current)
public enum Op
{
    Set,
    Del,
    Get

    // Phase 4 addition goes here, appended last (mirrors D-14's ResponseStatus.NotPrimary
    // precedent): Hello. Sent by the Primary's ReplicationSender on every (re)connect attempt
    // (CONV-01); the Replica's NodeServer.Handle() answers with its own LastAppliedSeq carried
    // in the response's Seq field (D-02's dual-purpose field, reused rather than adding a new
    // field/message type -- see Messages.cs's own doc comment at line 37, which already commits
    // to this shape).
}
```

**No new field, no new record** — reuse `CacheRequest`'s existing dual-purpose `Seq` field (already documented at lines 41-48) for the Hello *response*'s reported `LastAppliedSeq`; the Hello *request* itself carries no payload (`Key`/`Value` unused, `Seq` ignored on the request side, same convention `Op.Get` already uses for its own request shape). Update the class-level doc comment (lines 34-38) to note Phase 4's Hello now exists as the concrete instance of the "every future phase expresses itself as a value on this same record" promise, closing out the forward reference instead of leaving it speculative.

---

### `src/DistributedCache/Networking/ReplicationSender.cs` (service, streaming/event-driven — MODIFIED IN PLACE)

**Analog:** itself — Phase 3's `StartAsync`/`RunProducerAsync`/`RunSenderAsync`/`IsConnectionFaulted` (same file, `src/DistributedCache/Networking/ReplicationSender.cs:124-215`)

**Current `StartAsync` to wrap in a retry loop (D-28) — copy the connect mechanics verbatim, change only the control flow around them:**
```csharp
// src/DistributedCache/Networking/ReplicationSender.cs:132-144 (current — dials once, D-22, now superseded)
public async Task StartAsync(int port, CancellationToken ct)
{
    _cts = CancellationTokenSource.CreateLinkedTokenSource(ct);

    _tcpClient = new TcpClient();
    await _tcpClient.ConnectAsync(IPAddress.Loopback, port, _cts.Token).ConfigureAwait(false);
    _tcpClient.NoDelay = true;
    _stream = _tcpClient.GetStream();

    _producerTask = Task.Run(() => RunProducerAsync(_cts.Token));
    _senderTask = Task.Run(() => RunSenderAsync(_stream, _cts.Token));
}
```

**Apply as — the first connect stays eager/awaited (callers still get "returns only after connected" for the initial case, matching `NodeClusterFixture`'s no-sleep contract), but a new background "supervisor" loop takes over reconnect-forever duty after any fault (D-28/D-29/D-33), rebuilding the producer/sender/channel triple per attempt per CONTEXT.md's discretion note:**
```csharp
// Shape to add -- the supervisor loop owns StartAsync's connect mechanics across retries.
// D-28: retry forever on a fixed short delay, named per ReplicationSender.ChannelCapacity's
// own "named constant" precedent (line 44):
public static readonly TimeSpan ReconnectDelay = TimeSpan.FromMilliseconds(250);

private async Task RunConnectionLoopAsync(int port, CancellationToken ct)
{
    var attempt = 0;
    while (!ct.IsCancellationRequested)
    {
        try
        {
            attempt++;
            Interlocked.Exchange(ref _reconnectAttempts, attempt); // D-32 observability

            var tcpClient = new TcpClient();
            await tcpClient.ConnectAsync(IPAddress.Loopback, port, ct).ConfigureAwait(false);
            tcpClient.NoDelay = true; // Same reasoning as the original StartAsync.
            var stream = tcpClient.GetStream();

            // CONV-01 Hello handshake: ask the replica where it left off before replaying.
            var helloSeq = await SendHelloAsync(stream, ct).ConfigureAwait(false);

            Interlocked.Exchange(ref _isConnectionFaulted, 0); // D-33: live, clearable signal.
            _tcpClient = tcpClient;
            _stream = stream;

            // D-24/D-25 unchanged: a fresh bounded channel per attempt (CONTEXT.md discretion --
            // rebuild rather than reuse, since the new cursor always comes from the replica's
            // freshly-reported LastAppliedSeq, never from wherever a stale channel left off).
            _channel = Channel.CreateBounded<ReplicatedOp>(new BoundedChannelOptions(ChannelCapacity)
            {
                FullMode = BoundedChannelFullMode.Wait,
                SingleReader = true,
                SingleWriter = true
            });

            var producerTask = Task.Run(() => RunProducerAsync(helloSeq, ct));
            var senderTask = Task.Run(() => RunSenderAsync(stream, ct));
            await Task.WhenAny(producerTask, senderTask).ConfigureAwait(false); // one of them faulted
        }
        catch (OperationCanceledException)
        {
            return; // Normal teardown -- not a fault, do not retry.
        }
        catch (Exception) // IOException / SocketException / ObjectDisposedException -- D-23's catalog
        {
            Interlocked.Exchange(ref _isConnectionFaulted, 1); // D-33: set while down/retrying.
        }

        await Task.Delay(ReconnectDelay, ct).ConfigureAwait(false); // D-28/D-29: fixed delay, no backoff.
    }
}
```

**`RunProducerAsync` — only the cursor argument changes; the body is reused verbatim:**
```csharp
// src/DistributedCache/Networking/ReplicationSender.cs:153-170 (current, fromSeqExclusive hardcoded to 0)
private async Task RunProducerAsync(CancellationToken ct)
{
    try
    {
        await foreach (var op in _primaryStore.FollowFromAsync(0, ct).ConfigureAwait(false))
        {
            await _channel.Writer.WriteAsync(op, ct).ConfigureAwait(false);
        }
    }
    catch (OperationCanceledException) { }
    catch (ChannelClosedException) { }
}
```
**Apply as:** add a `long fromSeqExclusive` parameter, pass the Hello-reported seq through instead of the literal `0` — this is CONTEXT.md's exact framing ("call `FollowFromAsync(helloSeq, ct)` instead of always starting at 0"), no other change to this method's body or its exception catalog.

**`RunSenderAsync`'s exception catalog (D-23) — reused verbatim as the retry trigger, not a new detection mechanism:**
```csharp
// src/DistributedCache/Networking/ReplicationSender.cs:199-214 (current)
catch (IOException) { Interlocked.Exchange(ref _isConnectionFaulted, 1); }
catch (ObjectDisposedException) { Interlocked.Exchange(ref _isConnectionFaulted, 1); }
catch (SocketException) { Interlocked.Exchange(ref _isConnectionFaulted, 1); }
catch (OperationCanceledException) { /* Normal teardown -- not a fault. */ }
```
**Apply as:** these three catch clauses no longer mean "exit permanently" (D-23 is superseded by D-28) — they mean "this attempt is over, let the exception propagate up out of `RunSenderAsync`/`RunProducerAsync` so the supervisor loop's own try/catch (above) sees it and schedules a retry." Do not swallow-and-continue inside `RunSenderAsync` itself; let the supervisor be the single place that decides "retry."

**`IsConnectionFaulted` doc comment — the one line that is explicitly stale per D-33, must be rewritten, not just left as-is:**
```csharp
// src/DistributedCache/Networking/ReplicationSender.cs:103-110 (current — STALE after this phase)
/// <summary>
/// Set once the sender task exits on a socket error (D-23) and never cleared -- a faulted
/// connection stays faulted for the rest of this process's lifetime in this phase; there is
/// no reconnect loop (D-22) to clear it. ...
/// </summary>
public bool IsConnectionFaulted => Interlocked.CompareExchange(ref _isConnectionFaulted, 0, 0) != 0;
```
**Apply as:** rewrite the doc comment to describe the new live/clearable lifecycle (D-33) — `true` while down/retrying, cleared back to `false` on the next successful reconnect+Hello — and cite D-28/D-33 instead of D-22/D-23 as settled.

**D-32 new observability field — mirror `LastSentSeq`'s exact `Interlocked` pattern (`src/DistributedCache/Networking/ReplicationSender.cs:65-81`):**
```csharp
// Pattern to copy: src/DistributedCache/Networking/ReplicationSender.cs:81
public long LastSentSeq => Interlocked.Read(ref _lastSentSeq);
```
```csharp
// Apply identically for the new D-32 counter:
private long _reconnectAttempts;
public long ReconnectAttempts => Interlocked.Read(ref _reconnectAttempts);
```

**Hello handshake send/receive — copy the existing framing call pattern verbatim (same as every other networking file):**
```csharp
// Source: src/DistributedCache/Networking/ReplicationSender.cs:194-195 (existing replicated-write send)
var request = new CacheRequest(op.Op, op.Key, op.Value, op.Seq, RequestId: 0);
await MessageFraming.WriteMessageAsync(stream, request, ct).ConfigureAwait(false);
```
```csharp
// Apply for the Hello request/response round-trip (new, one-shot, before the producer/sender
// tasks start on this attempt):
private static async Task<long> SendHelloAsync(Stream stream, CancellationToken ct)
{
    var hello = new CacheRequest(Op.Hello, Key: "", Value: null, Seq: 0, RequestId: 0);
    await MessageFraming.WriteMessageAsync(stream, hello, ct).ConfigureAwait(false);
    var response = await MessageFraming.ReadMessageAsync<CacheResponse>(stream, ct).ConfigureAwait(false);
    return response?.Seq ?? 0; // The replica's own LastAppliedSeq, carried in D-02's dual-purpose field.
}
```
Note: this is the one new read call site on the Primary's outgoing replication socket in this type (previously it was write-only, per Phase 3's A2 "no acks"). It is a single synchronous round-trip at connect time, not a second concurrent reader/writer on the socket — `RunSenderAsync`'s tasks start only after this completes, so the single-writer-per-socket rule (CLAUDE.md) is not violated.

**Teardown (`DisposeAsync`) — unchanged in shape, but must now also cancel the new supervisor loop, not just the producer/sender tasks:**
```csharp
// src/DistributedCache/Networking/ReplicationSender.cs:226-251 (current)
public async ValueTask DisposeAsync()
{
    _cts?.Cancel();
    _channel.Writer.TryComplete();
    _tcpClient?.Close();
    // ... bounded drain via Task.WhenAny(Task.WhenAll(tasks), Task.Delay(2s)) ...
}
```
**Apply as:** add the supervisor task itself to the drain list; the existing "closure, not cancellation, unblocks an in-flight write" comment and the 2-second bounded-drain `Task.WhenAny` pattern are reused unchanged — cancelling `_cts` is what makes the supervisor loop's `while (!ct.IsCancellationRequested)` exit on its next delay/connect-attempt boundary, exactly as today.

---

### `src/DistributedCache/Networking/NodeServer.cs` (modified — controller, request-response)

**Analog:** itself — existing `Handle` op-then-role branching (`src/DistributedCache/Networking/NodeServer.cs:298-327`)

**Current structure to extend — `Op.Get` is checked first, exactly as before; add `Op.Hello` as a second early branch, before the primary/replica role check, since Hello is answerable identically regardless of role:**
```csharp
// src/DistributedCache/Networking/NodeServer.cs:298-327 (current)
private CacheResponse? Handle(CacheRequest request)
{
    if (request.Op == Op.Get)
    {
        return _store.TryGetEntry(request.Key, out var entry)
            ? new CacheResponse(ResponseStatus.Ok, entry.Value, entry.Seq, request.RequestId)
            : new CacheResponse(ResponseStatus.NotFound, null, 0, request.RequestId);
    }

    if (!_isPrimary)
    {
        if (request.Seq > 0) { _store.ApplyReplicated(request.Op, request.Key, request.Value, request.Seq); return null; }
        return new CacheResponse(ResponseStatus.NotPrimary, null, 0, request.RequestId);
    }

    var seq = _store.ApplyLocal(request.Op, request.Key, request.Value);
    return new CacheResponse(ResponseStatus.Ok, request.Value, seq, request.RequestId);
}
```
**Apply as:**
```csharp
private CacheResponse? Handle(CacheRequest request)
{
    if (request.Op == Op.Get) { /* unchanged */ }

    if (request.Op == Op.Hello)
    {
        // CONV-01: the Primary's ReplicationSender asks on every (re)connect; this node (always
        // a Replica in practice, since only the Primary ever dials out -- D-20/D-22) answers with
        // its own LastAppliedSeq via D-02's dual-purpose Seq field. Answerable regardless of
        // _isPrimary so the same branch works if the Primary's own code path ever round-trips
        // through Handle() in a test; always gets a reply, unlike a replicated Set/Del.
        return new CacheResponse(ResponseStatus.Ok, null, _store.LastAppliedSeq, request.RequestId);
    }

    if (!_isPrimary) { /* unchanged */ }

    var seq = _store.ApplyLocal(request.Op, request.Key, request.Value);
    return new CacheResponse(ResponseStatus.Ok, request.Value, seq, request.RequestId);
}
```
This preserves the file's documented invariant ("`Op.Get` is checked first... only after that branch returns does a Replica get rejected or routed to a replicated apply") by inserting `Op.Hello` as a second op-level check ahead of the role check, exactly the same discipline Phase 3's `Seq > 0` branch used when it was added inside the role check.

**D-31 test seam — narrow accessor to find/close one specific accepted replication connection. Copy `StopAsync`'s existing force-close-tracked-clients precedent (`src/DistributedCache/Networking/NodeServer.cs:338-371`), narrowed to "one," not "all":**
```csharp
// src/DistributedCache/Networking/NodeServer.cs:343-361 (current StopAsync — closes ALL tracked clients)
List<TcpClient> clientsSnapshot;
lock (_trackingLock)
{
    clientsSnapshot = new List<TcpClient>(_activeClients);
}
foreach (var client in clientsSnapshot)
{
    try { client.Close(); } catch (ObjectDisposedException) { }
}
```
**Apply as a new, narrower test-only accessor** (exact shape is CONTEXT.md's discretion — simplest option: expose the tracked-clients snapshot itself, since in every reconnect test there is exactly one accepted replication connection on the target replica at the point the test wants to sever it):
```csharp
/// <summary>
/// Test-only seam (D-31): snapshot of this node's currently-tracked accepted connections, so a
/// reconnect test can close the one connection belonging to a specific ReplicationSender without
/// tearing down this NodeServer or its KeyValueStore (D-30 -- LastAppliedSeq must survive the
/// outage). Mirrors StopAsync's existing _activeClients snapshot-then-close pattern, narrowed to
/// "the caller picks which one," not "close everything."
/// </summary>
internal IReadOnlyList<TcpClient> ActiveClientsSnapshot
{
    get { lock (_trackingLock) { return new List<TcpClient>(_activeClients); } }
}
```
A reconnect test then does `_fixture.ReplicaB.ActiveClientsSnapshot[0].Close()` (there is exactly one accepted connection on a fresh-fixture replica: the Primary's `ReplicationSender`'s own socket) to trigger D-31's organic `IOException` on the Primary's next write, same failure path D-23 already established.

---

### `src/DistributedCache/Storage/KeyValueStore.cs` (model/store, CRUD + event-driven — NO CHANGE, VERIFIED)

**Analog:** itself — `ApplyReplicated` (`src/DistributedCache/Storage/KeyValueStore.cs:160-174`) and `FollowFromAsync` (`src/DistributedCache/Storage/KeyValueStore.cs:247-280`)

**Confirmed reusable as-is — no edit needed:**
```csharp
// src/DistributedCache/Storage/KeyValueStore.cs:167-170 (CONV-02's idempotency gate)
if (seq <= LastAppliedSeq)
{
    return false;
}
```
```csharp
// src/DistributedCache/Storage/KeyValueStore.cs:247-250 (already parameterized by cursor)
public async IAsyncEnumerable<ReplicatedOp> FollowFromAsync(
    long fromSeqExclusive, [EnumeratorCancellation] CancellationToken ct)
```
Both already generalize to any starting cursor, including a nonzero Hello-reported one — this phase's entire replay mechanism is calling `FollowFromAsync(helloSeq, ct)` from `ReplicationSender`'s new per-attempt producer instead of the current hardcoded `FollowFromAsync(0, ct)`. Do not touch this file.

---

### `tests/DistributedCache.Tests/ReplicationReconnectTests.cs` (new — integration, reconnect+replay)

**Analog:** `tests/DistributedCache.Tests/ReplicationDisconnectedReplicaTests.cs` (full file, `src/.../ReplicationDisconnectedReplicaTests.cs:1-110`)

**Class/fixture shape to copy verbatim:**
```csharp
// tests/DistributedCache.Tests/ReplicationDisconnectedReplicaTests.cs:31-40
[Collection("NodeCluster")]
[Trait("Category", "Integration")]
public class ReplicationDisconnectedReplicaTests : IClassFixture<NodeClusterFixture>
{
    private readonly NodeClusterFixture _fixture;

    public ReplicationDisconnectedReplicaTests(NodeClusterFixture fixture)
    {
        _fixture = fixture;
    }
}
```

**Disconnect trigger to copy — but use the new D-31 seam instead of `StopAsync` (D-30: the replica's listener/store must keep running, unlike this Phase-3 predecessor which stopped the whole listener):**
```csharp
// tests/DistributedCache.Tests/ReplicationDisconnectedReplicaTests.cs:47-51 (Phase 3 — stops the
// WHOLE replica listener, which this phase's D-30 explicitly rejects as the disconnect mechanism)
await _fixture.ReplicaB.StopAsync(TimeSpan.FromSeconds(2));
```
```csharp
// Apply instead (D-31): sever only the one accepted replication socket, leave ReplicaB's
// NodeServer/KeyValueStore running so LastAppliedSeq survives the outage.
_fixture.ReplicaB.ActiveClientsSnapshot[0].Close();
```

**Named-constant write-count and no-sleep deadlock guard — copy verbatim:**
```csharp
// tests/DistributedCache.Tests/ReplicationDisconnectedReplicaTests.cs:45,55
using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15)); // Deadlock guard only.
const int writeCount = ReplicationSender.ChannelCapacity + 100; // Named constant only.
```

**Reused condition-wait helper — do not duplicate, reference the existing internal type:**
```csharp
// tests/DistributedCache.Tests/ReplicationBackpressureTests.cs:221-231
internal static class ReplicationTestWaits
{
    public static async Task UntilAsync(Func<bool> condition, CancellationToken ct) { ... }
}
```
**Apply as:** after closing the socket, assert the sender transitions through the live D-33 signal and then clears:
```csharp
await ReplicationTestWaits.UntilAsync(
    () => _fixture.SenderToB.IsConnectionFaulted || _fixture.SenderToB.IsChannelFull, cts.Token);

// Issue a few more writes on the Primary here (replay gap), then:
await ReplicationTestWaits.UntilAsync(() => _fixture.SenderToB.ReconnectAttempts > 0, cts.Token); // D-32

// Reconnect is automatic (D-28) -- just wait for the real completion signal, never a sleep:
await _fixture.ReplicaB.Store.WaitForAppliedSeqAsync(lastSeq, cts.Token);
Assert.False(_fixture.SenderToB.IsConnectionFaulted); // D-33: cleared again after reconnect.
```

**Convergence assertion shape — copy from `ReplicationTests.cs`'s direct-store-inspection pattern** (per 03-PATTERNS.md's own `SetThenDel_OnPrimary_EventuallyAppliesOnBothReplicas` precedent, still valid): assert `ReplicaB.Store.TryGetEntry(key, out entry)` for a key written *before* the disconnect and a key written *during* the outage (the actual replay-gap proof, ROADMAP success criterion 3), not just `LastAppliedSeq` catching up.

**Naming convention to copy** (02-PATTERNS.md, still in force): `MethodOrScenario_Condition_ExpectedResult`, e.g. `ReplicaSocketClosedThenWritesContinue_SenderReconnectsAndReplaysExactGap`.

---

### `tests/DistributedCache.Tests/NodeClusterFixture.cs` (modified — test fixture, narrow addition only)

**Analog:** itself — current `SenderToB`/`SenderToC` wiring (`tests/DistributedCache.Tests/NodeClusterFixture.cs:46-57`)

No structural change needed — `ReplicaB`/`ReplicaC` are already exposed as public `NodeServer` properties, so `_fixture.ReplicaB.ActiveClientsSnapshot` (the new D-31 accessor added to `NodeServer.cs` above) is reachable from any test with zero fixture edits. Re-verify only: `DisposeAsync`'s existing teardown order (senders, then clients, then listeners — lines 92-110) still holds unmodified, since the supervisor loop's cancellation (via `_cts.Cancel()` inside `SenderToB.DisposeAsync()`) is what stops a reconnect-in-progress cleanly, exactly the same signal that stops today's single-attempt tasks.

---

## Shared Patterns

### Additive, non-breaking enum extension
**Source:** `src/DistributedCache/Protocol/Messages.cs:21-32` (D-14 precedent, `ResponseStatus.NotPrimary`)
**Apply to:** `Op.Hello` — appended last, existing ordinals (`Set=0, Del=1, Get=2`) never renumbered.

### Socket-closure-not-cancellation teardown
**Source:** `src/DistributedCache/Networking/NodeServer.cs:338-361` (`StopAsync`) + `src/DistributedCache/Networking/ReplicationSender.cs:226-251` (`DisposeAsync`)
**Apply to:** both the D-31 test trigger (`ActiveClientsSnapshot[...].Close()`) and the new supervisor loop's per-attempt cleanup before retrying — close the socket, never rely on token cancellation to unblock a pending read/write (`dotnet/runtime#107209`, cited repo-wide).

### Exception catalog for "this connection failed" (now a retry trigger, not an exit trigger)
**Source:** `src/DistributedCache/Networking/ReplicationSender.cs:199-214` (current `RunSenderAsync`, D-23) + `src/DistributedCache/Networking/NodeServer.cs:156-171` (`HandleConnectionAsync`'s read-loop catalog)
**Apply to:** the new supervisor loop's outer try/catch — `IOException`/`ObjectDisposedException`/`SocketException` mean "schedule a retry after `ReconnectDelay`," not "exit the task permanently." `OperationCanceledException` still means "normal teardown, return, do not retry" in both places.

### Deterministic test synchronization (no Task.Delay/Thread.Sleep)
**Source:** `tests/DistributedCache.Tests/ReplicationBackpressureTests.cs:221-231` (`ReplicationTestWaits.UntilAsync`) + `KeyValueStore.WaitForAppliedSeqAsync`
**Apply to:** `ReplicationReconnectTests.cs` — poll `IsConnectionFaulted`/`ReconnectAttempts`/`IsChannelFull` via `ReplicationTestWaits.UntilAsync`, and await real convergence via `Store.WaitForAppliedSeqAsync`; a `CancellationTokenSource(TimeSpan...)` is a deadlock guard only, never the primary wait mechanism.

### `[Collection("NodeCluster")]` + `NodeClusterFixture` + fixed ports
**Source:** `tests/DistributedCache.Tests/NodeClusterFixture.cs`, `tests/DistributedCache.Tests/NodeClusterCollection.cs`, `src/DistributedCache/Networking/NodePorts.cs`
**Apply to:** `ReplicationReconnectTests.cs` — reuse unmodified; no new test plumbing needed, per D-31's accessor being added directly to `NodeServer` rather than to the fixture.

### XML-doc density and decision-ID cross-referencing
**Source:** every file touched above (established repo-wide convention, reaffirmed in 03-PATTERNS.md)
**Apply to:** all Phase 4 edits — cite `D-28` through `D-33` as appropriate (retry loop cites D-28/D-29, the Hello branch cites CONV-01 and the Messages.cs discretion note, the `ActiveClientsSnapshot` accessor cites D-31, `IsConnectionFaulted`'s rewritten doc comment must explicitly say it supersedes D-23's "never cleared" language rather than silently dropping it).

## No Analog Found

None. Every file in this phase is a modification to a file whose own pre-Phase-4 version is itself the strongest available analog (same method names, same exception catalogs, same observability-field conventions already established in Phase 2/3). The one new test file (`ReplicationReconnectTests.cs`) has a near-exact structural predecessor (`ReplicationDisconnectedReplicaTests.cs`) in the same directory.

## Metadata

**Analog search scope:** `src/DistributedCache/**/*.cs`, `tests/DistributedCache.Tests/**/*.cs` (excluding `obj/`/`bin/` generated files)
**Files scanned:** `Protocol/Messages.cs`, `Networking/ReplicationSender.cs`, `Networking/NodeServer.cs`, `Storage/KeyValueStore.cs`, `Program.cs`, `tests/NodeClusterFixture.cs`, `tests/ReplicationDisconnectedReplicaTests.cs`, `tests/ReplicationBackpressureTests.cs`, `tests/ReplicationTests.cs` (not read in full — Phase 3 pattern map already extracted its shape), `Networking/NodePorts.cs` (path confirmed, not re-read — no change needed)
**Pattern extraction date:** 2026-12-14
