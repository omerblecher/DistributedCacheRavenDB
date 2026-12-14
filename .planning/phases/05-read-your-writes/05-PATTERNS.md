# Phase 5: Read-Your-Writes - Pattern Map

**Mapped:** 2026-12-14
**Files analyzed:** 4 (2 modified production files, 2 reused-unmodified production files, 1 new test file expected)
**Analogs found:** 4 / 4 (all analogs are *within-repo self-analogs* -- Phase 5 is almost entirely "extend an existing type using its own established conventions," not "borrow a pattern from an unrelated file")

## File Classification

| New/Modified File | Role | Data Flow | Closest Analog | Match Quality |
|-------------------|------|-----------|-----------------|---------------|
| `src/DistributedCache/Networking/CacheClient.cs` (modified) | service / client wrapper | request-response | itself (`SendAsync`/`SetAsync`/`DelAsync`/`GetAsync`, lines 48-116) + `ReplicationSender`'s `Interlocked`-backed atomic-field fields (lines 106-150) | exact (same file, same role; atomic-field discipline borrowed from sibling type) |
| `src/DistributedCache/Networking/NodeServer.cs` (modified) | controller / request dispatcher | request-response (bounded async wait added to one branch) | itself (`Handle`, lines 338-379; `HandleConnectionAsync`'s D-15 dispatch split, lines 149-307) + `ReplicationSender`'s named-constant convention (`ChannelCapacity`/`ReconnectDelay`, lines 48-62) | exact (same file/method is both the site of change and its own closest precedent for op/role routing; constant-naming precedent borrowed from sibling type) |
| `src/DistributedCache/Storage/KeyValueStore.cs` (read-only reuse) | model / in-memory store | CRUD + event-driven (signal broadcast) | N/A -- consumed unmodified via `WaitForAppliedSeqAsync` (lines 292-302) | exact (no changes; this phase is a consumer, not an editor) |
| `src/DistributedCache/Protocol/Messages.cs` (read-only reuse) | model / wire schema | request-response (DTOs) | N/A -- consumed unmodified (`CacheRequest.Seq` dual-purpose field, `ResponseStatus.NotCaughtUp`) | exact (no changes; additive enum/fields already present) |
| New test file, e.g. `tests/DistributedCache.Tests/ReadYourWritesTests.cs` | test (xUnit fact, integration) | request-response + event-driven (deterministic pause) | `tests/DistributedCache.Tests/ReplicationBackpressureTests.cs` (BeforeSend gate pattern) + `ReplicationDisconnectedReplicaTests.cs` (fully-stopped-replica pattern) + `ReplicationReconnectTests.cs` (severed-connection via `ActiveClientsSnapshot` pattern) + `LocalReadTests.cs` (Get-assertion shape) | exact (all four are near-identical shape/fixture reuse; this phase's test is a direct structural sibling) |

## Pattern Assignments

### `src/DistributedCache/Networking/CacheClient.cs` (service, request-response)

**Analog:** itself (existing `SendAsync`/`SetAsync`/`DelAsync`/`GetAsync`), plus `ReplicationSender`'s atomic-field convention for the new `LastWrittenSeq` field.

**Imports pattern** (lines 1-4, unchanged -- no new imports needed; `System.Threading.Interlocked` is implicitly available, same as elsewhere in this codebase with no explicit `using System.Threading;` line required in `CacheClient.cs` today):
```csharp
using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using DistributedCache.Protocol;
```

**Existing doc-comment forward references that must be honored/implemented, not re-derived** (lines 48-72):
```csharp
/// Sends a <see cref="Op.Set"/> request and awaits its correlated response.
/// <c>Seq</c> is always <c>0</c> here -- it is this phase's documented forward reference,
/// not a stub: Phase 5 (RYW-01) makes <see cref="SetAsync"/> record the acked seq into a
/// <c>LastWrittenSeq</c> field so a later <see cref="GetAsync"/> can pass it as the
/// read-your-writes token. Not implemented now because this phase's requirements are
/// PRIM-01/PRIM-02 only.
public Task<CacheResponse> SetAsync(string key, string value, CancellationToken ct = default)
    => SendAsync(Op.Set, key, value, 0, ct);

public Task<CacheResponse> DelAsync(string key, CancellationToken ct = default)
    => SendAsync(Op.Del, key, null, 0, ct);

public Task<CacheResponse> GetAsync(string key, CancellationToken ct = default)
    => SendAsync(Op.Get, key, null, 0, ct);
```
Phase 5's job is literally to replace the hardcoded `0` on `GetAsync`'s call with the tracked token, and to add the ack-capture step to `SetAsync`/`DelAsync`. The doc comments above are the spec; do not restructure `SendAsync`'s signature or the `_pending`/`TaskCompletionSource` correlation machinery, which is unrelated to this phase.

**Atomic ratcheting-max field pattern to copy** -- there is no existing "ratchet to max" helper in this codebase, so model the new `LastWrittenSeq` field on the existing `Interlocked`-backed watermark fields' *style* (plain `long` backing field + `Interlocked.Read` accessor, from `KeyValueStore.cs` lines 76, 113 and `ReplicationSender.cs` lines 106, 134):
```csharp
// KeyValueStore.cs lines 108-113 -- the style to mirror for a public atomic watermark:
/// <summary>
/// Highest sequence number whose entry is already visible in this store. Uses
/// <see cref="Interlocked.Read"/> rather than a plain field read so the 64-bit read is
/// atomic and not reordered ahead of/behind the entry publication it describes (D-10).
/// </summary>
public long LastAppliedSeq => Interlocked.Read(ref _lastAppliedSeq);
```
```csharp
// KeyValueStore.cs lines 205-215 -- the forward-only compare-exchange loop pattern,
// the exact shape D-34's "ratcheting MAX, not overwrite" needs for LastWrittenSeq:
long current;
do
{
    current = Interlocked.Read(ref _lastAppliedSeq);
    if (seq <= current)
    {
        break;
    }
} while (Interlocked.CompareExchange(ref _lastAppliedSeq, seq, current) != current);
```
Apply this identical loop shape to a new `private long _lastWrittenSeq;` field and a `RecordWrittenSeq(long seq)` helper called from both `SetAsync` and `DelAsync` after `SendAsync` returns a successful ack (D-35: both are writes for RYW purposes). Expose it as `public long LastWrittenSeq => Interlocked.Read(ref _lastWrittenSeq);` matching the `LastAppliedSeq`/`LastSentSeq`/`ReconnectAttempts` naming and visibility convention exactly (all three are `public long X => Interlocked.Read(ref _x);`).

**Core pattern -- where to hook the token** (`SendAsync`, lines 85-116): `SetAsync`/`DelAsync` must call the new ratchet helper on the response seq *after* `SendAsync` returns (not inside `SendAsync`, which is shared by all three ops and must not special-case Set/Del vs Get). `GetAsync` must read `LastWrittenSeq` and pass it as `SendAsync`'s `seq` argument instead of the literal `0`:
```csharp
// Current (lines 56-72) -- the "0" literal is exactly what each method replaces/extends.
public Task<CacheResponse> SetAsync(string key, string value, CancellationToken ct = default)
    => SendAsync(Op.Set, key, value, 0, ct);   // <- becomes: ...; await, then RecordWrittenSeq(response.Seq); return response;
public Task<CacheResponse> GetAsync(string key, CancellationToken ct = default)
    => SendAsync(Op.Get, key, null, 0, ct);    // <- becomes: SendAsync(Op.Get, key, null, LastWrittenSeq, ct);
```

**Error handling pattern** -- unchanged; `SendAsync`'s existing try/finally (`_pending.TryRemove` in `finally`, lines 96-116) and `ReaderLoopAsync`'s fault-all-pending-on-disconnect (lines 127-163) require no modification for this phase. Do not add new error handling around the token-recording step -- it is a pure in-memory `Interlocked` operation with nothing that can throw.

---

### `src/DistributedCache/Networking/NodeServer.cs` (controller, request-response)

**Analog:** itself (`Handle`, `HandleConnectionAsync`), plus `ReplicationSender`'s named-timeout-constant convention.

**Imports pattern** (lines 1-5, unchanged):
```csharp
using System.Net;
using System.Net.Sockets;
using System.Threading.Channels;
using DistributedCache.Protocol;
using DistributedCache.Storage;
```

**Named-constant convention to copy** (`ReplicationSender.cs` lines 48-62 -- `ChannelCapacity`/`ReconnectDelay`, explicitly cited by D-37 as the precedent):
```csharp
/// <summary>
/// Fixed, named per-replica channel capacity (D-24). Named rather than a repeated magic
/// number so tests and DESIGN.md can both reference it, consistent with this repo's
/// <see cref="MessageFraming"/> named-constants convention.
/// </summary>
public const int ChannelCapacity = 256;

public static readonly TimeSpan ReconnectDelay = TimeSpan.FromMilliseconds(250);
```
Mirror this exactly for the new timeout: a `public static readonly TimeSpan ReadYourWritesTimeout = TimeSpan.FromMilliseconds(...)` (int-ms constructor, `static readonly TimeSpan`, not `const`, same as `ReconnectDelay` -- `TimeSpan` cannot be a `const`) declared near the top of `NodeServer`, with a doc comment naming the requirement (D-37/D-38) the way `ChannelCapacity`'s comment names D-24.

**Core pattern -- the `Get` branch that becomes awaitable** (`Handle`, lines 338-345, and its caller in `HandleConnectionAsync`'s dispatch split, lines 203-288): `Handle` itself is synchronous today and is called from two different places -- the inline fast-path (lines 228-247, replicated Set/Del only, `Op.Get` is explicitly excluded from that branch at line 203's condition) and the dispatched-task fast path (lines 250-287, where `Op.Get`/`Op.Hello`/client Set/Del all land). Because `Op.Get` is *already* excluded from the inline branch and *already* lands in its own `Task.Run` (line 252), the lowest-disruption shape is: introduce an `async Task<CacheResponse?> HandleAsync(CacheRequest request, CancellationToken ct)` that special-cases `Op.Get` with the bounded wait and delegates every other op to the existing synchronous `Handle`, then change line 262 (`response = Handle(request);`) to `response = await HandleAsync(request, ct).ConfigureAwait(false);`. This preserves D-15 pipelining (the dispatch loop itself, lines 174-288, never awaits a handler before reading the next frame) and does not touch the inline fast-path at all (it never reaches `Op.Get`).
```csharp
// Current Handle's Get branch (lines 340-345) -- the one branch this phase makes awaitable:
if (request.Op == Op.Get)
{
    return _store.TryGetEntry(request.Key, out var entry)
        ? new CacheResponse(ResponseStatus.Ok, entry.Value, entry.Seq, request.RequestId)
        : new CacheResponse(ResponseStatus.NotFound, null, 0, request.RequestId);
}
```
The bounded wait is built directly on the already-existing `WaitForAppliedSeqAsync` (`KeyValueStore.cs` lines 292-302, see below) and the request's own `Seq` field (D-02's dual-purpose convention, `Messages.cs` lines 51-60) -- `request.Seq == 0` means "never waits" by construction (`LastAppliedSeq >= 0` always), matching D-37/CONTEXT.md's stated invariant with no explicit `if (seq == 0) skip` branch required, though one may be added for clarity/early-return.

**Timeout composition pattern** -- CONTEXT.md's open discretion point explicitly says either composition is fine; the codebase's existing precedent for combining a real cancellation token with a deadline is `ReplicationSender.StartAsync`'s `CancellationTokenSource.CreateLinkedTokenSource(ct)` (line 218) and the bounded-drain `Task.WhenAny(Task.WhenAll(tasks), Task.Delay(TimeSpan.FromSeconds(2)))` idiom used in both `NodeServer.StopAsync` (line 422) and `ReplicationSender.DisposeAsync` (line 540). Prefer the linked-CTS-with-`CancelAfter` form since `WaitForAppliedSeqAsync` already accepts a `CancellationToken` and throwing `OperationCanceledException` on timeout composes directly with `Handle`'s existing per-request try/catch (`HandleConnectionAsync` lines 254-270) which already converts any unexpected exception into `ResponseStatus.Error` -- so the timeout path must be caught *before* that generic handler and converted to `ResponseStatus.NotCaughtUp` specifically, not left to fall through to `Error`.

**Error handling / status pattern** (`Handle`'s existing `ResponseStatus.NotFound`/`NotPrimary` branches, lines 342-344 and 372, are the direct precedent for D-40's "status, not exception"):
```csharp
// Messages.cs lines 31-42 -- NotCaughtUp already exists in this enum, added last, additive:
public enum ResponseStatus
{
    Ok,
    NotFound,
    NotCaughtUp,
    Error,
    NotPrimary
}
```
A timed-out wait must produce `new CacheResponse(ResponseStatus.NotCaughtUp, null, 0, request.RequestId)` the same way the existing `NotFound`/`NotPrimary` branches construct their responses inline -- never let `WaitForAppliedSeqAsync`'s `OperationCanceledException` propagate up to the generic "unexpected exception -> `ResponseStatus.Error`" catch at `HandleConnectionAsync` lines 264-270, or a legitimate timeout will misreport as `Error` instead of `NotCaughtUp`.

---

### `src/DistributedCache/Storage/KeyValueStore.cs` (model, CRUD + event-driven) -- read-only reuse, no pattern needed to copy

**Reused primitive** (lines 282-302), consumed unmodified by `NodeServer`'s new `Get` branch:
```csharp
/// <summary>
/// Deterministic "this store has applied up to <paramref name="seq"/>" completion signal
/// (D-26) -- the primitive Phase 3's socket tests await instead of <c>Task.Delay</c>, and
/// the one Phase 5's RYW-02 bounded read-wait is expected to reuse unmodified (no
/// node-server wiring for that reuse exists yet).
/// </summary>
public async Task WaitForAppliedSeqAsync(long seq, CancellationToken ct)
{
    while (LastAppliedSeq < seq)
    {
        var signal = _appliedSignal; // snapshot BEFORE the final re-check (lost-wakeup guard)
        if (LastAppliedSeq < seq)
        {
            await signal.Task.WaitAsync(ct).ConfigureAwait(false);
        }
    }
}
```
No changes to this file are in scope for Phase 5.

---

### New test file (e.g. `tests/DistributedCache.Tests/ReadYourWritesTests.cs`) (test, request-response + event-driven)

**Analog 1 -- fixture/class boilerplate:** `tests/DistributedCache.Tests/LocalReadTests.cs` (lines 1-23) is the minimal shape for any Get-assertion test class:
```csharp
using DistributedCache.Networking;
using DistributedCache.Protocol;
using Xunit;

namespace DistributedCache.Tests;

[Collection("NodeCluster")]
[Trait("Category", "Integration")]
public class ReadYourWritesTests : IClassFixture<NodeClusterFixture>
{
    private readonly NodeClusterFixture _fixture;

    public ReadYourWritesTests(NodeClusterFixture fixture)
    {
        _fixture = fixture;
    }
    // facts below
}
```

**Analog 2 -- RYW-02's injected-delay fact, deterministic seam:** `ReplicationBackpressureTests.cs`'s `BeforeSend` gate pattern (lines 38-43, 102-118) is the exact, explicitly-named mechanism CONTEXT.md D-39/the `canonical_refs` section point to for RYW-02's "injected delay held longer than the timeout" fact -- never `Task.Delay`/`Thread.Sleep`:
```csharp
var releaseGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15)); // Deadlock guard only.

_fixture.SenderToB.BeforeSend = _ => releaseGate.Task; // pause delivery to one specific replica

try
{
    // ... write on Primary, then GetAsync against the paused replica's node, expecting
    // the bounded wait to time out and return ResponseStatus.NotCaughtUp ...
}
finally
{
    // A failing assertion above must never leave a paused sender behind for a sibling
    // fact or for fixture teardown.
    releaseGate.TrySetResult();
    _fixture.SenderToB.BeforeSend = null;
}
```
Note: `BeforeSend` pauses the *Primary's sender to a replica*, so the RYW-02 fact's `GetAsync` with a nonzero token must be issued against the paused replica's own `NodeServer` connection (via `_fixture.ConnectAsync(NodePorts.ReplicaB)`), not the Primary -- the Primary always has `LastAppliedSeq` already caught up to its own writes and would never legitimately time out.

**Analog 3 -- RYW-03's severed-connection fact:** `ReplicationReconnectTests.cs` lines 84-97 is the exact `ActiveClientsSnapshot`-based severance trigger D-39 names:
```csharp
await ReplicationTestWaits.UntilAsync(
    () => _fixture.ReplicaB.ActiveClientsSnapshot.Count >= 1, cts.Token);
var tracked = _fixture.ReplicaB.ActiveClientsSnapshot;
Assert.Single(tracked);

tracked[0].Close(); // D-31's organic trigger -- severs the one accepted (ReplicationSender) socket
```

**Analog 4 -- RYW-03's fully-stopped-replica fact:** `ReplicationDisconnectedReplicaTests.cs` lines 48-60 is the exact `StopAsync` trigger D-39 names:
```csharp
await _fixture.ReplicaB.StopAsync(TimeSpan.FromSeconds(2));
// ... then assert Primary writes still succeed (ResponseStatus.Ok, monotonic Seq) and the
// healthy replica (ReplicaC) keeps converging via WaitForAppliedSeqAsync, exactly as in
// ReplicationDisconnectedReplicaTests lines 68-97.
```
D-39's discretion note on "how to bring a fully-stopped Replica back for later tests" -- follow this file's own precedent of giving the fully-stopped scenario *its own dedicated test class* with its own fresh `NodeClusterFixture` instance (see that file's class-level doc comment, lines 20-26, explaining exactly why) rather than attempting to restart a `NodeServer` on the same port within a shared fixture.

**Deadlock-guard-only CancellationTokenSource pattern** (used identically in all four analog files, e.g. `ReplicationBackpressureTests.cs` line 39): `using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(N));` passed as the `ct` argument to every awaited call, is the one sanctioned timeout mechanism in tests -- it is never the thing that proves RYW-02's timeout behavior (that's the production `ReadYourWritesTimeout` constant being asserted against via `ResponseStatus.NotCaughtUp`), it only guards against the test itself hanging forever.

**Assertion-shape pattern** (`LocalReadTests.cs` lines 36-39): assert on `.Status` and `.Value`/`.Seq` directly on the returned `CacheResponse`, never via exception-catching:
```csharp
Assert.Equal(ResponseStatus.Ok, getResponse.Status);
Assert.Equal("second", getResponse.Value);
Assert.Equal(secondSet.Seq, getResponse.Seq);
```
For the RYW-02 timeout fact: `Assert.Equal(ResponseStatus.NotCaughtUp, getResponse.Status);`.

## Shared Patterns

### `Interlocked`-backed atomic watermark fields
**Source:** `src/DistributedCache/Storage/KeyValueStore.cs` lines 108-113 (`LastAppliedSeq`), `src/DistributedCache/Networking/ReplicationSender.cs` lines 123-150 (`LastSentSeq`, `ReconnectAttempts`)
**Apply to:** `CacheClient.LastWrittenSeq` (new field)
```csharp
private long _someSeq;
public long SomeSeq => Interlocked.Read(ref _someSeq);
```
For the ratcheting-max variant specifically (D-34), copy the forward-only compare-exchange loop verbatim from `KeyValueStore.cs` lines 205-215 (the `Apply` method's `LastAppliedSeq`-advance loop) -- it is already exactly "ratchet to max, never overwrite with something lower."

### Named constants for timing/capacity decisions
**Source:** `src/DistributedCache/Networking/ReplicationSender.cs` lines 48-62 (`ChannelCapacity` as `const int`, `ReconnectDelay` as `static readonly TimeSpan`)
**Apply to:** `NodeServer.ReadYourWritesTimeout` (new constant) -- use `static readonly TimeSpan`, matching `ReconnectDelay`'s form (not `const`, since `TimeSpan` has no `const` constructor), with a doc comment citing D-37/D-38 the way `ChannelCapacity`'s comment cites D-24.

### Status-based (not exception-based) negative outcomes
**Source:** `src/DistributedCache/Protocol/Messages.cs` lines 31-42 (`ResponseStatus` enum, `NotFound`/`NotPrimary` already shipped); `src/DistributedCache/Networking/NodeServer.cs` lines 342-344, 372 (`Handle`'s existing inline construction of a negative-status `CacheResponse`)
**Apply to:** The new `Get`-branch timeout path in `NodeServer.Handle`/`HandleAsync` -- construct `new CacheResponse(ResponseStatus.NotCaughtUp, null, 0, request.RequestId)` on timeout, exactly like the existing `NotFound`/`NotPrimary` constructions, never throw.

### Deterministic test seams over `Task.Delay`/`Thread.Sleep`
**Source:** `src/DistributedCache/Networking/NodeServer.cs` `BeforeHandle` (lines 66-73), `src/DistributedCache/Networking/ReplicationSender.cs` `BeforeSend` (lines 186-196)
**Apply to:** RYW-02's injected-delay test fact -- reuse `ReplicationSender.BeforeSend` exactly as `ReplicationBackpressureTests.cs` does; do not invent a new seam. (`NodeServer.BeforeHandle` is a secondary existing seam on the receiving side, not needed for this phase's tests but worth knowing it exists.)

### Bounded condition-wait helper for tests
**Source:** `tests/DistributedCache.Tests/ReplicationBackpressureTests.cs` lines 212-231 (`ReplicationTestWaits.UntilAsync`), already reused by `ReplicationReconnectTests.cs` and `ReplicationDisconnectedReplicaTests.cs`
**Apply to:** Any RYW-03 fact that needs to wait on a non-completion-signal state predicate (e.g. "at least one connection has been accepted by ReplicaB") before inducing the fault -- reuse `ReplicationTestWaits.UntilAsync`, do not write a new polling helper.

## No Analog Found

None. Every file in scope for this phase either already exists and is reused unmodified (`KeyValueStore.cs`, `Messages.cs`), or is modified by extending its own existing methods/conventions (`CacheClient.cs`, `NodeServer.cs`), or has 3-4 near-identical structural sibling tests already in the suite (`ReplicationBackpressureTests.cs`, `ReplicationDisconnectedReplicaTests.cs`, `ReplicationReconnectTests.cs`, `LocalReadTests.cs`). This phase's unusually low ambiguity (explicitly called out in CONTEXT.md's `<specifics>` section) means there was nothing to search for outside this project's own prior-phase work.

## Metadata

**Analog search scope:** `src/DistributedCache/Networking/`, `src/DistributedCache/Storage/`, `src/DistributedCache/Protocol/`, `tests/DistributedCache.Tests/` (entire project -- small codebase, full-repo scan was cheaper than targeted globbing)
**Files scanned:** 11 production `.cs` files, 18 test `.cs` files (read in full or targeted sections: `CacheClient.cs`, `NodeServer.cs`, `KeyValueStore.cs`, `ReplicationSender.cs`, `Messages.cs` in full; `NodeClusterFixture.cs`, `ReplicationBackpressureTests.cs`, `ReplicationDisconnectedReplicaTests.cs`, `ReplicationReconnectTests.cs`, `LocalReadTests.cs` in full)
**Pattern extraction date:** 2026-12-14
