# Phase 2: Node Listeners — Primary Writes & Local Reads - Research

**Researched:** 2026-12-13
**Domain:** Async TCP server/client in .NET 8 (TcpListener/TcpClient), pipelined request/response correlation, xUnit socket-test isolation
**Confidence:** HIGH

<user_constraints>
## User Constraints (from CONTEXT.md)

### Locked Decisions

#### Replica write rejection
- **D-13:** A Replica receiving a `Set`/`Del` request returns `CacheResponse` with the new `NotPrimary` status (see D-14) and the same `RequestId`, then keeps the connection open — the client can keep issuing other requests (e.g. retry on the Primary) without reconnecting.
- **D-14:** A new `ResponseStatus.NotPrimary` value is added to the existing (Phase 1-locked) enum, alongside `Ok`/`NotFound`/`NotCaughtUp`/`Error`. This is additive, not a breaking change to the schema — it lets tests assert "wrong node" specifically instead of overloading generic `Error`.

#### Connection concurrency model
- **D-15:** Each connection's read loop dispatches every request it receives to its own concurrent task immediately — it does not wait for the prior request to finish before reading and dispatching the next. Pipelining (enabled by Phase 1's `RequestId` field, D-04) is a real Phase 2 behavior, not just a schema capability reserved for later.
- **D-16:** Responses are written back as soon as each task completes, **not** in arrival order. The client matches a response to its request via `RequestId`, never by socket position. A slow request must not head-of-line-block faster ones behind it on the same connection.
- **D-17:** Dispatch is **unbounded** per connection — no cap on in-flight request tasks per socket in this phase. (Phase 3's `REPL-02`/`REPL-03` bounded replication channels are the actual backpressure mechanism for this project; this unbounded choice applies only to client-facing request dispatch, not replication.)
- **Claude's discretion:** the single-writer-per-socket mechanism that makes out-of-order response writes safe (e.g. a `Channel<CacheResponse>` per connection drained by one dedicated writer task) — per `CLAUDE.md`'s `NetworkStream` concurrency rule, nothing may call `WriteAsync` on the same stream from more than one place concurrently. Implementation detail, not user vision.

#### CacheClient scope now
- **D-18:** A real `CacheClient` type is built in **this** phase, not deferred to Phase 5 — `Connect`, `SetAsync`, `DelAsync`, `GetAsync`, built over a `TcpClient` plus the Phase 1-locked `MessageFraming`/`CacheRequest` schema. Phase 5 extends this same type with read-token tracking (RYW-01) rather than creating a client from scratch.
- **D-19:** `CacheClient` runs its own background reader loop and correlates responses to pending calls by `RequestId` (e.g. a `ConcurrentDictionary<long, TaskCompletionSource<CacheResponse>>`), so multiple calls can be in flight concurrently on one connection. This mirrors the server's pipelining model (D-15/D-16) — the client is not artificially serialized while the server supports concurrency.

#### Node addressing & bootstrap
- **D-20:** Fixed, known loopback TCP ports per role, defined as named constants (e.g. Primary = 15001, Replica B = 15002, Replica C = 15003) — not ephemeral/OS-assigned port 0. Phase 3's Primary dials these same constants directly when it opens its two outgoing replica connections (per `CLAUDE.md`'s "fixed list of `TcpClient` connections, created once at startup" guidance).
- **D-21:** Socket/integration tests that stand up the 3-node cluster run with xUnit test-collection parallelization disabled (e.g. a shared `[CollectionDefinition]`/`[Collection]` grouping, or assembly-level `DisableParallelization`), so fixed ports never collide across concurrently-running test classes within the same test run.

### Claude's Discretion
- Whether Primary/Replica roles are expressed as one `NodeServer` type parameterized by role, or as distinct classes — architecture shape, not user vision.
- Exact port constant values beyond "fixed and known" (D-20) — pick free, defensible high loopback ports and state them in code.
- Listener/connection shutdown and dispose ordering — "do something reasonable and move on," per `PROJECT.md`'s explicit exclusion of production-polished teardown.

### Deferred Ideas (OUT OF SCOPE)
None — discussion stayed within phase scope.
</user_constraints>

## Summary

This phase wires Phase 1's sockets-free building blocks (`CacheRequest`/`CacheResponse`, `MessageFraming`, `KeyValueStore`) onto real loopback TCP connections for the first time. The shape is a standard, well-documented .NET 8 pattern — `TcpListener.AcceptTcpClientAsync` accept loop, one `Task` per connection, `Stream.ReadExactlyAsync` via the existing `MessageFraming` module — with exactly two non-obvious design points that need to be gotten right: (1) because D-15/D-16 require real pipelining with out-of-order responses, every connection needs a **fan-in `Channel<CacheResponse>`** (many request-handler tasks write, one dedicated task reads and owns the socket's writes) to satisfy `NetworkStream`'s single-writer rule; and (2) `CacheClient`'s correlation dictionary (`ConcurrentDictionary<long, TaskCompletionSource<CacheResponse>>`) must register the `TaskCompletionSource` **before** the request is sent, not after, to avoid a response-arrives-before-registration race.

All of the required BCL APIs (`TcpListener.AcceptTcpClientAsync(CancellationToken)`, `Channel<T>`, `TaskCompletionSource<T>`) are confirmed present and stable on .NET 8 (SDK 8.0.423 verified installed locally). The one real pitfall confirmed against official sources: cancelling an in-flight `NetworkStream.ReadAsync` via `CancellationToken` is known to leave the socket in an unreliable state in .NET 8 (tracked as a live `dotnet/runtime` issue) — the defensible shutdown mechanism for this project's scope is closing the socket to unblock a pending read, not token-based read cancellation.

**Primary recommendation:** One `NodeServer` type parameterized by a `bool isPrimary` (not separate Primary/Replica classes) running a `TcpListener` accept loop; each accepted connection gets one reader task (dispatches each frame to `Task.Run` immediately, per D-15) plus one dedicated writer task draining a per-connection `Channel<CacheResponse>` (`SingleReader = true, SingleWriter = false`, unbounded — consistent with D-17's already-unbounded dispatch). `CacheClient` mirrors this with its own background reader task and a `ConcurrentDictionary<long, TaskCompletionSource<CacheResponse>>`, registering the TCS before writing the request.

## Architectural Responsibility Map

This project has no browser/CDN/DB tiers — the relevant tiers are: **Client** (`CacheClient`), **Node Transport** (per-connection accept/read/write loop), **Node Logic** (dispatch: route `Get` vs `Set`/`Del`, reject writes on a Replica), and **Store** (`KeyValueStore`, built in Phase 1, unmodified here).

| Capability | Primary Tier | Secondary Tier | Rationale |
|------------|-------------|----------------|-----------|
| Accept inbound connections | Node Transport | — | `TcpListener` owns the socket lifecycle; nothing above it needs raw sockets |
| Frame read/write (length-prefix + JSON) | Node Transport | Client | Both sides reuse `MessageFraming` as-is (Phase 1) — no new framing code this phase |
| Pipelined dispatch (one task per in-flight request) | Node Logic | — | D-15; must not live in Transport, since Transport's only job is move bytes, not decide concurrency policy |
| Out-of-order response write-back, single writer per socket | Node Transport | — | `NetworkStream` concurrency rule (CLAUDE.md) — this is a transport-safety concern, not business logic; implemented via the per-connection `Channel<CacheResponse>` |
| Op routing (`Get` → read path, `Set`/`Del` → apply path) | Node Logic | Store | Node Logic must branch before calling the Store — `KeyValueStore.ApplyLocal`/`ApplyReplicated` both throw on `Op.Get` (see Pitfall 1) |
| Replica write rejection (`NotPrimary`) | Node Logic | — | D-13/D-14; a pure routing decision based on node role, no Store involvement |
| Local apply / local read | Store | — | `KeyValueStore.ApplyLocal` / `TryGetEntry`, unmodified from Phase 1 |
| Request/response correlation by `RequestId` | Client | Node Transport (response side) | Client owns the `ConcurrentDictionary<long, TCS>`; Node Transport owns writing responses tagged with the right `RequestId` — same correlation field, different ends |
| Fixed port addressing | Node Transport (server) / Client (dial) | — | D-20 — named constants shared by both ends, no discovery |

## Phase Requirements

| ID | Description | Research Support |
|----|-------------|------------------|
| PRIM-01 | Primary accepts client connections, applies SET/DEL locally via `ApplyLocal`, acks with the assigned seq immediately, before any replica is contacted | Connection handler shape (Architecture Pattern 1), `ApplyLocal` reuse confirmed in Pitfall 1; no replica contact exists yet in this phase (Phase 3), so "before any replica is contacted" is true by construction |
| PRIM-02 | Any node (Primary or either Replica) serves GET from its own local in-memory store | Op routing pattern (Architecture Pattern 1) — `Get` branches to `TryGetEntry` on every node regardless of role; Replica write rejection (D-13/D-14) only applies to `Set`/`Del`, confirmed in Code Examples |

## Standard Stack

### Core
| Library | Version | Purpose | Why Standard |
|---------|---------|---------|---------------|
| `System.Net.Sockets.TcpListener` | BCL, .NET 8 | Accept inbound connections on each node's fixed port | Already the project's locked choice (CLAUDE.md); `AcceptTcpClientAsync(CancellationToken)` overload confirmed present since .NET 6 [VERIFIED: learn.microsoft.com/dotnet/api/system.net.sockets.tcplistener.accepttcpclientasync] |
| `System.Net.Sockets.TcpClient` / `NetworkStream` | BCL, .NET 8 | Per-connection stream on both server and `CacheClient` sides | Returned by `AcceptTcpClientAsync`/`TcpClient.Connect`; `GetStream()` feeds directly into the existing `MessageFraming` module |
| `System.Threading.Channels.Channel<T>` | BCL, .NET 8 (in-box since .NET Core 3.0) | Per-connection fan-in queue from N concurrent request-handler tasks to the 1 dedicated socket-writer task | The standard .NET answer to "many producers, exactly one consumer owns the destination resource" [VERIFIED: learn.microsoft.com/dotnet/core/extensions/channels] |
| `System.Threading.Tasks.TaskCompletionSource<CacheResponse>` | BCL, .NET 8 | `CacheClient`'s per-request completion signal, keyed by `RequestId` | The standard primitive for "convert an external async event into an awaitable `Task`" — exactly `CacheClient`'s job (D-19) |
| `System.Collections.Concurrent.ConcurrentDictionary<long, TaskCompletionSource<CacheResponse>>` | BCL, .NET 8 | `CacheClient`'s pending-request table | Already the project's idiomatic concurrent-collection choice (CLAUDE.md); lock-free `TryAdd`/`TryRemove` matches one-registration-per-RequestId usage |

### Supporting
| Library | Version | Purpose | When to Use |
|---------|---------|---------|-------------|
| `System.Threading.CancellationTokenSource` | BCL | Coordinated shutdown signal for the accept loop and connection handler loops | Create one per `NodeServer` (or one shared across all 3 nodes in `Program.cs`), cancel on process shutdown; see Pitfall 2 for its real limitation against in-flight reads |
| `xunit` `[CollectionDefinition(..., DisableParallelization = true)]` | 2.5.3 (already referenced in `tests/DistributedCache.Tests.csproj`) | Serialize all fixed-port socket tests within one xUnit collection so ports never collide (D-21) | Apply once per test assembly; every socket/integration test class opts in via `[Collection("...")]` |

### Alternatives Considered
| Instead of | Could Use | Tradeoff |
|------------|-----------|----------|
| One `Channel<CacheResponse>` + 1 writer task per connection | `SemaphoreSlim` guarding direct `WriteAsync` calls from each request-handler task | Functionally equivalent (both serialize writes), but `SemaphoreSlim` around I/O means each request-handler task blocks on the semaphore while holding its completed response, instead of a continuation-light channel write; CLAUDE.md's own Supporting Libraries table flags `SemaphoreSlim` as "keep in your back pocket, don't reach for it by default" — the channel is the more idiomatic, already-endorsed choice here. |
| Separate `PrimaryNode`/`ReplicaNode` classes | One `NodeServer(bool isPrimary, KeyValueStore store, int port)` | CONTEXT.md leaves this to discretion; a single parameterized type is recommended purely on line-budget grounds (see Pitfall 4) — the only behavioral difference between roles in this phase is the one-line `Set`/`Del` → `NotPrimary` branch. |

**Installation:** None — every type above is already in the .NET 8 BCL or already referenced in the existing `.csproj` files (`xunit`, `xunit.runner.visualstudio`). No new `PackageReference` entries are needed for this phase.

**Version verification:**
```
dotnet --version            → 8.0.423 (verified locally installed)
```
`src/DistributedCache/DistributedCache.csproj` and `tests/DistributedCache.Tests/DistributedCache.Tests.csproj` both already target `net8.0`; `xunit 2.5.3` / `xunit.runner.visualstudio 2.5.3` are already pinned. No version changes required for this phase.

## Package Legitimacy Audit

**Not applicable this phase** — Phase 2 introduces zero new NuGet packages. Every type used (`TcpListener`, `TcpClient`, `NetworkStream`, `Channel<T>`, `TaskCompletionSource<T>`, `ConcurrentDictionary<K,V>`, `CancellationTokenSource`) is part of the .NET 8 BCL already referenced by the existing `.csproj` files, and the test project's `xunit`/`xunit.runner.visualstudio`/`Microsoft.NET.Test.Sdk`/`coverlet.collector` packages were already installed and audited (implicitly, by virtue of being the default `dotnet new xunit` template output) in Phase 1. The Package Legitimacy Gate protocol is skipped; the planner does not need a `checkpoint:human-verify` install gate for this phase.

## Architecture Patterns

### System Architecture Diagram

```
                         ┌─────────────────────────────┐
                         │        CacheClient            │
                         │  (test-facing, over TcpClient)│
                         │                                │
  SetAsync/DelAsync/  ──▶│  1. new RequestId, create TCS  │
  GetAsync(key)          │  2. pending[RequestId] = TCS   │  ◀── register BEFORE send
                         │     (ConcurrentDictionary)      │      (Pitfall: race otherwise)
                         │  3. WriteMessageAsync(request) │──┐
                         │  4. await TCS.Task             │  │
                         │                                 │  │
                         │  background reader loop:        │  │
                         │   ReadMessageAsync(response) ◀──┼──┼───────────┐
                         │   pending.TryRemove(RequestId,  │  │           │
                         │     out tcs); tcs.SetResult()   │  │           │
                         └─────────────────────────────────┘  │           │
                                                                ▼           │
                         ┌─────────────────────────────────────────────┐  │
                         │              NodeServer (per role)            │  │
                         │                                                │  │
                         │  TcpListener.AcceptTcpClientAsync(ct) loop     │  │
                         │        │                                       │  │
                         │        ▼ (one Task per connection)             │  │
                         │  ┌───────────────────────────────────────┐    │  │
                         │  │  reader loop (this connection)          │    │  │
                         │  │   ReadMessageAsync(request) ◀───────────┼────┘  │
                         │  │   Task.Run(() => Handle(request))       │       │
                         │  │     (fire-and-forget per D-15 — do NOT  │       │
                         │  │      await before reading next frame)  │       │
                         │  └───────────────────────────────────────┘       │
                         │        │ N concurrent handler tasks               │
                         │        ▼                                          │
                         │  Handle(request):                                 │
                         │   Op.Get      → store.TryGetEntry(key)            │
                         │   Op.Set/Del  → isPrimary                         │
                         │                   ? store.ApplyLocal(op,key,val)  │
                         │                   : NotPrimary response           │
                         │        │ response                                  │
                         │        ▼                                          │
                         │  channel.Writer.WriteAsync(response) ─────┐       │
                         │   (fan-in: many producers)                 │       │
                         │                                             ▼       │
                         │  ┌───────────────────────────────────────┐        │
                         │  │ dedicated writer task (this connection) │        │
                         │  │  await foreach (channel.Reader)         │        │
                         │  │   WriteMessageAsync(stream, response) ──┼────────┘
                         │  │  (ONLY place that calls WriteAsync       │
                         │  │   on this connection's stream — the      │
                         │  │   NetworkStream single-writer rule)      │
                         │  └───────────────────────────────────────┘
                         └─────────────────────────────────────────────┘
                                        │
                                        ▼
                               KeyValueStore (one per node,
                               from Phase 1, unmodified)
```

Trace the primary use case (client SET → ack): `CacheClient.SetAsync` → register TCS → `WriteMessageAsync` → NodeServer's reader loop reads the frame → dispatches to a handler task → handler calls `store.ApplyLocal` (no replica contact — Phase 3) → handler writes the `CacheResponse` into the connection's channel → the one writer task drains it and calls `WriteMessageAsync` back to the client → `CacheClient`'s background reader loop reads it → matches `RequestId` in the dictionary → completes the TCS → `SetAsync`'s `await` returns.

### Recommended Project Structure
```
src/DistributedCache/
├── Protocol/              # Phase 1, unmodified except D-14's new enum value
│   ├── Messages.cs
│   └── MessageFraming.cs
├── Storage/                # Phase 1, unmodified
│   └── KeyValueStore.cs
├── Networking/             # NEW this phase
│   ├── NodeServer.cs       # accept loop + per-connection handler + response channel/writer task
│   ├── NodePorts.cs        # named port constants (D-20) — tiny, could also live in Program.cs
│   └── CacheClient.cs      # Connect/SetAsync/DelAsync/GetAsync + background reader loop (D-18/D-19)
└── Program.cs              # starts 3 NodeServer instances (1 primary, 2 replicas) on fixed ports
```

### Pattern 1: Per-connection handler — pipelined dispatch + fan-in response channel

**What:** The accept loop spawns one `Task` per connection. That task's reader loop never awaits a request handler before reading the next frame (D-15) — it dispatches via `Task.Run` (or `_ = HandleAsync(...)`, discarded, with internal exception handling) and immediately loops back to `ReadMessageAsync`. Each handler task, when done, writes its `CacheResponse` into a per-connection `Channel<CacheResponse>` instead of calling `WriteMessageAsync` on the shared stream directly. Exactly one task per connection — spawned once, alongside the reader — drains that channel and is the only code path that ever calls `WriteMessageAsync` on that connection's stream (satisfies the `NetworkStream` single-writer rule from CLAUDE.md).

**When to use:** Any connection where in-flight requests may complete out of order and responses must still go out safely on a stream that only tolerates one concurrent writer. This is exactly D-15/D-16's requirement.

**Example:**
```csharp
// Source: pattern synthesized from official Channels docs
// (https://learn.microsoft.com/en-us/dotnet/core/extensions/channels) and
// TcpListener.AcceptTcpClientAsync(CancellationToken) docs
// (https://learn.microsoft.com/en-us/dotnet/api/system.net.sockets.tcplistener.accepttcpclientasync),
// applied to this project's CacheRequest/CacheResponse/MessageFraming (Phase 1).

private async Task HandleConnectionAsync(TcpClient client, CancellationToken ct)
{
    using (client)
    await using var stream = client.GetStream();

    // Fan-in: many request-handler tasks (producers) -> exactly one writer task (consumer)
    // owns this connection's WriteAsync calls. SingleReader=true because only the writer
    // task below ever reads; SingleWriter=false because every concurrently-dispatched
    // request handler is itself a producer.
    var responses = Channel.CreateUnbounded<CacheResponse>(
        new UnboundedChannelOptions { SingleReader = true, SingleWriter = false });

    var writerTask = Task.Run(async () =>
    {
        await foreach (var response in responses.Reader.ReadAllAsync(ct))
        {
            await MessageFraming.WriteMessageAsync(stream, response, ct);
        }
    }, ct);

    try
    {
        while (true)
        {
            var request = await MessageFraming.ReadMessageAsync<CacheRequest>(stream, ct);
            if (request is null) break; // peer closed cleanly between messages

            // D-15: dispatch and immediately go read the next frame -- do not await this.
            _ = Task.Run(async () =>
            {
                var response = Handle(request); // Op routing -- see Pattern 2
                await responses.Writer.WriteAsync(response, ct);
            }, ct);
        }
    }
    finally
    {
        responses.Writer.TryComplete();
        await writerTask; // let any already-queued responses flush before closing
    }
}
```

### Pattern 2: Op routing — branch Get away from the apply path before touching the Store

**What:** `Handle(CacheRequest request)` switches on `request.Op` first. `Op.Get` goes straight to `store.TryGetEntry`; `Op.Set`/`Op.Del` go to the apply path, which itself branches again on node role (Primary → `ApplyLocal`; Replica → `NotPrimary` response, D-13/D-14). `Op.Get` must never be passed into `ApplyLocal`/`ApplyReplicated` — see Pitfall 1.

**Example:**
```csharp
// Source: derived directly from src/DistributedCache/Storage/KeyValueStore.cs
// (ApplyLocal/ApplyReplicated both throw ArgumentOutOfRangeException for Op.Get)
// and CONTEXT.md D-13/D-14.

private CacheResponse Handle(CacheRequest request)
{
    if (request.Op == Op.Get)
    {
        return store.TryGetEntry(request.Key, out var entry)
            ? new CacheResponse(ResponseStatus.Ok, entry.Value, entry.Seq, request.RequestId)
            : new CacheResponse(ResponseStatus.NotFound, null, 0, request.RequestId);
    }

    if (!isPrimary)
    {
        // D-13/D-14: reject, keep connection open, same RequestId.
        return new CacheResponse(ResponseStatus.NotPrimary, null, 0, request.RequestId);
    }

    var seq = store.ApplyLocal(request.Op, request.Key, request.Value);
    return new CacheResponse(ResponseStatus.Ok, request.Value, seq, request.RequestId);
}
```

### Pattern 3: CacheClient — register-before-send correlation

**What:** `CacheClient` creates the `TaskCompletionSource` and adds it to the pending dictionary **before** writing the request frame, not after. A background reader task loops on `ReadMessageAsync<CacheResponse>`, looks up `response.RequestId` in the dictionary, removes it, and completes the TCS. `RunContinuationsAsynchronously` is used so that completing the TCS from the reader loop thread never runs the awaiting caller's continuation synchronously on that same thread (which would otherwise risk the reader loop stalling behind arbitrary caller code) [CITED: devblogs.microsoft.com/premier-developer/the-danger-of-taskcompletionsourcet-class].

**Example:**
```csharp
// Source: pattern synthesized from official TaskCompletionSource guidance
// (https://devblogs.microsoft.com/premier-developer/the-danger-of-taskcompletionsourcet-class/)
// and the standard ConcurrentDictionary-correlation idiom, applied to this project's
// CacheRequest/CacheResponse/MessageFraming/RequestId (D-18/D-19).

private readonly ConcurrentDictionary<long, TaskCompletionSource<CacheResponse>> _pending = new();
private long _nextRequestId;

public async Task<CacheResponse> SendAsync(Op op, string key, string? value, long seq, CancellationToken ct)
{
    var requestId = Interlocked.Increment(ref _nextRequestId);
    var tcs = new TaskCompletionSource<CacheResponse>(TaskCreationOptions.RunContinuationsAsynchronously);

    // Register BEFORE writing -- if the response (theoretically) arrived first, the reader
    // loop would find nothing in the dictionary and the caller would hang forever.
    _pending[requestId] = tcs;

    try
    {
        var request = new CacheRequest(op, key, value, seq, requestId);
        await MessageFraming.WriteMessageAsync(_stream, request, ct);
        return await tcs.Task.WaitAsync(ct); // WaitAsync: bounds the wait to the caller's token
    }
    finally
    {
        _pending.TryRemove(requestId, out _);
    }
}

private async Task ReaderLoopAsync(CancellationToken ct)
{
    try
    {
        while (true)
        {
            var response = await MessageFraming.ReadMessageAsync<CacheResponse>(_stream, ct);
            if (response is null) break; // server closed cleanly
            if (_pending.TryRemove(response.RequestId, out var tcs))
            {
                tcs.TrySetResult(response);
            }
            // else: response for a RequestId nobody is waiting on (e.g. already timed out /
            // disposed) -- drop it, do not throw.
        }
    }
    catch (Exception ex)
    {
        // Connection died -- unblock every still-pending caller instead of hanging them.
        foreach (var kvp in _pending)
        {
            if (_pending.TryRemove(kvp.Key, out var tcs))
            {
                tcs.TrySetException(ex);
            }
        }
    }
}
```

### Anti-Patterns to Avoid
- **Awaiting the request handler before reading the next frame:** defeats D-15's pipelining requirement entirely — turns the connection back into strict request/response, one at a time, even though `RequestId` supports concurrency.
- **Calling `WriteMessageAsync` directly from each handler task instead of funneling through one channel + one writer task:** two concurrent `WriteAsync` calls on the same `NetworkStream` can interleave bytes on the wire and corrupt framing — explicitly called out in CLAUDE.md's "What NOT to Use" table.
- **Registering the `TaskCompletionSource` after sending the request:** a (rare, but real on loopback) response-before-registration race leaves the caller hanging forever with no entry in the dictionary for the reader loop to find.
- **Routing `Op.Get` through `ApplyLocal`/`ApplyReplicated`:** both throw `ArgumentOutOfRangeException` for `Op.Get` by design (Phase 1, D-09) — this is not a bug to route around, it is the Store enforcing that `Get` is read-only.
- **Passing a `CancellationToken` to `NetworkStream.ReadAsync`/`ReadExactlyAsync` as the sole shutdown mechanism:** known to leave the socket in an unreliable state on .NET 8 (Pitfall 2) — close the socket to unblock a pending read instead.

## Don't Hand-Roll

| Problem | Don't Build | Use Instead | Why |
|---------|-------------|-------------|-----|
| Fan-in "many producers, one consumer owns the resource" | A hand-rolled lock + `Queue<CacheResponse>` + `Monitor.Pulse`/`Wait` | `Channel<CacheResponse>` (`SingleReader=true, SingleWriter=false`) | `Channel<T>` already solves this exact problem with `await`-friendly, allocation-conscious primitives; CLAUDE.md's own Alternatives Considered table already rejects `BlockingCollection`/manual `Queue`+`Monitor` for the replication case, and the same reasoning applies here. |
| Correlating async responses to in-flight calls | A hand-rolled "wait for a flag to flip" polling loop, or a `List<(long, Action)>` scanned linearly | `ConcurrentDictionary<long, TaskCompletionSource<CacheResponse>>` | Lock-free lookup by key, and `TaskCompletionSource` is the standard .NET bridge between "an external event happened" and "an awaitable `Task`" — reinventing this is pure risk for zero benefit at this scale. |
| Deterministic ordering assertions for pipelining tests | `Task.Delay`-based races ("sleep 50ms then assert") | A test-only gate (`TaskCompletionSource` the test controls, released on demand) — see Pitfall 5 / Validation Architecture | CLAUDE.md explicitly bans timing-based test synchronization; the project's own `DribbleStream` (Phase 1) already establishes the precedent of building a deterministic test seam instead of sleeping. |

**Key insight:** every "don't hand-roll" item here is really the same insight twice: .NET's `System.Threading` primitives (`Channel<T>`, `TaskCompletionSource<T>`) exist specifically to replace the lock/queue/poll patterns that are easy to get subtly wrong under concurrency — and this project's own CLAUDE.md and Phase 1 precedent already point at them.

## Common Pitfalls

### Pitfall 1: Op.Get reaching ApplyLocal/ApplyReplicated
**What goes wrong:** Calling `store.ApplyLocal(Op.Get, key, null)` (or the replicated equivalent) throws `ArgumentOutOfRangeException` at runtime — confirmed by reading `src/DistributedCache/Storage/KeyValueStore.cs` lines 80–85 and 106–111, both of which explicitly guard `if (op == Op.Get) throw ...`.
**Why it happens:** A connection handler written as "always call the one apply method, branch only on node role" misses that `Get` is not a write at all and was deliberately excluded from both apply paths in Phase 1 (D-09).
**How to avoid:** Branch on `request.Op == Op.Get` **first**, before any role-based branching, and route it straight to `store.TryGetEntry` (Pattern 2 above). Never let `Op.Get` reach either apply method.
**Warning signs:** A unit/integration test sending a GET crashes the handler task with `ArgumentOutOfRangeException` instead of returning `NotFound`/`Ok`.

### Pitfall 2: CancellationToken-based cancellation of in-flight NetworkStream reads is unreliable on .NET 8
**What goes wrong:** Cancelling a `NetworkStream.ReadAsync`/`ReadExactlyAsync` call via its `CancellationToken` is documented to disconnect/corrupt the underlying `Socket`'s usable state in some .NET 8 scenarios — tracked as an open issue in `dotnet/runtime` [CITED: github.com/dotnet/runtime/issues/107209]. A shutdown path that relies on cancelling the token passed into `ReadExactlyAsync` to unblock a connection handler's reader loop can leave the stream in an unusable state even if the exception is caught.
**Why it happens:** `NetworkStream`'s cancellation support predates and is layered awkwardly on top of the underlying `Socket`'s cancellation primitives; the socket itself doesn't always recover cleanly from a cancelled pending receive.
**How to avoid:** For this project's scope ("do something reasonable and move on" per CONTEXT.md discretion), use **socket closure**, not token cancellation, as the actual unblock mechanism: call `client.Close()`/`client.Dispose()` on the `TcpClient` to force the pending `ReadExactlyAsync` to throw (`IOException`/`ObjectDisposedException`), catch that in the handler loop, and exit cleanly. Still pass a `CancellationToken` into the accept loop (`AcceptTcpClientAsync(ct)`, which *is* documented to support cancellation cleanly) and into `WriteMessageAsync` calls for API consistency, but don't depend on it to unblock an in-flight read.
**Warning signs:** Tests that cancel a token mid-read occasionally hang, or a disposed `TcpClient`/`NetworkStream` throws an unexpected `InvalidOperationException` on a subsequent (incorrect) reuse attempt.

### Pitfall 3: Fan-in channel confused with "single writer per socket"
**What goes wrong:** It's easy to conflate "the channel has `SingleWriter = true`" with "only one thing writes to the socket." They are inverted: the **channel** has many writers (every concurrently-dispatched request-handler task) and exactly one reader (the dedicated writer-to-socket task); the **socket** has exactly one writer (that same dedicated task). Setting `SingleWriter = true` on the channel options would be factually wrong for this topology (and is only a perf hint anyway, not an enforced constraint) — but getting the mental model backwards invites bugs elsewhere (e.g., accidentally also calling `WriteMessageAsync` directly from a handler task "just this once").
**Why it happens:** The word "writer" is overloaded between "channel writer" (the producer side, of which there are many here) and "socket writer" (the one dedicated task).
**How to avoid:** Keep the two concepts in separate sentences: "many request-handler tasks write **responses into the channel**" vs. "exactly one task writes **bytes onto the socket**." Create the channel with `SingleReader = true, SingleWriter = false`.
**Warning signs:** Code review finds a second call site to `MessageFraming.WriteMessageAsync` on the same connection's stream outside the dedicated writer task.

### Pitfall 4: Line-budget creep from duplicated Primary/Replica plumbing
**What goes wrong:** If Primary and Replica are built as two separate classes (`PrimaryNodeServer`, `ReplicaNodeServer`), the accept loop, per-connection reader/writer-task/channel plumbing, and `MessageFraming` calls get duplicated across both — against this project's ~400–600 line target (hard ceiling ~1,500), that duplication is a real risk this early in a 6-phase project.
**Why it happens:** It feels natural to model "Primary" and "Replica" as distinct types when the domain language distinguishes them sharply — but in Phase 2, the *only* behavioral difference is one `if (!isPrimary) return NotPrimary;` branch inside `Handle()`.
**How to avoid:** One `NodeServer` type, constructed with `(bool isPrimary, KeyValueStore store, int port)`. All three nodes in `Program.cs` are three instances of the same type with different constructor arguments. Revisit this only if Phase 3's replication-sender logic turns out to need enough Primary-only state/behavior that the single-type model becomes awkward — that is a Phase 3 decision, not a Phase 2 one.
**Warning signs:** `git diff` between a hypothetical `PrimaryNodeServer.cs` and `ReplicaNodeServer.cs` is >80% identical.

### Pitfall 5: Reaching for Task.Delay to prove pipelining/ordering
**What goes wrong:** A natural first instinct for "prove request A's response arrives before request B's, even though A was sent first and is slower" is to add an artificial `await Task.Delay(200)` somewhere in the handler for the "slow" request and race it against a "fast" one. This is exactly the timing-based test synchronization CLAUDE.md and this project's own `PITFALLS.md` explicitly ban — it's flaky under CI/slow-machine load and doesn't actually prove anything deterministic.
**Why it happens:** There's no naturally slow operation in this phase (no network hop to another node, no disk I/O) to hang a deterministic gate off of — Phase 2's Store operations are all synchronous, in-memory, and fast.
**How to avoid:** Introduce a small, explicit test-only seam instead of a sleep: e.g. a settable hook on `NodeServer` (or injected into the handler) of shape `Func<CacheRequest, Task>? BeforeHandle` (default: a completed `Task`), which a test can set to `async req => { if (req.Key == "slow") await tcs.Task; }` where `tcs` is a `TaskCompletionSource` the test itself completes once it has confirmed (via some other deterministic signal) that the "fast" request has already been dispatched. This keeps synchronization driven by real completion signals, not elapsed wall-clock time, matching the precedent already set by Phase 1's `DribbleStream`.
**Warning signs:** A test contains `Task.Delay`/`Thread.Sleep` anywhere in its arrange/act phase (not just as a last-resort deadlock-guard timeout on an `await ... .WaitAsync(timeout)`).

## Code Examples

### xUnit collection definition disabling parallelization for fixed-port socket tests (D-21)
```csharp
// Source: pattern per xUnit's own "Running Tests in Parallel" docs
// (https://xunit.net/docs/running-tests-in-parallel) — CollectionDefinition +
// DisableParallelization is the documented mechanism; confirmed compatible with the
// already-pinned xunit 2.5.3 (this attribute predates 2.5.3 by several major versions).

[CollectionDefinition("NodeCluster", DisableParallelization = true)]
public class NodeClusterCollection { } // marker type, never instantiated

[Collection("NodeCluster")]
public class PrimaryWriteTests
{
    // Every socket/integration test class that stands up the fixed-port 3-node
    // cluster uses [Collection("NodeCluster")] so xUnit never runs two of them
    // concurrently within this test run -- D-21.
}
```

### Shutdown ordering (listener stop → socket close → await handlers, bounded)
```csharp
// Source: synthesized from AcceptTcpClientAsync(CancellationToken) cancellation docs
// (https://learn.microsoft.com/en-us/dotnet/api/system.net.sockets.tcplistener.accepttcpclientasync)
// and Pitfall 2's finding re: NetworkStream read cancellation unreliability.

public async Task StopAsync(TimeSpan timeout)
{
    _cts.Cancel();                 // 1. signal: stop accepting, let handler loops notice
    _listener.Stop();              // 2. unblocks the pending AcceptTcpClientAsync cleanly

    foreach (var client in _activeClients) // tracked as connections are accepted
    {
        client.Close();            // 3. force-unblocks each connection's pending read
                                    //    (do NOT rely on CancellationToken for this -- Pitfall 2)
    }

    // 4. best-effort drain; this is a take-home, not production -- a short bounded
    //    wait and move on is explicitly sufficient per CONTEXT.md's discretion note.
    await Task.WhenAny(Task.WhenAll(_connectionTasks), Task.Delay(timeout));
}
```

## State of the Art

| Old Approach | Current Approach | When Changed | Impact |
|--------------|------------------|---------------|--------|
| One-`Thread`-per-connection, blocking `Read`/`Write` | `Task`-per-connection, `async`/`await` over `NetworkStream` | Pre-async/await .NET (this is already explicitly rejected by CLAUDE.md's "What NOT to Use" table) | Not a "recent" change for this project — it's a locked constraint, restated here because Phase 2 is the first phase where it's actually exercised. |
| `BlockingCollection<T>` for producer/consumer handoff | `System.Threading.Channels.Channel<T>` | `Channel<T>` shipped in .NET Core 3.0 (2019); remains the current idiom in .NET 8 | Enables the fan-in response-channel pattern (Pattern 1) with `await`-based backpressure instead of blocking `Take()` calls. |
| `AcceptTcpClientAsync()` with no cancellation support | `AcceptTcpClientAsync(CancellationToken)` | Added .NET 6 [VERIFIED: learn.microsoft.com/dotnet/api/system.net.sockets.tcplistener.accepttcpclientasync] | Lets the accept loop itself be cancelled cleanly on shutdown without `listener.Stop()` being the only mechanism (though `Stop()` is still used here per Pitfall 2's broader caution about relying on token-based cancellation for socket operations). |

**Deprecated/outdated:** None specific to this phase beyond what CLAUDE.md already flags project-wide (`BinaryFormatter`, delimiter-based framing, `BinaryReader`/`Writer` on `NetworkStream`).

## Assumptions Log

| # | Claim | Section | Risk if Wrong |
|---|-------|---------|---------------|
| A1 | A test-only hook (e.g. `BeforeHandle`) is an acceptable, non-production-polish way to make pipelining-order tests deterministic, given no requirement explicitly mandates testing out-of-order delivery in Phase 2 | Pitfall 5 / Code Examples | If the planner/reviewer considers any production-code test seam unacceptable even at this project's scope, an alternative (e.g. a custom slow `Stream` wrapper analogous to `DribbleStream`, or simply not writing an explicit ordering-proof test and relying on Phase 6's broader concurrency stress test) should be chosen instead — low risk either way since Phase 2's success criteria (ROADMAP.md) do not explicitly require an ordering-proof test. |
| A2 | `Task.Run` (thread-pool dispatch) is an acceptable "its own concurrent task" mechanism for D-15, as opposed to an unawaited `async` local function invocation without `Task.Run` | Pattern 1 | Both satisfy "does not wait for the prior request to finish" — the difference is thread-pool scheduling overhead vs. continuing on whatever context invoked it. Low risk: either reading is consistent with D-15's text; `Task.Run` is the more conservative/explicit choice and was used throughout this research for clarity. |

## Open Questions (RESOLVED)

1. **Should `NodeServer` track active connections (e.g. a `ConcurrentBag<TcpClient>` or `List<Task>`) for the shutdown-ordering example above, or is "process exits, OS reclaims sockets" sufficient for a single-process test-only topology?**
   - What we know: CONTEXT.md explicitly defers "listener/connection shutdown and dispose ordering" to implementer discretion, citing PROJECT.md's exclusion of production-polished teardown.
   - What's unclear: whether xUnit test fixtures (which must start/stop the 3-node cluster per test class, given D-21's serialization) need a *working* `StopAsync` to avoid port-reuse failures between test classes, or whether tests can get away with never stopping nodes and only using distinct ports per test class.
   - RESOLVED: build a minimal but real `StopAsync` (as sketched above) — since D-21 already forces serialized test execution on fixed ports, a test fixture that doesn't actually release the ports between test classes will intermittently fail on `AddressInUse`. This is not production polish; it is a correctness requirement for the fixed-port test strategy already locked in CONTEXT.md. Adopted in 02-01-PLAN.md Task 2 (`NodeServer.StopAsync`).

2. **Exact port constants.** CONTEXT.md suggests 15001/15002/15003 as examples but leaves exact values to discretion (D-20).
   - What we know: must be fixed, named constants, high loopback ports, reused unmodified by Phase 3's outgoing replica connections.
   - What's unclear: nothing meaningfully — this is a free choice.
   - RESOLVED: use the suggested 15001 (Primary/Node A) / 15002 (Replica B) / 15003 (Replica C) unless they conflict with something already running locally; verify with a quick `netstat`/`Test-NetConnection` style check before finalizing if paranoid, though collision risk on these high ports is negligible. Adopted verbatim in 02-01-PLAN.md Task 1 (`NodePorts.cs`).

## Environment Availability

| Dependency | Required By | Available | Version | Fallback |
|------------|------------|-----------|---------|----------|
| .NET 8 SDK | Build/run all node/client code, `dotnet test` | ✓ | 8.0.423 (verified via `dotnet --version`) | — |
| Loopback TCP ports 15001–15003 (or chosen equivalents) | Fixed-port node addressing (D-20) | Assumed ✓ (standard loopback, no known conflicting local service) | — | If a port is found in use on the dev machine, shift the constant block to another free high port — no code structure change needed |

**Missing dependencies with no fallback:** None.

**Missing dependencies with fallback:** None identified; port conflicts (if any) are a one-line constant change, not a structural fallback.

## Validation Architecture

### Test Framework
| Property | Value |
|----------|-------|
| Framework | xUnit 2.5.3 (`xunit` + `xunit.runner.visualstudio`, already referenced in `tests/DistributedCache.Tests/DistributedCache.Tests.csproj`) |
| Config file | none — default `dotnet test` / VSTest pipeline, no `xunit.runner.json` present |
| Quick run command | `dotnet test tests/DistributedCache.Tests/DistributedCache.Tests.csproj --filter "FullyQualifiedName~NodeServer\|FullyQualifiedName~CacheClient"` (scoped to this phase's new tests once named) |
| Full suite command | `dotnet test` (from repo root; runs Phase 1's existing framing/store tests plus this phase's new socket tests) |

### Phase Requirements → Test Map
| Req ID | Behavior | Test Type | Automated Command | File Exists? |
|--------|----------|-----------|---------------------|--------------|
| PRIM-01 | Primary applies SET/DEL locally and acks with the assigned seq before any replica exists | integration (real loopback socket) | `dotnet test --filter FullyQualifiedName~PrimaryWriteTests` | ❌ Wave 0 — new test class |
| PRIM-01 | Primary's ack is independent of replica state (no replica contact yet this phase) | integration | same as above — assert ack returns even though no replica code exists at all in this phase | ❌ Wave 0 |
| PRIM-02 | GET on Primary returns most recent local value, no replica dependency | integration | `dotnet test --filter FullyQualifiedName~LocalReadTests` | ❌ Wave 0 — new test class |
| PRIM-02 | GET on a Replica listener returns from that Replica's own store (not proxied) | integration | `dotnet test --filter FullyQualifiedName~ReplicaLocalReadTests` | ❌ Wave 0 — requires a Replica's store to be pre-seeded directly (not via the network) to prove "own store," not a Primary-forwarded value |
| D-13/D-14 | Replica rejects SET/DEL with `NotPrimary`, connection stays open | integration | `dotnet test --filter FullyQualifiedName~ReplicaRejectsWritesTests` | ❌ Wave 0 |
| D-15/D-16 | Pipelined requests on one connection complete out of order, matched by RequestId | integration (deterministic via test hook, Pitfall 5) | `dotnet test --filter FullyQualifiedName~PipeliningTests` | ❌ Wave 0 — needs the `BeforeHandle`-style test seam (Open Question / A1) built first |

### Sampling Rate
- **Per task commit:** `dotnet test --filter FullyQualifiedName~<NewTestClass>` (fast, scoped to the test class just written)
- **Per wave merge:** `dotnet test` (full suite — Phase 1 tests + this phase's new socket tests, all on fixed ports, serialized per D-21)
- **Phase gate:** Full suite green before `/gsd:verify-work`

### Wave 0 Gaps
- [ ] `tests/DistributedCache.Tests/NodeClusterFixture.cs` (or similar) — starts/stops the 3-node cluster (`NodeServer` × 3 on fixed ports) per D-21's collection, exposes connected `CacheClient`s to tests; needs a working `StopAsync` (Open Question 1) so sequential test classes don't collide on ports.
- [ ] `tests/DistributedCache.Tests/NodeClusterCollection.cs` — the `[CollectionDefinition("NodeCluster", DisableParallelization = true)]` marker (D-21).
- [ ] `src/DistributedCache/Networking/NodeServer.cs`, `NodePorts.cs`, `CacheClient.cs` — do not yet exist; this phase's entire implementation surface.
- [ ] Framework install: none — xUnit already present from Phase 1's test project scaffold.

## Security Domain

### Applicable ASVS Categories

| ASVS Category | Applies | Standard Control |
|----------------|---------|-------------------|
| V2 Authentication | No | Explicitly out of scope — CLAUDE.md/REQUIREMENTS.md exclude auth entirely (loopback, single-process, take-home) |
| V3 Session Management | No | No sessions; connections are the only stateful artifact and are not security boundaries here |
| V4 Access Control | Partial — role-based routing only | `isPrimary` role check (D-13/D-14) is a **correctness** control (who may write), not a security/authorization control — there is no untrusted principal model. No standard library needed; a plain `if` branch is correct and sufficient. |
| V5 Input Validation | Yes (already satisfied by Phase 1) | `MessageFraming`'s `MaxFrameBytes` guard (D-07) and `JsonSerializer`'s strict deserialization already reject malformed/oversized frames before this phase's code ever sees a `CacheRequest`. This phase adds no new input surface beyond what Phase 1 already validates. |
| V6 Cryptography | No | TLS explicitly out of scope (CLAUDE.md Constraints) — loopback, single-process, no sanctioned need |

### Known Threat Patterns for this stack
| Pattern | STRIDE | Standard Mitigation |
|---------|--------|------------------------|
| Resource exhaustion via unbounded concurrent connections/requests | Denial of Service | Explicitly **not** mitigated in this phase — D-17 deliberately makes client-facing dispatch unbounded, and this is a stated, deliberate scope decision (per GUAR-01's framing), not an oversight. Only relevant if this code were exposed beyond loopback/trusted test clients, which it is not. |
| Malformed/oversized frame forcing large allocation | Tampering / DoS | Already mitigated in Phase 1 (`MessageFraming.MaxFrameBytes` guard, D-07) — no new work needed this phase. |

This project's threat model is explicitly "loopback, single trusted process, no adversarial network principal" (CLAUDE.md Constraints: no TLS, no auth, out of scope). The Security Domain section is included per policy but every substantive mitigation either predates this phase (Phase 1's framing guard) or is explicitly out of scope by design (DoS hardening, auth).

## Sources

### Primary (HIGH confidence)
- https://learn.microsoft.com/en-us/dotnet/api/system.net.sockets.tcplistener.accepttcpclientasync?view=net-8.0 — confirmed `AcceptTcpClientAsync(CancellationToken)` overload (net6.0+), return type `ValueTask<TcpClient>`, cancellation behavior (stores `OperationCanceledException` into the returned task)
- https://learn.microsoft.com/en-us/dotnet/core/extensions/channels — confirmed `Channel<T>` creation options (`SingleReader`/`SingleWriter`, `BoundedChannelFullMode.Wait` as default), fan-in multi-producer/single-consumer pattern, `ReadAllAsync`/`WriteAsync`/`TryComplete` semantics
- `src/DistributedCache/Storage/KeyValueStore.cs` (read directly) — confirmed `ApplyLocal`/`ApplyReplicated` both throw `ArgumentOutOfRangeException` for `Op.Get` (lines 80–85, 106–111)
- `src/DistributedCache/Protocol/Messages.cs`, `MessageFraming.cs` (read directly) — confirmed exact `CacheRequest`/`CacheResponse`/`ResponseStatus` schema and `WriteMessageAsync`/`ReadMessageAsync` signatures this phase's code must call
- `tests/DistributedCache.Tests/DistributedCache.Tests.csproj` (read directly) — confirmed `xunit 2.5.3`/`xunit.runner.visualstudio 2.5.3` already referenced; no version change needed
- Local environment: `dotnet --version` → `8.0.423` confirmed installed

### Secondary (MEDIUM confidence)
- https://devblogs.microsoft.com/premier-developer/the-danger-of-taskcompletionsourcet-class/ — confirmed `RunContinuationsAsynchronously` recommendation for `TaskCompletionSource` used from a shared reader loop
- xUnit "Running Tests in Parallel" documentation (https://xunit.net/docs/running-tests-in-parallel), cross-referenced against multiple WebSearch-surfaced community examples — confirmed `[CollectionDefinition(..., DisableParallelization = true)]` + `[Collection("...")]` as the standard mechanism, consistent across all sources found

### Tertiary (LOW confidence)
- https://github.com/dotnet/runtime/issues/107209 — a single open GitHub issue describing `NetworkStream.ReadAsync` cancellation leaving the socket disconnected on .NET 8; corroborated by secondary community sources (sphere10.com, tabsoverspaces.com) describing the same general class of gotcha across several .NET versions, but not independently re-verified by running a reproduction in this session — flagged here as the basis for Pitfall 2's recommendation (prefer socket-close over token-cancellation for unblocking reads), not as a guaranteed-reproducible bug in this exact SDK build.

## Metadata

**Confidence breakdown:**
- Standard stack: HIGH — every type is BCL, versions confirmed installed locally, no new packages
- Architecture: HIGH — pattern is a direct, uncomplicated composition of official `Channel<T>`/`TcpListener` docs with this project's own already-read Phase 1 code
- Pitfalls: MEDIUM-HIGH — Pitfalls 1, 3, 4, 5 are HIGH confidence (derived directly from reading this repo's code and locked CONTEXT.md decisions); Pitfall 2 is MEDIUM (one official-adjacent GitHub issue plus community corroboration, not independently reproduced this session)

**Research date:** 2026-12-13
**Valid until:** 30 days (stable BCL APIs; no fast-moving dependencies in this phase)
