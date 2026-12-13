# Phase 3: Replication & Backpressure - Research

**Researched:** 2026-12-13
**Domain:** .NET 8 async producer/consumer plumbing over `System.Threading.Channels`, outbound `TcpClient` fan-out, and a safe concurrent append-only replay log — no new external packages
**Confidence:** MEDIUM-HIGH overall (architecture is locked by CONTEXT.md D-22–D-27 and grounded in this repo's own Phase 1/2 code; the specific wiring details below — the op-log data structure, the wake-up signal, and the replica-side routing/ack-suppression mechanism — are this session's own derivation from reading the existing code, not separately re-locked decisions, so they are flagged `[ASSUMED]` and listed in the Assumptions Log for confirmation)

## Summary

Phase 3 adds exactly one new piece of shared state (an append-only, seq-keyed op log inside `KeyValueStore`, per D-26) and two new per-replica background tasks on the Primary (a "producer" that walks the log into a bounded `Channel<T>`, and a "sender" that drains that channel onto a persistent outgoing `TcpClient` connection to one Replica). No new wire message type is introduced (PROTO-02): replication traffic is `CacheRequest` records sent over a plain `TcpClient` connection the Primary opens to each Replica's existing fixed port (`NodePorts.ReplicaB`/`ReplicaC`, D-20/D-22).

The two non-obvious implementation problems this phase must solve, beyond what D-22–D-27 already locked, are:

1. **How does a Replica's existing `NodeServer.Handle()` apply a replicated write instead of rejecting it as `NotPrimary`, on the same port, with no handshake (deferred to Phase 4) and no new message type (PROTO-02)?** This research's recommendation: reuse `CacheRequest.Seq`'s already-documented dual purpose (D-02) — a client's `Set`/`Del` always carries `Seq == 0` (confirmed in `CacheClient.SetAsync`/`DelAsync`, which hardcode `0`); a replicated `Set`/`Del` carries the Primary-assigned `Seq > 0`. `NodeServer.Handle()` can therefore route purely on `request.Seq > 0` when `!_isPrimary`, with zero wire-format change and zero regression to the existing `ReplicaRejectsWritesTests` (which uses `CacheClient`, so `Seq` is always `0`). This is `[ASSUMED]` — not literally spelled out in CONTEXT.md D-22–D-27 — and should be confirmed before the planner locks it as the actual routing mechanism.
2. **How does the Primary's replication connection avoid causing the exact unbounded-memory problem REPL-03 is designed to prevent, just on the Replica's side instead of the Primary's?** `NodeServer.HandleConnectionAsync`'s existing per-connection response channel (built in Phase 2) is `Channel.CreateUnbounded<CacheResponse>` — if the Primary's outgoing sender task never reads anything back on that socket (which it has no reason to, since Phase 3 has no ack-based tracking — that's `REPL-V2-01`, deferred to v2), every replicated write the Replica applies would still try to enqueue an ack response into that *unbounded* channel, and if the TCP send window ever closes because the far end (the Primary) never reads, that channel grows without bound. Recommendation: on a Replica connection, a replicated apply (`Seq > 0` on a `Set`/`Del`) should **not** enqueue any response at all — skip the write into the fan-in channel entirely for that one request. This keeps the existing per-request-task shape (D-15/D-16) but makes the "always respond" contract conditional on the request actually needing a reply. This is `[ASSUMED]`, flagged for confirmation, and listed below with an alternative (drain-and-discard on the Primary side) in case the planner prefers not to touch `NodeServer.Handle()`'s response contract.

**Primary recommendation:** Add a `ReplicatedOp` readonly record struct and a seq-keyed `ConcurrentDictionary<long, ReplicatedOp>` log plus a broadcastable async "new op available" signal inside `KeyValueStore`, exposed as a single new method `IAsyncEnumerable<ReplicatedOp> FollowFromAsync(long fromSeqExclusive, CancellationToken ct)`. Each replica gets one `Channel<ReplicatedOp>` (capacity 256, `BoundedChannelFullMode.Wait`, per D-24), fed by a dedicated "producer" task consuming `FollowFromAsync` and drained by a dedicated "sender" task that writes `CacheRequest` frames onto a persistent `TcpClient` connection opened once at startup (D-22) — mirroring `CacheClient`'s connect pattern but without its response-correlation machinery, since no acks are needed in this phase.

## Architectural Responsibility Map

| Capability | Primary Tier | Secondary Tier | Rationale |
|------------|-------------|----------------|-----------|
| Op-log append (durable-for-process-lifetime, in-memory) | Database/Storage (in-process `KeyValueStore`) | — | D-26 locks the append as a side effect of `ApplyLocal`'s existing critical section; this is the system's only "storage" tier, there is no separate persistence layer |
| Per-replica backpressure/bounding | API/Backend (Primary process, one `Channel<T>` per replica) | — | REPL-02/REPL-03 are explicitly per-replica-isolated; this lives entirely inside the Primary process, no shared state between replicas' channels |
| Replicated-write transport | API/Backend (TCP, `CacheRequest` reused) | — | PROTO-02 — no new transport/schema tier; same wire format as client traffic |
| Replica apply (idempotent) | API/Backend (Replica's own `NodeServer`/`KeyValueStore`) | — | Already built in Phase 1 (`ApplyReplicated`) and Phase 2 (`NodeServer`); Phase 3 is the first real caller |
| Client-facing write ack latency | API/Backend (Primary's `Handle()`) | — | Must stay decoupled from the channel/socket tier per REPL-02's "never blocks the client's ack path" |

## Standard Stack

### Core
| Library | Version | Purpose | Why Standard |
|---------|---------|---------|---------------|
| `System.Threading.Channels` (`Channel<T>`, in-box since .NET Core 3.0) | Part of .NET 8 SDK 8.0.423 `[VERIFIED: dotnet --version in this repo's environment]` shared framework, no NuGet reference | Per-replica bounded queue with `Wait` backpressure (D-24) | Already the project's locked choice (CLAUDE.md, reused from Phase 2's fan-in response channel) |
| `System.Net.Sockets.TcpClient`/`NetworkStream` | BCL | Primary's outgoing connection to each Replica | Same type `CacheClient` already wraps; D-22 requires mirroring this exact pattern |
| `System.Collections.Concurrent.ConcurrentDictionary<long, ReplicatedOp>` | BCL | The shared, seq-keyed op log (D-26) | Lock-free concurrent reads while a single writer (under `_applyLocalLock`) appends — same thread-safety reasoning the file already uses for `_entries` |
| `System.Threading.Tasks.TaskCompletionSource<bool>` (replaceable-instance broadcast pattern) | BCL | "New op appended" wake-up signal consumed by N independent replica producers | See Architecture Patterns — a `SemaphoreSlim` doorbell only wakes one waiter per `Release()`; a TCS whose `Task` is awaited by multiple independent callers completes *all* of them on one `TrySetResult`, which is what "notify however many followers exist" needs without hardcoding replica count |
| `System.Runtime.CompilerServices.EnumeratorCancellation` | BCL | Lets `FollowFromAsync`'s `CancellationToken` parameter flow correctly through `IAsyncEnumerable<T>`/`await foreach` | Required attribute for any `async IAsyncEnumerable<T> Foo(..., CancellationToken ct)` method signature — omitting it silently breaks cancellation propagation |

### Supporting
No new supporting libraries. `MessageFraming`, `Messages.cs` (`CacheRequest`/`CacheResponse`/`Op`), and `NodePorts` are reused unmodified per the canonical refs.

### Alternatives Considered
| Instead of | Could Use | Tradeoff |
|------------|-----------|----------|
| `ConcurrentDictionary<long, ReplicatedOp>` keyed by seq for the op log | A raw `List<ReplicatedOp>` under the existing lock | **Rejected, not just an alternative** — a plain `List<T>` is not safe to read (even just by index/`Count`) from other threads while another thread calls `Add`, because `Add` can resize/replace the backing array; a concurrent reader can observe a torn/stale array reference. `ConcurrentDictionary` gives the same O(1) append+lookup with documented concurrent-read-during-write safety. See Common Pitfalls. |
| Replaceable-`TaskCompletionSource` broadcast signal for "new op available" | One `SemaphoreSlim(0)` doorbell per known replica (hardcoded to 2, since topology is fixed per `TOPO-V2-02`'s exclusion) | Valid, arguably simpler to explain in an interview ("two semaphores, one per replica, each `Release()`d on append"). Slightly less general (doesn't trivially support Phase 4 re-subscription on reconnect without also re-creating a semaphore), and requires `ApplyLocal` to know about both replicas by name instead of exposing one op-log API any follower (including a future Phase 4 reconnect) can call. Either is defensible; the TCS-broadcast approach is recommended because it keeps `KeyValueStore` replica-count-agnostic and is the shape Phase 4's reconnect/replay reuses directly. |
| Routing replicated writes by `Seq > 0` on the existing `CacheRequest`/`Handle()` path | A dedicated second port per replica for inbound replication traffic | Rejected — canonical_refs is explicit that "Phase 3's Primary dials these same constants directly" (`NodePorts.ReplicaB`/`ReplicaC`, i.e. the *existing* single port), and D-20 only defines three ports total. A second port per replica would also need its own listener/accept-loop wiring with no locked decision authorizing it. |
| Skipping the response write for replicated applies (no ack at all) | Primary's sender task drains and discards incoming bytes on its outgoing connection | Both solve the same unbounded-growth-on-the-replica-side problem (see Summary point 2). Skipping the response write is less code (no reader loop needed on the Primary's sender) and avoids ever writing/sending ack bytes that nobody needs; draining-and-discarding is more defensive (keeps `Handle()`'s "always exactly one response" contract uniform) but requires the Primary's sender to also run a background reader loop purely to `ReadMessageAsync` and throw results away. Recommend skipping the response write — less code, same correctness, and the project's line budget favors it.

**Installation:** None — every type used is already in the .NET 8 BCL and already referenced by `src/DistributedCache/DistributedCache.csproj` (no `PackageReference` changes needed).

**Version verification:** `dotnet --version` in this environment reports `8.0.423` `[VERIFIED: dotnet --version]`. `System.Threading.Channels` and `IAsyncEnumerable<T>`/`EnumeratorCancellation` have been part of the in-box BCL since .NET Core 3.0/C# 8 respectively — no separate package version to track.

## Package Legitimacy Audit

**Not applicable this phase.** Phase 3 introduces zero new `PackageReference` entries to either `.csproj` — every type (`Channel<T>`, `TcpClient`, `ConcurrentDictionary`, `TaskCompletionSource`, `IAsyncEnumerable`) is already in the .NET 8 BCL and already in use elsewhere in this codebase (Phase 1/2). `slopcheck`/registry verification is skipped because there is nothing to install.

**Packages removed due to slopcheck [SLOP] verdict:** none (n/a — no packages proposed)
**Packages flagged as suspicious [SUS]:** none (n/a)

## Architecture Patterns

### System Architecture Diagram

```
                     Client (CacheClient)
                             │ Set/Del (Seq=0, RequestId=N)
                             ▼
                  ┌─────────────────────┐
                  │  Primary NodeServer  │
                  │  .Handle(request)    │
                  └─────────┬────────────┘
                             │ ApplyLocal(op,key,value)
                             ▼
                  ┌─────────────────────────────┐
                  │   KeyValueStore (Primary)     │
                  │  _applyLocalLock critical     │
                  │  section:                     │
                  │   1. seq = ++_seqAllocator     │
                  │   2. Apply(...) -> _entries    │
                  │   3. _opLog[seq] = ReplicatedOp│  <-- new in Phase 3 (D-26)
                  │   4. advance LastAppliedSeq    │
                  │   5. signal "new op" broadcast │
                  └───────┬───────────┬────────────┘
                          │           │   (ack returns to client here --
                          │           │    nothing below this line is awaited
                          │           │    by the client's request handler)
          FollowFromAsync │           │ FollowFromAsync
          (cursor B)      │           │ (cursor C)
                          ▼           ▼
             ┌──────────────────┐ ┌──────────────────┐
             │ Producer task (B) │ │ Producer task (C) │   <-- D-25: exactly one
             │ awaits channel    │ │ awaits channel    │       producer per replica;
             │ .Writer.WriteAsync│ │ .Writer.WriteAsync│       ONLY this task ever
             │ (Wait-blocks here │ │ (Wait-blocks here │       blocks on a full channel
             │  when full)       │ │  when full)        │
             └─────────┬─────────┘ └─────────┬─────────┘
                       ▼                      ▼
             ┌──────────────────┐ ┌──────────────────┐
             │ Channel<Replicated│ │ Channel<Replicated│   <-- D-24: capacity 256,
             │ Op> capacity 256  │ │ Op> capacity 256   │       FullMode.Wait, named/
             │ (Replica B's)     │ │ (Replica C's)      │       fixed per replica
             └─────────┬─────────┘ └─────────┬─────────┘
                       ▼                      ▼
             ┌──────────────────┐ ┌──────────────────┐
             │ Sender task (B)   │ │ Sender task (C)   │   <-- drains channel,
             │ WriteMessageAsync │ │ WriteMessageAsync │       writes CacheRequest
             │ on persistent     │ │ on persistent      │       (Seq>0) over its own
             │ TcpClient → B     │ │ TcpClient → C       │       TcpClient; exits on
             └─────────┬─────────┘ └─────────┬─────────┘       failure (D-23)
                       ▼                      ▼
             ┌──────────────────┐ ┌──────────────────┐
             │ Replica B         │ │ Replica C          │
             │ NodeServer.Handle │ │ NodeServer.Handle  │   <-- routes Seq>0 Set/Del
             │ -> ApplyReplicated│ │ -> ApplyReplicated  │       to ApplyReplicated,
             │ (idempotent,      │ │ (idempotent,        │       skips response write
             │  no response sent)│ │  no response sent)  │       (avoids Pitfall below)
             └──────────────────┘ └──────────────────┘
```

### Recommended Project Structure
```
src/DistributedCache/
├── Storage/
│   └── KeyValueStore.cs        # + ReplicatedOp record, op log, FollowFromAsync (D-26)
├── Networking/
│   ├── NodeServer.cs           # Handle(): route Seq>0 Set/Del on a Replica to ApplyReplicated,
│   │                           #   skip response write for that case
│   ├── NodePorts.cs            # unchanged — reused as-is (D-22)
│   └── ReplicationSender.cs    # NEW: per-replica {producer task, sender task, Channel<T>,
│                                #   outgoing TcpClient}; exposes D-27's lag/full observability
└── Program.cs                  # bootstrap: Primary gets two ReplicationSenders (ReplicaB/C)
```

### Pattern 1: Seq-keyed op log with a broadcastable "new op" signal

**What:** A `readonly record struct ReplicatedOp(Op Op, string Key, string? Value, long Seq)` (same style as the existing `CacheEntry`), stored in a `ConcurrentDictionary<long, ReplicatedOp>` keyed by seq, appended inside `ApplyLocal`'s existing `_applyLocalLock` critical section. A single replaceable `TaskCompletionSource<bool>` field acts as a broadcast "something new is available" signal — every append calls `Interlocked.Exchange` to swap in a fresh TCS and completes the old one, which wakes *every* currently-awaiting follower in one call (unlike `SemaphoreSlim.Release()`, which wakes exactly one waiter per call — wrong for an unknown/growing number of followers).

**When to use:** Any time one writer needs to notify an arbitrary number of independent async readers that new data is available, without those readers consuming/removing the notification from each other.

**Example:**
```csharp
// Inside KeyValueStore — new field + new method, additive to existing ApplyLocal
private readonly ConcurrentDictionary<long, ReplicatedOp> _opLog = new();
private volatile TaskCompletionSource<bool> _opAvailable =
    new(TaskCreationOptions.RunContinuationsAsynchronously);

public long ApplyLocal(Op op, string key, string? value)
{
    if (op == Op.Get) throw new ArgumentOutOfRangeException(nameof(op));

    lock (_applyLocalLock)
    {
        var seq = ++_seqAllocator;
        Apply(op, key, value, seq);
        _opLog[seq] = new ReplicatedOp(op, key, value, seq);           // D-26 append
        var old = Interlocked.Exchange(
            ref _opAvailable, new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously));
        old.TrySetResult(true);                                        // wake all followers
        return seq;
    }
}

// Followed by any number of independent per-replica producer tasks:
public async IAsyncEnumerable<ReplicatedOp> FollowFromAsync(
    long fromSeqExclusive, [EnumeratorCancellation] CancellationToken ct)
{
    var cursor = fromSeqExclusive;
    while (true)
    {
        while (cursor < LastAppliedSeq)
        {
            cursor++;
            if (_opLog.TryGetValue(cursor, out var op)) yield return op;
        }

        var signal = _opAvailable;                 // snapshot BEFORE re-checking (avoids lost wakeup)
        if (cursor >= LastAppliedSeq)               // re-check after snapshot, not before
        {
            await signal.Task.WaitAsync(ct).ConfigureAwait(false);
        }
    }
}
```
Source: synthesized from this repo's own `KeyValueStore.ApplyLocal`/`LastAppliedSeq` (`src/DistributedCache/Storage/KeyValueStore.cs:80-97,67-72`) plus the standard .NET "replaceable TaskCompletionSource as an async broadcast event" idiom (community pattern, not an official MS doc page — see Sources, MEDIUM confidence).

**Lost-wakeup guard, explained:** snapshot `_opAvailable` into a local *before* the final re-check of `cursor < LastAppliedSeq`. If you snapshot *after* the check, an append that lands between the check and the snapshot would complete a *different* (newer) TCS than the one you end up awaiting, so you'd wait on a signal that already fired — just not the one you're holding — and hang until the *next* append. This is the classic producer/consumer "lost wakeup" race; the fix (check → snapshot → re-check → await) is a decades-old, well-documented technique for condition-variable-style signaling, applicable identically here.

### Pattern 2: Per-replica producer/sender pair over a named-capacity `Channel<T>`

**What:** Two cooperating tasks per replica. The **producer** calls `FollowFromAsync` from that replica's own cursor and `await`s `channel.Writer.WriteAsync(op, ct)` — this is the only call site that experiences `BoundedChannelFullMode.Wait`'s blocking (D-25). The **sender** independently drains `channel.Reader.ReadAllAsync(ct)` and writes each op as a `CacheRequest` onto the replica's persistent `TcpClient` connection; it exits (and stops draining) the moment the socket write fails (D-23), after which the channel fills up and the producer blocks — "disconnected" and "fully backpressured" become the same observable state, by construction, with no branching.

**When to use:** Whenever you need the backpressure signal (channel full) to be measured against a slow/dead *downstream I/O* boundary, not against how fast you can read from the upstream source — splitting "read the log" from "write the socket" into two tasks is what makes `channel.Reader.Count` meaningful (see Pattern 3) instead of always reading ~0.

**Example:**
```csharp
public sealed class ReplicationSender : IAsyncDisposable
{
    private readonly Channel<ReplicatedOp> _channel = Channel.CreateBounded<ReplicatedOp>(
        new BoundedChannelOptions(256)
        {
            FullMode = BoundedChannelFullMode.Wait,   // D-24
            SingleReader = true,                      // exactly one sender task reads
            SingleWriter = true                        // exactly one producer task writes (D-25)
        });

    private long _lastSentSeq;   // D-27 observability

    public long Lag(KeyValueStore primaryStore) => primaryStore.LastAppliedSeq - Interlocked.Read(ref _lastSentSeq);
    public bool IsChannelFull => _channel.Reader.CanCount && _channel.Reader.Count >= 256;

    public async Task RunProducerAsync(KeyValueStore primaryStore, CancellationToken ct)
    {
        await foreach (var op in primaryStore.FollowFromAsync(0, ct).ConfigureAwait(false))
        {
            await _channel.Writer.WriteAsync(op, ct).ConfigureAwait(false); // Wait-blocks here only
        }
    }

    public async Task RunSenderAsync(Stream outgoingStream, CancellationToken ct)
    {
        try
        {
            await foreach (var op in _channel.Reader.ReadAllAsync(ct).ConfigureAwait(false))
            {
                var request = new CacheRequest(op.Op, op.Key, op.Value, op.Seq, RequestId: 0);
                await MessageFraming.WriteMessageAsync(outgoingStream, request, ct).ConfigureAwait(false);
                Interlocked.Exchange(ref _lastSentSeq, op.Seq);
            }
        }
        catch (IOException) { /* D-23: connection failed -- task exits, channel stops draining */ }
        catch (ObjectDisposedException) { /* same -- socket closed */ }
    }
}
```
Source: synthesized from this repo's `CacheClient.ConnectAsync`/`SendAsync` connect pattern (`src/DistributedCache/Networking/CacheClient.cs:40-46`) plus `NodeServer.HandleConnectionAsync`'s existing single-writer-per-socket fan-in channel (`src/DistributedCache/Networking/NodeServer.cs:128-137`) and the official `Channel<T>`/`BoundedChannelFullMode` docs (see Sources).

### Pattern 3: D-27 observability via `ChannelReader.Count`

**What:** `ChannelReader<T>.Count` (and the companion `CanCount` bool) report the live number of buffered-but-undelivered items in a bounded channel `[VERIFIED: learn.microsoft.com/dotnet/api/system.threading.channels.channelreader-1.count]`. `Count`/`CanCount` are supported on `BoundedChannel<T>` (the type `Channel.CreateBounded<T>` returns) — always check `CanCount` first since not every channel implementation supports it (e.g. some unbounded variants don't).

**When to use:** Exactly D-27's ask — "this replica's channel is currently full" is `reader.CanCount && reader.Count >= capacity`; combined with `_lastSentSeq` vs `primaryStore.LastAppliedSeq`, this gives both halves of D-27 (a lag count and a full/not-full bool) with zero additional bookkeeping beyond what Pattern 2 already tracks.

**Example:**
```csharp
// Source: https://learn.microsoft.com/en-us/dotnet/api/system.threading.channels.channelreader-1.count
var depth = reader.CanCount ? reader.Count : -1; // -1 sentinel if counting unsupported
```

### Anti-Patterns to Avoid
- **Writing to a replica's channel from inside `ApplyLocal`'s lock (or from the client-facing `Handle()` path at all):** this is exactly the misread CONTEXT.md's `<specifics>` section calls out — "Any plan/implementation that has the client-facing `Handle()`/ack path itself calling a blocking `channel.Writer.WriteAsync` has misread this decision." The lock only ever touches the op-log dictionary and the broadcast signal, both synchronous and fast.
- **One task per write instead of one producer per replica:** this is D-25's named failure mode — it would accumulate one permanently-blocked task (plus its captured op) per write issued against a stuck replica, which is precisely the unbounded growth REPL-03 forbids, just moved from "channel contents" to "task count."
- **A raw `List<ReplicatedOp>` read without synchronization from a different thread than the appender:** see Common Pitfalls below.
- **Draining the Primary's own `_opLog`/channel with `Task.Delay`-based polling** instead of the broadcast-signal/`await foreach` pattern — this project already has a documented house rule against timing-based synchronization (CLAUDE.md, reinforced by every existing test file's "no `Thread.Sleep`" doc comments); the same discipline applies to production polling loops, not just tests.

## Don't Hand-Roll

| Problem | Don't Build | Use Instead | Why |
|---------|-------------|--------------|-----|
| Bounded per-replica queue with blocking backpressure | A hand-rolled `lock`+`Queue<T>`+`Monitor.Wait/Pulse` bounded buffer | `Channel.CreateBounded<T>(new BoundedChannelOptions(256) { FullMode = BoundedChannelFullMode.Wait })` | `Channel<T>` already implements exactly this semantic, async-natively (no thread-blocking), with `CancellationToken` support on both `WriteAsync`/`ReadAsync` — a hand-rolled version would need to re-derive all of that correctly under concurrency |
| "Wait until new data, then resume" signaling for an unknown/growing number of readers | A custom spin-loop or `Thread.Sleep`-based poll | The replaceable-`TaskCompletionSource` broadcast pattern (Pattern 1), or `SemaphoreSlim` per known-fixed-replica-count if you prefer the simpler hardcoded-2 version | Both are well-trodden; a hand-rolled polling loop adds latency *and* CPU burn, and is explicitly the kind of timing-based synchronization this project's conventions reject |
| Detecting "channel is full" / lag | Manual counters updated on every enqueue/dequeue | `ChannelReader<T>.Count`/`CanCount` | The channel already tracks this internally; a parallel manual counter can drift out of sync with the channel's real state under concurrent producer/sender activity |

**Key insight:** every piece of this phase's hard problem (bounded blocking queues, async wake-up signaling, concurrent read-while-write access to a log) already has a correct, tested BCL answer. The only genuinely new code is the *wiring* between them (what gets appended, who wakes up, who writes which socket) — not new synchronization primitives.

## Common Pitfalls

### Pitfall 1: `List<T>` torn reads from a concurrently-appending op log
**What goes wrong:** A reader thread calls `list[i]` or enumerates `list` while another thread calls `list.Add(...)`; if `Add` triggers an internal array resize mid-read, the reader can throw `IndexOutOfRangeException`, read a stale/partially-copied array, or (rarer) observe `Count` and the backing array out of sync.
**Why it happens:** `List<T>` provides no thread-safety guarantees at all — not even for "one writer, many readers," despite that pattern "mostly working" under light load, which makes it a classic intermittent-failure-in-CI bug.
**How to avoid:** Use `ConcurrentDictionary<long, ReplicatedOp>` keyed by seq instead — documented as safe for concurrent reads during a write to a *different* key, which is exactly this access pattern (one writer appending new seqs under a lock, N readers calling `TryGetValue` for already-published seqs).
**Warning signs:** Flaky `IndexOutOfRangeException`/`ArgumentOutOfRangeException` in replication-related tests that don't reproduce consistently, especially under the stress-style multi-task test pattern this repo already uses in `KeyValueStoreConcurrencyTests.cs`.

### Pitfall 2: Lost wakeup on the broadcast "new op" signal
**What goes wrong:** A follower checks "am I caught up?", finds yes, then — before it starts awaiting the signal — a new op is appended and the *old* signal instance is completed. If the follower then grabs a reference to the *replaced* (new, not-yet-completed) signal and awaits that, it never wakes up for the op it just missed; it hangs until the *next* append, which may be seconds or never (in a quiet cache) later.
**Why it happens:** Classic check-then-wait race, inherent to any "poll a condition, then wait for change" pattern without a careful ordering of the check/snapshot/re-check steps.
**How to avoid:** Snapshot the current signal instance *before* the final re-check of the caught-up condition (see Pattern 1's `FollowFromAsync` example) — check, snapshot, re-check, *then* await the snapshot.
**Warning signs:** A replica test asserting "catches up within N seconds" that occasionally times out even though the write definitely happened — intermittent, load-dependent, and easy to misdiagnose as "just needs a longer timeout."

### Pitfall 3: Holding `_applyLocalLock` across anything that could block
**What goes wrong:** If the op-log append or the broadcast-signal swap is changed later to do anything async/blocking (e.g. accidentally awaiting inside the lock, or calling something that itself tries to acquire a different lock held elsewhere), `ApplyLocal`'s lock — which every client write passes through — becomes a point where one slow write can stall every other write on the Primary.
**Why it happens:** Easy to introduce accidentally when "just adding one more line" to an existing critical section without re-verifying it's still pure, in-memory, and non-blocking.
**How to avoid:** Keep the op-log append (`_opLog[seq] = ...`) and the TCS swap (`Interlocked.Exchange` + `TrySetResult`) exactly as fast/synchronous as the existing `Apply(...)` call and `LastAppliedSeq` advance already are — no `await`, no I/O, no calls into the channel/socket layer from inside this lock.
**Warning signs:** Any code review diff that adds a call from inside `lock (_applyLocalLock)` into `ReplicationSender`, a `Channel<T>`, or a `Stream` should be rejected on sight.

### Pitfall 4: Unbounded ack buildup on the Replica's existing per-connection response channel
**What goes wrong:** (See Summary point 2.) If the Replica's `Handle()` still writes a `CacheResponse` into its per-connection fan-in channel for every replicated apply, and the Primary's sender never reads anything back on that same connection, those responses queue up in the *existing Phase-2 unbounded channel* (`Channel.CreateUnbounded<CacheResponse>` in `NodeServer.HandleConnectionAsync`) forever once the TCP send window closes — reintroducing, on the Replica side, exactly the unbounded-memory-growth failure REPL-03 is written to prevent on the Primary side.
**Why it happens:** Phase 2's response channel was built before Phase 3's one-way replication traffic existed, and its "always respond, D-16" contract was correct for client traffic but was never evaluated against a sender that intentionally never reads.
**How to avoid:** For a replicated apply (`Seq > 0` on a non-primary connection), skip the response-channel write entirely rather than enqueueing an ack nobody will read. Confirm this doesn't break any assertion that "every request gets exactly one response" — that invariant should now read "every *client* request gets exactly one response."
**Warning signs:** A long-running replication stress test where the Replica process's memory climbs steadily even though its *own* `KeyValueStore`/channel capacities are all bounded — the leak is on the unread *response* side of the connection, not the data side.

### Pitfall 5: Testing backpressure with `Task.Delay`/`Thread.Sleep` instead of a deterministic gate
**What goes wrong:** A test tries to "pause" a replica's consumer by sleeping inside a fake slow handler, then asserts the channel filled up — this is flaky under CI load (sleep duration vs. actual channel-fill rate race) and directly violates this project's own established convention.
**Why it happens:** Seems like the obvious way to "simulate slow" without realizing a deterministic gate is just as easy to wire.
**How to avoid:** Add an injectable hook on the sender task — e.g. `public Func<CancellationToken, Task>? BeforeSend { get; set; }` — mirroring `NodeServer.BeforeHandle` (already in this codebase, `src/DistributedCache/Networking/NodeServer.cs:65`) and `DribbleStream`'s "deterministic instead of timing-based" doc-comment convention (`tests/DistributedCache.Tests/DribbleStream.cs:1-13`). A test sets this hook to `_ => uncompletedTcs.Task`, fills the channel with real writes until it observes `IsChannelFull`, asserts the Primary's ack latency and the *other* replica's delivery are unaffected, then completes the TCS to let the paused sender resume and verifies catch-up — all without a single sleep.
**Warning signs:** Any new test file in this phase containing `Task.Delay` or `Thread.Sleep` outside of a `CancellationTokenSource` deadlock-guard constructor argument (the one sanctioned use, per `NodeServerTests.cs`'s existing convention).

## Code Examples

### Routing a replicated write on a Replica (the `[ASSUMED]` mechanism from Summary point 1)
```csharp
// src/DistributedCache/Networking/NodeServer.cs -- Handle(), modified
private CacheResponse? Handle(CacheRequest request) // now nullable: null means "no response"
{
    if (request.Op == Op.Get)
    {
        return _store.TryGetEntry(request.Key, out var entry)
            ? new CacheResponse(ResponseStatus.Ok, entry.Value, entry.Seq, request.RequestId)
            : new CacheResponse(ResponseStatus.NotFound, null, 0, request.RequestId);
    }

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
The caller in `HandleConnectionAsync`'s per-request dispatch task must be updated to skip the `responses.Writer.WriteAsync(...)` call when `Handle(...)` returns `null`.
Source: derived from `src/DistributedCache/Networking/NodeServer.cs:230-249` (existing `Handle` method), reasoning explained in Summary.

### Bootstrapping two `ReplicationSender`s from `Program.cs`
```csharp
// Primary only -- Replicas never create a ReplicationSender in Phase 3 (no reconnect loop, D-22)
var replicaB = new ReplicationSender();
var replicaC = new ReplicationSender();

var tcpB = new TcpClient();
await tcpB.ConnectAsync(IPAddress.Loopback, NodePorts.ReplicaB);
tcpB.NoDelay = true; // same reasoning as CacheClient.ConnectAsync

_ = Task.Run(() => replicaB.RunProducerAsync(primary.Store, cts.Token));
_ = Task.Run(() => replicaB.RunSenderAsync(tcpB.GetStream(), cts.Token));
// ... mirrored for ReplicaC
```
Source: mirrors `CacheClient.ConnectAsync`'s connect/`NoDelay` pattern (`src/DistributedCache/Networking/CacheClient.cs:40-46`); no reconnect loop per D-22.

## State of the Art

| Old Approach | Current Approach | When Changed | Impact |
|--------------|------------------|---------------|--------|
| `BlockingCollection<T>` for producer/consumer buffering | `System.Threading.Channels.Channel<T>` | In-box since .NET Core 3.0 (2019) | Already reflected in this project's locked stack choice; no action needed, just confirming no drift in training knowledge |

**Deprecated/outdated:** None relevant to this phase — everything used is current, in-box .NET 8 BCL.

## Assumptions Log

| # | Claim | Section | Risk if Wrong |
|---|-------|---------|-----------------|
| A1 | A Replica routes a `Set`/`Del` to `ApplyReplicated` instead of `NotPrimary` when `request.Seq > 0`, with no new message type/field | Summary point 1, Code Examples | If wrong, the planner needs a different routing signal (e.g. a connection-level flag set at accept time, or a tiny Phase-3-scoped handshake byte) — this changes `NodeServer`'s connection-handling shape more invasively than the proposed one-line branch |
| A2 | A replicated apply should skip the response-channel write entirely rather than sending back an ack the Primary discards | Summary point 2, Pitfall 4, Code Examples | If wrong (e.g. if DESIGN.md/the interview conversation wants acks reserved for future `REPL-V2-01` groundwork even in v1), the Primary's sender instead needs its own background reader loop draining-and-discarding responses, which is a different (slightly larger) implementation shape |
| A3 | The op log lives as a `ConcurrentDictionary<long, ReplicatedOp>` inside `KeyValueStore`, exposed via `FollowFromAsync`, rather than a `List<T>` or an externally-injected log type | Standard Stack, Pattern 1 | Low risk — this is purely an internal data-structure choice behind a method signature; even if the planner picks a different concrete structure, the `List<T>` torn-read risk (Pitfall 1) should still be avoided |
| A4 | A replaceable-`TaskCompletionSource` broadcast signal (not per-replica `SemaphoreSlim`) is the wake-up mechanism for `FollowFromAsync` | Standard Stack (Alternatives Considered), Pattern 1 | Low-medium risk — purely an implementation-shape choice; the `SemaphoreSlim`-per-known-replica alternative is explicitly documented as equally valid and simpler to explain, so this is a reasonable fallback if the TCS pattern feels too clever for the interview conversation |

**If this table is empty:** N/A — see rows above; two of the four (A1, A2) materially affect `NodeServer.Handle()`'s shape and should be confirmed/locked by the planner (or raised back to discuss-phase) before implementation, not treated as settled fact.

## Open Questions

1. **Should A1's `Seq > 0` routing rule be hardened against a misbehaving/test client that manually sends a nonzero `Seq` on a `Set`/`Del` directly to a Replica's port?**
   - What we know: `CacheClient` (the only sanctioned client in this project, per D-18) always sends `Seq == 0` for `Set`/`Del`. `NodeServerTests.cs` already shows a precedent for constructing a raw `CacheRequest` directly with an arbitrary `Seq` value (bypassing `CacheClient`) for white-box testing.
   - What's unclear: whether any future Phase 6 stress/adversarial test intentionally sends a raw `CacheRequest(Op.Set, ..., Seq: 5, ...)` straight to a Replica's port as a "hostile client" scenario, which under A1's rule would be silently accepted-and-applied instead of rejected as `NotPrimary`.
   - Recommendation: document this as a known, accepted simplification in DESIGN.md if A1 is adopted ("a client that spoofs a nonzero Seq to a Replica is indistinguishable from a replicated write in v1 — no authentication/connection-identity exists, consistent with the assignment's explicit security exclusions") rather than adding complexity to rule it out.

2. **Exactly where does `ReplicationSender` get constructed/owned — inside `Program.cs` directly, or as a field the `NodeServer` constructor takes for the Primary role only?**
   - What we know: `NodeServer` today has no concept of "the other two nodes" at all (Program.cs wires three independent instances with zero cross-references, per the Integration Points note in 03-CONTEXT.md).
   - What's unclear: whether the cleanest ownership is a new field on `NodeServer` (only populated when `isPrimary == true`) or a wholly separate type `Program.cs` wires up alongside the three `NodeServer`s, never touching `NodeServer` itself.
   - Recommendation: keep `NodeServer` unchanged in shape (just the `Handle`/response-skip tweak from A1/A2) and let `Program.cs` own the two `ReplicationSender` instances directly, passing `primary.Store` into each — this keeps `NodeServer`'s existing, already-tested shape stable and treats replication as an add-on wired at the bootstrap layer, matching how `CacheClient` is already a free-standing collaborator rather than something `NodeServer` constructs internally.

## Environment Availability

| Dependency | Required By | Available | Version | Fallback |
|------------|------------|-----------|---------|-----------|
| .NET 8 SDK | All of Phase 3's code (BCL-only) | Yes `[VERIFIED: dotnet --version]` | 8.0.423 | — |
| `System.Threading.Channels` | Per-replica bounded queues | Yes — in-box, part of the SDK's shared framework | n/a (no package version) | — |

**Missing dependencies with no fallback:** none.
**Missing dependencies with fallback:** none.

## Validation Architecture

### Test Framework
| Property | Value |
|----------|-------|
| Framework | xUnit 2.5.3 `[VERIFIED: tests/DistributedCache.Tests/DistributedCache.Tests.csproj]`, Microsoft.NET.Test.Sdk 17.8.0 |
| Config file | none (no `xunit.runner.json`) — defaults apply |
| Quick run command | `dotnet test --filter "Category!=Stress"` |
| Full suite command | `dotnet test` |

### Phase Requirements → Test Map
| Req ID | Behavior | Test Type | Automated Command | File Exists? |
|--------|----------|-----------|---------------------|---------------|
| REPL-01 | Both Replicas eventually apply a Primary SET/DEL over their own persistent connection | integration | `dotnet test --filter FullyQualifiedName~ReplicationTests` | ❌ Wave 0 — new file needed |
| REPL-02 | Filling one replica's channel (via the `BeforeSend` gate) doesn't block the Primary's ack, the other replica's delivery, or local GETs | integration (deterministic gate, no sleep) | `dotnet test --filter FullyQualifiedName~ReplicationBackpressureTests` | ❌ Wave 0 — new file needed |
| REPL-03 | A disconnected/backpressured replica's channel stays at its fixed capacity (256) — assert via `IsChannelFull`/`Count`, not memory profiling | integration | `dotnet test --filter FullyQualifiedName~ReplicationBackpressureTests` | ❌ Wave 0 — new file needed |

### Sampling Rate
- **Per task commit:** `dotnet test --filter "Category!=Stress"` (excludes the existing slow `KeyValueStoreConcurrencyTests` stress theory, keeps the loop fast)
- **Per wave merge:** `dotnet test` (full suite, including the `[Collection("NodeCluster")]`-serialized socket tests — D-21 still applies to any new Phase 3 test class)
- **Phase gate:** Full suite green before `/gsd:verify-work`

### Wave 0 Gaps
- [ ] A new test file (e.g. `tests/DistributedCache.Tests/ReplicationTests.cs`) covering REPL-01 — happy-path convergence after a SET/DEL
- [ ] A new test file (e.g. `tests/DistributedCache.Tests/ReplicationBackpressureTests.cs`) covering REPL-02/REPL-03 — needs the `BeforeSend` deterministic gate (Pitfall 5) added to whatever sender type is built
- [ ] Both new test files must carry `[Collection("NodeCluster")]` per D-21 (reusing `NodeClusterFixture`/`NodeClusterCollection` as-is — no new test infrastructure type needed, per canonical_refs)
- [ ] `NodeClusterFixture` likely needs a small extension to also start/expose each Primary's two `ReplicationSender`s (or whatever bootstrap wiring Program.cs ends up using) so tests can reach `IsChannelFull`/`Lag` without duplicating Program.cs's wiring — flag this for the planner, not fully specified here since it depends on A2's resolution

## Security Domain

**`security_enforcement`** is not explicitly set to `false` in `.planning/config.json`, so this section is included per the researcher instructions — but CLAUDE.md and `.planning/PROJECT.md` both explicitly and repeatedly exclude TLS/authentication from this entire project's scope ("No TLS, no authentication — explicitly out of scope," per the assignment itself). Phase 3 adds no new attack surface beyond what Phase 2 already has (another loopback-only, unauthenticated TCP connection) — there is no new security control to add here; this is a deliberate, already-locked project-wide simplification, not an oversight specific to this phase.

### Applicable ASVS Categories
| ASVS Category | Applies | Standard Control |
|----------------|---------|---------------------|
| V2 Authentication | No | Explicitly out of scope project-wide (CLAUDE.md, PROJECT.md) |
| V3 Session Management | No | No sessions — connection-per-client, loopback only |
| V4 Access Control | Partial | The only "access control" in this system is the `NotPrimary` write-rejection on Replicas (D-13/D-14); A1's `Seq > 0` routing (Open Question 1) is the one place this phase's design decision intersects with "who is allowed to write" — see that question's recommendation to document it as an accepted v1 simplification rather than add real connection-identity checks |
| V5 Input Validation | Yes (unchanged) | Already covered by `MessageFraming`'s frame-size guard (D-07) and `ProtocolException` handling (Phase 1) — Phase 3 reuses this unmodified |
| V6 Cryptography | No | No TLS, explicitly out of scope project-wide |

### Known Threat Patterns for this stack
| Pattern | STRIDE | Standard Mitigation |
|---------|--------|------------------------|
| A client spoofing a nonzero `Seq` to a Replica to have a write silently applied instead of rejected (Open Question 1) | Spoofing/Tampering | Accepted and documented as an out-of-scope simplification in DESIGN.md — this project has no connection-identity/authentication mechanism anywhere, consistent with the assignment's explicit exclusions; not something Phase 3 should attempt to fix in isolation |
| Unbounded memory growth from an unread ack stream (Pitfall 4) — technically a Denial-of-Service vector if deliberately exploited, though no external attacker model applies on loopback-only traffic | Denial of Service | Skip the response write for replicated applies (A2) — removes the vector entirely rather than mitigating it |

## Sources

### Primary (HIGH confidence)
- https://learn.microsoft.com/en-us/dotnet/core/extensions/channels — `Channel<T>`/`BoundedChannelFullMode.Wait` semantics
- https://learn.microsoft.com/en-us/dotnet/api/system.threading.channels.channelreader-1.count — `ChannelReader<T>.Count`/`CanCount` availability on bounded channels
- https://learn.microsoft.com/en-us/dotnet/api/system.threading.semaphoreslim.-ctor — `SemaphoreSlim(int initialCount)` implicit `maxCount = int.MaxValue` (used only to ground the rejected `SemaphoreSlim`-doorbell alternative in Alternatives Considered)
- This repository's own Phase 1/2 source: `src/DistributedCache/Storage/KeyValueStore.cs`, `src/DistributedCache/Networking/NodeServer.cs`, `src/DistributedCache/Networking/CacheClient.cs`, `src/DistributedCache/Networking/NodePorts.cs`, `src/DistributedCache/Protocol/Messages.cs`, `src/DistributedCache/Protocol/MessageFraming.cs`
- This repository's own Phase 1/2 planning docs: `.planning/phases/01-wire-protocol-in-memory-store/01-CONTEXT.md`, `.planning/phases/02-node-listeners-primary-writes-local-reads/02-CONTEXT.md`, `02-PATTERNS.md`, `02-RESEARCH.md`
- This repository's own test infrastructure: `tests/DistributedCache.Tests/NodeClusterFixture.cs`, `NodeClusterCollection.cs`, `KeyValueStoreConcurrencyTests.cs`, `DribbleStream.cs`, `PrimaryWriteTests.cs`, `ReplicaRejectsWritesTests.cs`, `NodeServerTests.cs`

### Secondary (MEDIUM confidence)
- The "replaceable `TaskCompletionSource` as a broadcastable async signal" pattern is a well-established community idiom (seen across multiple .NET async-programming write-ups, e.g. Stephen Toub-style "build your own AsyncManualResetEvent" articles) rather than something documented on a single canonical MS Learn page — flagged MEDIUM, cross-checked only against general async/await semantics (TCS continuations run for every awaiter of a completed `Task`, which is a documented, stable `Task`/`TaskCompletionSource` guarantee, not specific to this pattern)

### Tertiary (LOW confidence)
- None used as the basis for any stated recommendation — all architecture recommendations above are either directly backed by this repo's own locked decisions (D-22–D-27) or by the Primary-source `Channel<T>`/`ChannelReader` docs.

## Metadata

**Confidence breakdown:**
- Standard stack: HIGH — zero new packages, every type already verified in-box and already used elsewhere in this exact repo
- Architecture (D-22–D-27 locked portions): HIGH — directly from CONTEXT.md, cross-checked against existing code
- Architecture (op-log structure, wake-up signal, Seq-routing, ack-suppression — A1-A4): MEDIUM — internally consistent, grounded in reading this repo's actual code and requirements, but these are this session's own derivations, not independently re-verified against an external authority, and are explicitly flagged for planner/discuss-phase confirmation
- Pitfalls: MEDIUM-HIGH — Pitfalls 1/2/3/5 are general, well-established concurrency/testing knowledge directly applicable here; Pitfall 4 is a genuinely novel finding specific to this codebase's Phase 2 code, not externally verified beyond re-reading `NodeServer.HandleConnectionAsync`'s existing `Channel.CreateUnbounded` call

**Research date:** 2026-12-13
**Valid until:** 30 days (stable BCL APIs; the project-specific architectural assumptions (A1-A4) should be re-validated at discuss-phase/plan-check time regardless of elapsed time, since they're derived from this session's reading, not a time-sensitive external fact)
