# Architecture Research

**Domain:** 3-node primary-replica in-memory TCP cache (single process, C#/.NET take-home)
**Researched:** 2026-12-13
**Confidence:** HIGH (framing, bounded-channel backpressure, sequence-token read-your-writes are all well-established, verifiable patterns; specifics below are tailored to the ~400-600 line budget, not generic distributed-systems theory)

## Standard Architecture

### System Overview

```
┌───────────────────────────────────────────────────────────────────────┐
│                         Single .NET Process                           │
│                                                                         │
│   ┌──────────────┐        ┌──────────────┐        ┌──────────────┐    │
│   │   Node A      │        │   Node B      │        │   Node C      │    │
│   │   (Primary)   │        │   (Replica)   │        │   (Replica)   │    │
│   │               │        │               │        │               │    │
│   │ Client Listener│       │ Client Listener│       │ Client Listener│   │
│   │  (SET/DEL/GET)│        │   (GET only)  │        │   (GET only)  │   │
│   │               │        │               │        │               │    │
│   │ KeyValueStore  │       │ KeyValueStore  │       │ KeyValueStore  │   │
│   │ (local, authoritative)│ │ (local, derived)│      │ (local, derived)│  │
│   │               │        │       ▲       │        │       ▲       │    │
│   │ ReplicationSession(B)──┼────────┘       │        │       │       │    │
│   │ ReplicationSession(C)──┼────────────────┼────────┘       │       │    │
│   │ (bounded outbound queue│        ReplicationClient task   │       │    │
│   │  + replay log/snapshot)│        (connects out to A,      │       │    │
│   │               │        │         applies idempotently,  │       │    │
│   │ Replication    │        │         reconnect+resync)      │       │    │
│   │  Listener      │◄──────────────────────────────────────┘        │    │
│   └──────┬────────┘        └──────────────┘        └──────────────┘    │
│          │ TCP (loopback)                                              │
└──────────┼──────────────────────────────────────────────────────────────┘
           │
   ┌───────▼────────┐
   │  CacheClient    │  (thin class: Connect/Set/Del/Get, tracks last write seq
   │  (used by tests)│   as the client's "session token" for read-your-writes)
   └────────────────┘
```

Three logical nodes, three TCP ports, one process. Only Node A exposes write behavior; all three expose `GET`. Replication is a second, independent TCP channel per replica, separate from the client-facing channel.

### Component Responsibilities

| Component | Responsibility | Typical Implementation |
|-----------|----------------|------------------------|
| `Protocol` (wire format/framing) | Defines message types (`Set`, `Del`, `Get`, `Ack`, `Op` for replication, `Hello`, `Snapshot`) and length-prefixed read/write over any `Stream` | 4-byte big-endian length prefix + JSON (or similar) payload; shared by client, server, and replication code so nothing re-implements framing |
| `KeyValueStore` | Thread-safe in-memory key/value store; tracks `LastAppliedSeq`; exposes an idempotent `Apply(seq, op)` so duplicate re-delivery is a no-op | `ConcurrentDictionary<string,string>` + an `Interlocked`/`volatile long` sequence counter; no networking knowledge at all |
| `PrimaryNode` (client-facing listener + handler) | Accepts client TCP connections; for `SET`/`DEL`: assigns the next global sequence number, applies to local store, fans the operation out to every `ReplicationSession`, then acks the client; for `GET`: reads local store directly | One `TcpListener`, one handler loop per accepted client socket |
| `ReplicaNode` (client-facing listener + handler) | Accepts client TCP connections for `GET` only (reject or redirect writes); serves from local `KeyValueStore`, honoring an optional "min sequence" the client presents | Same listener/handler shape as `PrimaryNode`, minus the write path |
| `ReplicationSession` (lives on the Primary, one per replica) | Owns a **bounded** outbound queue of operations for one replica, a dedicated writer task that drains it over that replica's TCP stream, and the in-memory replay log/snapshot logic used on reconnect | `System.Threading.Channels.Channel<Operation>` (bounded capacity) + a background `Task` per replica |
| `ReplicationClient` (lives on each Replica) | Connects out to the Primary's replication endpoint, sends `Hello{lastAppliedSeq}`, then loops reading `Op`/`Snapshot` messages and applying them idempotently; on disconnect, retries with backoff and re-sends `Hello` on reconnect | A background `Task` started at node startup, independent of the client-facing listener |
| `CacheClient` | Thin class used directly by tests: `Set`/`Del` against the Primary's address, `Get` against any node's address; tracks the sequence number returned by its last write and can pass it as a "read-your-writes" token on subsequent `Get` calls | Wraps a `TcpClient` per target node, built entirely on `Protocol` |

**Why this split:** `Protocol` and `KeyValueStore` are pure, dependency-free, and unit-testable in isolation before any socket exists. `PrimaryNode`/`ReplicaNode` are the only components that touch `TcpListener`. `ReplicationSession`/`ReplicationClient` are the only components that know replication is happening at all — neither the client-facing handler nor the store needs to know whether it's running on the Primary or a Replica beyond "do I have a write path."

## Recommended Project Structure

```
src/
├── Protocol/
│   └── Protocol.cs          # message types, length-prefixed Read/WriteAsync(Stream)
├── Store/
│   └── KeyValueStore.cs     # Set/Delete/Get, LastAppliedSeq, idempotent Apply(seq, op)
├── Node/
│   ├── Node.cs               # shared bootstrap: client-facing TcpListener + accept loop
│   ├── PrimaryNode.cs         # write path, sequence assignment, fan-out to ReplicationSessions
│   └── ReplicaNode.cs         # read-only client path + hosts ReplicationClient
├── Replication/
│   ├── ReplicationSession.cs  # primary-side: bounded Channel<Operation>, writer task, replay/snapshot
│   └── ReplicationClient.cs   # replica-side: connect, Hello, apply loop, reconnect/backoff
├── Client/
│   └── CacheClient.cs         # thin test-facing client (Set/Del/Get, session token tracking)
└── Program.cs                 # wires up 3 Node instances on 3 loopback ports in one process

tests/
└── CacheTests.cs              # 3-5 behavioral tests
```

### Structure Rationale

- **Protocol/ and Store/ first:** both are pure and have zero dependency on sockets, so they can be fully unit-tested before any networking code exists — this is also the correct build order (see below).
- **Node/ split by role, not duplicated:** `PrimaryNode` and `ReplicaNode` share the same client-facing accept-loop shape (factored into `Node.cs`) but diverge only in whether writes are accepted locally — avoids copy-pasting the listener loop three times.
- **Replication/ isolated from Node/:** keeps the one genuinely tricky subsystem (bounded queues, replay, idempotent apply, reconnect) in its own pair of files so it can be reasoned about and tested independently of "is this the primary's listener or a replica's listener."
- **One flat `Program.cs`:** per the assignment's single-process constraint, there's no process orchestration to build — `Program.cs` just constructs three `Node` objects bound to three ports and starts them.

This fits comfortably inside the 400-600 line target: `Protocol.cs` ~80-120 lines, `KeyValueStore.cs` ~60-90, `Node.cs`+`PrimaryNode.cs`+`ReplicaNode.cs` ~150-200 combined, `ReplicationSession.cs`+`ReplicationClient.cs` ~120-180 combined, `CacheClient.cs` ~60-100, `Program.cs` ~30-50.

## Architectural Patterns

### Pattern 1: Length-prefixed framing over a shared `Protocol` module

**What:** Every message sent on any TCP stream (client↔node, primary↔replica) is `[4-byte length][payload bytes]`. A single pair of `WriteMessageAsync(Stream, T)` / `ReadMessageAsync(Stream)` helpers is used everywhere — client requests, node responses, and replication operations.
**When to use:** Always, for any raw-TCP protocol — TCP is a byte stream with no message boundaries, and a single `Read()` is not guaranteed to return one logical message or even a whole one. (Confirmed pattern: see Stephen Cleary's "Message Framing" — a 4-byte length prefix read into a fixed buffer until full, then the payload read until the declared length is reached.)
**Trade-offs:** Slightly more code than "just write JSON and hope it arrives in one packet," but this is the actual bug (partial reads, coalesced writes) the assignment is testing for. Also must cap maximum declared message length to avoid an `OutOfMemoryException` from a malformed/garbage length prefix.

**Example:**
```csharp
public static async Task WriteMessageAsync(Stream s, byte[] payload, CancellationToken ct)
{
    var header = BitConverter.GetBytes(payload.Length); // fixed, documented byte order
    await s.WriteAsync(header, ct);
    await s.WriteAsync(payload, ct);
}

public static async Task<byte[]> ReadMessageAsync(Stream s, CancellationToken ct)
{
    var header = await ReadExactAsync(s, 4, ct);
    int len = BitConverter.ToInt32(header);
    if (len < 0 || len > MaxMessageSize) throw new ProtocolException("bad length");
    return await ReadExactAsync(s, len, ct);
}
```

### Pattern 2: Bounded per-replica queue with replay-or-snapshot catch-up (backpressure + convergence)

**What:** Each `ReplicationSession` on the Primary owns one bounded `Channel<Operation>` (e.g. capacity 256-1024). The Primary's write path does a non-blocking `TryWrite` into each replica's channel after applying locally — it never blocks the client-facing write on a slow/dead replica. A dedicated per-replica task drains the channel and writes framed `Op` messages to that replica's socket. On connect/reconnect, the replica sends `Hello{lastAppliedSeq}`; the Primary either replays its in-memory operation log from `lastAppliedSeq+1` (if still available) or, if that point has already fallen out of the retained log/queue, sends a full `Snapshot` of the current store instead.
**When to use:** Any primary→follower push replication where the primary must stay available and bounded in memory even if a follower is slow or disconnected.
**Trade-offs:** Decouples the Primary entirely from replica liveness (good — satisfies "safe concurrency + bounded backpressure" and "the primary never blocks on a replica"), but means a lagging replica can serve stale reads for a window. That's acceptable here because the assignment's read-your-writes guarantee is about *the writer's own session*, not "all nodes see all writes instantly" — see Pattern 3.

**Example:**
```csharp
// Primary write path, after local apply:
foreach (var session in replicationSessions)
{
    if (!session.Outbound.Writer.TryWrite(op))
        session.MarkBehind(); // don't block; queue full -> needs resync, not a primary stall
}
```

### Pattern 3: Sequence-token read-your-writes (no sync replica ack required)

**What:** Every write is assigned a globally monotonic sequence number by the Primary at commit time (`Interlocked.Increment`). The Primary acks the client with that sequence number immediately after the *local* apply — it does **not** wait for any replica to acknowledge receipt or apply. The client (`CacheClient`) remembers the highest sequence number from its own writes and can present it as a "min sequence" on a subsequent `Get`. Any node serving a `Get` with a min-sequence requirement compares it against its own `KeyValueStore.LastAppliedSeq`: if already caught up, serve immediately; if not, wait briefly (bounded timeout, signaled when `LastAppliedSeq` advances) for replication to catch up, then serve; if the timeout elapses, return an explicit "not caught up" signal rather than silently serving stale data.
**When to use:** Any system that replicates asynchronously but still needs to offer read-your-writes to the writer without round-tripping every write through every replica first (which would make the Primary's write latency dependent on the slowest replica — directly contradicting Pattern 2's goal of making the Primary resilient to a stalled/dead replica).
**Trade-offs:** Read-your-writes is scoped to "client presents its own last-seen sequence" — it is a session-level guarantee, not a global linearizability guarantee across all clients. This must be stated explicitly in DESIGN.md as the deliberate design choice. (Confirmed as an established, named pattern: Cosmos DB's session-token consistency and write-position/LSN-token read-your-writes designs both work this way — client carries a causal token, server compares it against local applied position, no inter-node coordination needed per read.)

**Example:**
```csharp
// Client side
long lastWriteSeq = 0;
async Task SetAsync(string k, string v) => lastWriteSeq = await primary.SendSet(k, v); // returns seq

async Task<string?> GetAsync(string k, bool readYourWrites = true)
    => await targetNode.SendGet(k, minSeq: readYourWrites ? lastWriteSeq : 0);

// Node side (any role)
async Task<Response> HandleGet(string key, long minSeq)
{
    if (!await store.WaitForSeqAsync(minSeq, timeout: TimeSpan.FromMilliseconds(250)))
        return Response.NotCaughtUp();
    return Response.Value(store.Get(key));
}
```

## Data Flow

### Write Flow (SET/DEL)

```
CacheClient.Set(k,v)
    │  (TCP, client-facing channel, Primary only)
    ▼
PrimaryNode handler
    │  1. seq = Interlocked.Increment(globalSeq)
    │  2. store.Apply(seq, Set(k,v))         ← local apply, authoritative, happens FIRST
    │  3. foreach replica: session.Outbound.TryWrite(Op{seq,k,v})   ← async, non-blocking, fire-and-forget
    │  4. respond Ack{seq} to client           ← client sees its write "done" here
    ▼
CacheClient records lastWriteSeq = seq        ← this IS the read-your-writes token

(in background, independently, per replica)
ReplicationSession writer task
    → sends Op{seq,k,v} over replication TCP stream to Replica
         ▼
    ReplicationClient on Replica reads Op
         → if seq <= store.LastAppliedSeq: skip (idempotent — handles redelivery)
         → else: store.Apply(seq, Set(k,v)); store.LastAppliedSeq = seq
```

**Key implication:** The Primary acks the client **before** any replica has applied the write. Replication is asynchronous/fire-and-forget from the write path's point of view. This means read-your-writes is **not** achieved by waiting for replica acks — it is achieved purely by the client carrying its own `lastWriteSeq` forward and any node (replica or primary) honoring a "don't serve me data older than seq X" check on read. This is the single most important design decision in the system and must be stated plainly in DESIGN.md: writes are fast and decoupled from replica health; the read path is what enforces the guarantee.

### Read Flow (GET)

```
CacheClient.Get(k)  — presents lastWriteSeq as minSeq (0 if the client never wrote, or doesn't care)
    │  (TCP, client-facing channel, any node: Primary, B, or C)
    ▼
Node handler (shared by Primary and Replica paths)
    │  if minSeq == 0 or store.LastAppliedSeq >= minSeq:
    │      → serve store.Get(k) immediately            ← common case, no wait
    │  else:
    │      → await store "applied" signal up to e.g. 250ms
    │          → caught up in time: serve store.Get(k)
    │          → still behind at timeout: return NotCaughtUp (client can retry / fall back to Primary)
```

A replica needs exactly one thing beyond "read local store": the comparison between the client's presented `minSeq` and its own `LastAppliedSeq`, plus a way to wait briefly for that gap to close (a `SemaphoreSlim`/`TaskCompletionSource` pulsed every time `Apply` advances the sequence works well and needs no polling loop). Without this, a client could read a replica microseconds after writing to the Primary and observe stale data — the assignment's read-your-writes requirement would be violated by the natural propagation delay.

### Convergence / Reconnect Flow

```
Replica socket drops (primary write fails / EOF detected)
    → Primary: session.MarkDisconnected(); outbound Channel keeps being written to up to its bound,
               TryWrite fails once full → MarkBehind() → stop trying individual ops, await reconnect
    → Replica: ReplicationClient loop catches the exception, backs off, retries connecting

Replica reconnects
    → sends Hello{lastAppliedSeq = X}
    → Primary: if log still has entries for seq > X → replay them in order over the (new) channel
               else (log trimmed past X, or replica was behind the bound) → send full Snapshot of current store
    → Replica: applies replay ops idempotently (seq <= lastApplied → skip) OR replaces local store
               wholesale from Snapshot, then sets LastAppliedSeq = snapshot's seq, resumes live streaming
```

This is also exactly how **duplicate re-delivery is tolerated**: the replica's apply function is a single idempotent rule — `if (op.Seq <= store.LastAppliedSeq) return; // no-op` — so replaying already-applied ops after a reconnect is always safe, with no separate dedup set required.

## Suggested Build Order

Ordered by genuine dependency — each step is testable in isolation before the next step depends on it:

1. **Wire protocol / framing** (`Protocol.cs`) — defines message types + length-prefixed read/write over any `Stream`. Nothing else can be built or tested without this. Unit-test round-trip encode/decode over a `MemoryStream` or a loopback socket pair, including partial-read/fragmented-write edge cases.
2. **In-memory store** (`KeyValueStore.cs`) — `Set`/`Delete`/`Get`, `LastAppliedSeq`, idempotent `Apply(seq, op)`, and the "wait for seq" signal used later by read-your-writes. Pure, no networking — fully unit-testable now, including the idempotency rule itself (apply same seq twice → no double-effect).
3. **Primary write path, single node** — `PrimaryNode` listener accepting client connections, applying `SET`/`DEL` locally, serving `GET` locally, acking with the assigned sequence number. At this point you have one working node over real TCP, testable via `CacheClient` against Node A alone — no replication yet.
4. **Replication transport** — `ReplicationSession` (bounded outbound `Channel<Operation>` + writer task + in-memory log) on the Primary, and `ReplicationClient` (connect, `Hello`, apply loop) on each Replica. Test: start all 3 nodes, write on Primary, poll B and C until they reflect it (eventual, not yet read-your-writes-enforced).
5. **Reconnect & convergence** — disconnect-detection on the Primary side, backoff/reconnect on the Replica side, `Hello{lastAppliedSeq}` renegotiation, replay-from-log vs. snapshot-fallback. Test: disconnect a replica mid-stream, write more keys on the Primary, reconnect the replica, assert it converges to the full, correct state with no duplicate-apply corruption.
6. **Read-your-writes mechanism** — `CacheClient` tracking `lastWriteSeq`; `Get` requests carrying `minSeq`; node handlers comparing against `LastAppliedSeq` with a bounded wait + timeout fallback. Test: write on Primary, immediately `Get` on a Replica with the session token, assert the correct (non-stale) value — including the race where replication physically hasn't arrived yet.
7. **Concurrency & backpressure stress** — concurrent writers/readers across all three nodes exercising the store safely; a deliberately stalled replica (don't drain its channel) proving the Primary's writes keep succeeding and memory stays bounded (channel full → `MarkBehind`, not unbounded growth, not a stalled client ack).
8. **DESIGN.md, README, final test polish** — write up the read-your-writes scope, the async-replication + bounded-queue backpressure choice, the convergence/idempotency mechanism, and anything deliberately left out, now that every decision has been exercised by a test.

Steps 1-2 have no networking dependency and can be written/tested first with zero risk. Step 3 is the first point a real socket exists. Steps 4-5 cannot be meaningfully built or tested before 3 exists (there is nothing to replicate from). Step 6 technically touches the store (step 2) and node handler (step 3) but is only meaningfully *testable* once cross-node replication (step 4) exists — building it earlier would mean testing it in isolation against a mock that doesn't exercise the real race it's meant to solve.

## Scaling Considerations

Not a real scaling concern for this assignment (fixed 3-node, single process, loopback, no persistence) — but worth stating what would break first if pushed:

| Scale | Architecture Adjustments |
|-------|--------------------------|
| As specified (3 nodes, loopback, demo load) | Current design as described is correct and sufficient; no changes needed |
| More replicas (if topology were not fixed) | `ReplicationSession` already generalizes to N replicas (it's a per-replica object in a list) — the only real-world change needed would be dynamic membership/leader election, which is explicitly out of scope |
| Larger values / high write volume | The in-memory replay log (used for reconnect catch-up) would need a real eviction/trim policy instead of "keep everything," pushing more reconnects onto the snapshot path rather than replay — acceptable, already designed for |

### Scaling Priorities

1. **First thing that would break:** the in-memory replication log growing unbounded if never trimmed — mitigated by the snapshot fallback already in the design (trim the log, rely on snapshot for replicas that fall too far behind).
2. **Second thing:** a single global lock around the whole store if implemented naively — mitigated by using `ConcurrentDictionary` plus a separate atomic sequence counter rather than locking the entire store on every read.

## Anti-Patterns

### Anti-Pattern 1: Acking the client only after all replicas confirm (synchronous replication)

**What people do:** Make the Primary wait for Replica B and Replica C to ack before responding to the client, reasoning "that's how you guarantee read-your-writes."
**Why it's wrong:** Directly couples the Primary's write latency and availability to the health of both replicas — a single stalled/dead replica stalls or blocks all writes, which contradicts the backpressure/availability requirement and is far more code (waiting, timeouts, partial-failure handling) than the assignment's budget allows.
**Instead:** Ack after local apply only; achieve read-your-writes via the client-presented sequence token compared against each node's local `LastAppliedSeq` (Pattern 3).

### Anti-Pattern 2: Unbounded in-memory replication queue

**What people do:** Use a plain `Queue<Operation>` or `List<Operation>` per replica and keep appending to it whenever a replica is slow, "since it's just a demo and memory is cheap."
**Why it's wrong:** This is exactly the unbounded-backpressure failure the assignment explicitly calls out — a disconnected or slow replica causes the Primary's memory to grow without limit for as long as the process runs.
**Instead:** A bounded `Channel<Operation>` per replica with a documented capacity and an explicit, defensible policy for what happens when it's full (mark the replica "behind," stop individual-op delivery, fall back to snapshot resync on reconnect — Pattern 2).

### Anti-Pattern 3: Treating reconnect as "start the stream fresh" without a replay/snapshot handshake

**What people do:** On replica reconnect, just resume pushing new ops as they happen, assuming TCP's ordering guarantees are enough.
**Why it's wrong:** The replica missed every op that occurred while disconnected — it silently diverges from the Primary's state forever, which fails the convergence requirement outright.
**Instead:** Reconnect always begins with `Hello{lastAppliedSeq}` so the Primary can replay the gap (or snapshot if the gap exceeds what's retained) before resuming live streaming (see Convergence Flow above).

### Anti-Pattern 4: A separate dedup/seen-set for idempotency

**What people do:** Maintain a `HashSet<long>` or similar of "already seen sequence numbers" on each replica to detect duplicates from redelivery.
**Why it's wrong:** Unnecessary extra state and unbounded growth of its own, when the ops are already totally ordered and sequence numbers are already monotonic per the Primary's single counter.
**Instead:** A single comparison — `if (seq <= store.LastAppliedSeq) skip` — is sufficient and bounded (one `long`, not a growing set), because replay/snapshot already guarantee the replica never receives anything other than "duplicates of what it already applied" or "the correct next op in order."

## Integration Points

### External Services

None — explicitly no external dependencies (no DB, no message broker, no cloud service) per the assignment's constraints.

### Internal Boundaries

| Boundary | Communication | Notes |
|----------|---------------|-------|
| `CacheClient` ↔ any `Node` | Raw TCP, length-prefixed framed messages (`Protocol`) | Client always talks to exactly one node per call; writes must target the Primary's port, reads can target any node's port |
| `PrimaryNode` ↔ `ReplicationSession` (in-process) | Direct method call / `Channel<Operation>.TryWrite` | Not a network boundary — `ReplicationSession` lives inside the Primary's process space; only its writer task crosses the network |
| `ReplicationSession` (Primary) ↔ `ReplicationClient` (Replica) | Raw TCP, separate socket/port from the client-facing channel, same `Protocol` framing | This is the only channel carrying `Op`/`Hello`/`Snapshot` messages; direction of *connection* (replica dials out) is intentionally decoupled from direction of *data* (primary pushes) to make reconnect ownership simple — the replica always knows when to redial |
| `Node` handler ↔ `KeyValueStore` (in-process) | Direct method call | The store has zero networking awareness; this keeps it trivially unit-testable |

## Sources

- [Message Framing — Stephen Cleary](https://blog.stephencleary.com/2009/04/message-framing.html) — length-prefixed TCP framing pattern, partial-read handling, max-size sanity check. HIGH confidence (canonical .NET async-socket reference).
- [Channels — .NET official docs](https://learn.microsoft.com/en-us/dotnet/core/extensions/channels) — bounded `Channel<T>` backpressure semantics (`WriteAsync` blocks when full; `TryWrite` fails fast). HIGH confidence (official Microsoft documentation).
- [Consistency level choices — Azure Cosmos DB](https://learn.microsoft.com/en-us/azure/cosmos-db/consistency-levels) — session-token pattern for read-your-writes without synchronous cross-replica coordination. MEDIUM-HIGH confidence (official docs for an analogous, well-known production system; adapted here, not copied verbatim).
- [Chapter 04: Replication and Consistency — System Design Notes](https://harut8.github.io/system-design/distributed-systems/04-replication-and-consistency/) — write-position/LSN-token read-your-writes pattern (client carries commit token, compares against replica's applied position). MEDIUM confidence (community reference, consistent with the Cosmos DB pattern above).
- Assignment PDF (`RavenDB-Assignment-Distributed-Cache-v2.pdf`) and `.planning/PROJECT.md` — authoritative source for scope, constraints, and explicitly-required guarantees for this specific system.

---
*Architecture research for: 3-node primary-replica in-memory TCP cache*
*Researched: 2026-12-13*
