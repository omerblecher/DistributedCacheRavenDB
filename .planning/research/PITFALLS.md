# Pitfalls Research

**Domain:** 3-node primary-replica in-memory TCP cache (C#/.NET 8 take-home assignment)
**Researched:** 2026-12-13
**Confidence:** HIGH (framing/concurrency primitives verified against .NET docs; replication/consistency tradeoffs are well-established distributed-systems patterns, MEDIUM-HIGH)

## Critical Pitfalls

### Pitfall 1: Treating `NetworkStream.Read`/`Socket.Receive` as message-boundary-preserving

**What goes wrong:**
Code assumes one `stream.Write(messageBytes)` on the sender produces exactly one `stream.Read(buffer)` on the receiver that returns the whole message. TCP is a byte stream with no message boundaries — a single `Read` call can return 1 byte, a partial message, multiple concatenated messages, or (for large payloads) require several calls to drain one message. This passes in local manual testing (loopback + small payloads usually arrive in one read) and then fails intermittently under load, with larger values, or when Nagle/OS buffering coalesces or splits writes differently than during dev testing.

**Why it happens:**
`Socket.Receive`/`NetworkStream.Read` are documented to return "the number of bytes read, which can be less than the number of bytes requested." Developers who haven't hand-rolled TCP framing before assume POSIX `send`/`recv` behave like datagram sockets. Because loopback TCP on a single machine during light dev testing usually delivers small payloads in one read, the bug hides until the grader runs anything slightly different (bigger value payload, multiple pipelined requests, or GC pause right after a partial write).

**How to avoid:**
Define an explicit wire format: `[4-byte big-endian length prefix][payload]`. On read, do not call `Read` once — read the 4-byte header into a buffer using a loop (or `Stream.ReadExactlyAsync` in .NET 7+/8, which loops internally and throws `EndOfStreamException` if the stream closes mid-read), parse the length, then call `ReadExactlyAsync(buffer, 0, length)` for the payload. Never treat a single `Read`/`ReadAsync` return value as "the whole message." Use `BinaryPrimitives.WriteInt32BigEndian`/`ReadInt32BigEndian` for the length prefix encode/decode so endianness is explicit and symmetric on both ends (do not rely on `BitConverter` without specifying endianness — it's platform-dependent).

**Warning signs:**
- A test that sends two messages back-to-back in rapid succession (no delay between writes) and asserts both are parsed correctly and independently — this catches "assumed one Send = one Receive" because on loopback the two writes are likely to arrive in the same `Read` call.
- A test with an artificially large payload (e.g., a few hundred KB value) that forces the OS to deliver it across multiple `Read` calls — this catches "didn't loop to read the full payload."
- A test that writes the length-prefix header and payload as two *separate* `stream.Write` calls (simulating a header split across reads) and asserts the reader still parses correctly.

**Phase to address:**
Framing phase (first implementation phase, before concurrency or replication is layered on). This must be correct and unit-tested in isolation (e.g., using two ends of a `Socket`/`NetworkStream` pair or a loopback `TcpListener`) before anything else is built on top of it.

---

### Pitfall 2: Off-by-one / endianness / signedness bugs in the length-prefix header

**What goes wrong:**
The length prefix is encoded as a signed 32-bit int without validating it's non-negative and under a sane cap, or the writer and reader disagree on endianness (one uses `BitConverter.GetBytes` — platform/little-endian on x86/x64 — the other assumes network byte order), or the length prefix counts the header itself (off-by-four) instead of just the payload. Any of these produces either garbage reads, a hang waiting for bytes that will never arrive, or (worst case) an attacker-independent but still real `OutOfMemoryException` if a corrupted length is read as a huge positive number and used directly as a buffer-allocation size.

**Why it happens:**
Length-prefix framing looks trivial, so it doesn't get the same scrutiny as "harder" problems like replication. Mixing `BitConverter` (endianness varies by platform) with manual byte-shifting elsewhere in the same codebase is an easy way to introduce an asymmetry that only shows up as corrupted data, not a crash.

**How to avoid:**
Pick one fixed-width, fixed-endianness encoding (big-endian `Int32` via `System.Buffers.Binary.BinaryPrimitives`) and use the exact same encode/decode pair on both the write side and read side — put them in one shared helper used by every send/receive path, not duplicated. Document explicitly in the protocol comment/DESIGN.md: "length prefix = payload byte count, does NOT include the 4 header bytes themselves." Add a sanity cap (e.g., reject/throw if decoded length > some reasonable max like 16 MB) before allocating a buffer of that size, so a corrupted stream fails fast with a clear exception instead of an OOM or an indefinite hang.

**Warning signs:**
- A round-trip test: encode a header for payload length N, decode it, assert you get back N — trivial but catches endianness/off-by-one immediately.
- A test with a zero-length payload (e.g., an empty value or a DEL with no body) — catches off-by-one logic that assumes length is always > 0.
- A test sending a deliberately corrupted/oversized length prefix and asserting the connection is rejected/closed cleanly rather than hanging or throwing OOM.

**Phase to address:**
Framing phase, same as Pitfall 1 — write both as part of the same small, dedicated framing component with its own focused tests before wiring it into the client/server send-receive loop.

---

### Pitfall 3: Races on the in-memory dictionary from concurrent SET/GET across threads

**What goes wrong:**
Each accepted TCP connection is typically handled on its own thread/Task, so multiple client connections can call `GET`/`SET`/`DEL` against the same in-memory store concurrently. Using a plain `Dictionary<string, string>` without synchronization causes torn reads, `InvalidOperationException` ("Collection was modified"), or corrupted internal dictionary state under concurrent writers — these bugs are intermittent and often don't show up in a quick manual test with one client, only under genuinely concurrent load (the exact scenario the assignment's test ("concurrent cross-node access") is designed to exercise).

**Why it happens:**
Manual single-client testing during development never triggers the race because there's no real concurrency. The code "looks done" because it passes every test run sequentially. `Dictionary<TKey,TValue>` is explicitly documented as not thread-safe for concurrent reads+writes (concurrent reads alone are fine, but any writer concurrent with anything else is undefined behavior).

**How to avoid:**
Use `ConcurrentDictionary<string, CacheEntry>` for the local store — it's built for exactly this (lock-free reads, fine-grained locking on writes) and gives you atomic `AddOrUpdate`/`TryRemove`/`TryGetValue` without hand-rolling locks around a plain `Dictionary`. If you need the whole apply to be atomic together with associated metadata (e.g., a monotonically increasing version/sequence number stamped on each entry — needed for read-your-writes, see Pitfall 7), use `ConcurrentDictionary.AddOrUpdate` with the entry (value + version) as a single immutable record so the update is one atomic operation, not "read version, increment, write value" as three separate steps that can interleave with another writer.

**Warning signs:**
- A test that spins up N concurrent tasks (e.g., `Task.WhenAll` over 50-100 tasks) each doing a mix of SET/GET/DEL against the same key and a few different keys, then asserts no exception was thrown and the final state is consistent with *some* valid serialization of the operations (not corrupted/partial).
- Running the test suite repeatedly (10-20x) in CI/locally — intermittent concurrency bugs often only reproduce 1 in N runs; a single green run proves nothing.

**Phase to address:**
Concurrency phase (after framing works for a single connection, before replication is layered in) — get the local single-node store safe under concurrent access first, independent of any networking.

---

### Pitfall 4: Holding a lock across an `await`/I/O call, causing deadlocks or serializing all network I/O

**What goes wrong:**
A naive fix for Pitfall 3 is wrapping the store access (or worse, the entire request-handling method, including the network write of the response and the replication send to replicas) in a `lock (_syncRoot) { ... }` block. If any `await` happens inside that lock — e.g., awaiting `stream.WriteAsync` to send the response, or awaiting the replication send to a replica — you get one of two outcomes: (a) a compiler error/runtime deadlock if you try to `await` inside a `lock` block at all in certain contexts (C# disallows `await` directly inside `lock` because `lock` must release on the same thread it was acquired, which breaks under async continuations), or (b) if synchronous I/O is used specifically to dodge that compiler restriction, every single client connection now serializes through one global lock for the duration of a network round-trip, destroying the "concurrent reads/writes" requirement — the server becomes effectively single-threaded for all request handling, defeating the purpose of a concurrent server.

**Why it happens:**
It's the easiest way to "make the race go away" without thinking about lock scope. It passes functional tests (nothing is ever wrong/corrupted) but silently fails a performance/design expectation that a grader reviewing the code will immediately flag — holding a lock across I/O is a classic, instantly-recognizable red flag in a code review.

**How to avoid:**
Keep the lock (or lock-free `ConcurrentDictionary` operation) scoped to only the in-memory mutation itself — acquire, mutate, release, all synchronous, all in-memory, microseconds. Do all I/O (reading the request, writing the response, sending to replicas) outside any lock. If you need a sequence number/version stamped atomically with the store mutation (for read-your-writes), do that stamping as part of the same atomic `ConcurrentDictionary` operation, not as a separately-locked step before or after the I/O. If any async coordination is needed (e.g., "wait until replication acknowledges" — only if you choose synchronous replication, see Pitfall 8), use `SemaphoreSlim.WaitAsync`/`TaskCompletionSource`, which support awaiting without the lock semantics problem — never `lock` + `await` together.

**Warning signs:**
- Code review check: grep for `await` appearing between a `lock(...) {` and its matching `}` — if the project even compiles with this pattern it's usually because the await is wrapped in `.Result`/`.Wait()` (sync-over-async), which is its own deadlock risk under a single-threaded SynchronizationContext (less relevant in a console/test host, but still indicates holding resources across blocking I/O).
- A throughput test: issue N concurrent GETs that would each take noticeable time if serialized (e.g., artificially insert a tiny delay in the replication send path) and assert wall-clock time for N concurrent requests is close to the time for 1, not N times that — catches "lock held across I/O" turning concurrent requests into a serial queue.

**Phase to address:**
Concurrency phase, in the same pass as Pitfall 3 — lock *scope* is a design decision made when the store access pattern is first written, not something to retrofit later.

---

### Pitfall 5: No synchronization between "apply locally" and "serve a read" on the same node

**What goes wrong:**
Even with a thread-safe dictionary, a subtler bug is applying a replicated write (or a local primary write) in a way that's visible to one reading thread but not another due to missing memory-visibility guarantees, or applying the write in multiple non-atomic steps (e.g., update the value first, then update a separately-stored "version" field) so a concurrent reader can observe the new value with the old version, or vice versa — a split/inconsistent view of what should be one atomic state transition.

**Why it happens:**
Developers correctly protect the dictionary itself but then add auxiliary state (last-applied sequence number, per-key version, "latest write timestamp" for read-your-writes) as a *separate* field updated in a *separate* step, reintroducing a race at the boundary between the two pieces of state — the dictionary is thread-safe, but "dictionary + version counter" together are not, because they're not updated as one atomic unit.

**How to avoid:**
Model each stored entry as a single immutable value type, e.g. `readonly record struct CacheEntry(string? Value, long Version)`, and store `ConcurrentDictionary<string, CacheEntry>`. Every apply (local write or replicated write) replaces the whole entry atomically via `AddOrUpdate`/`TryUpdate`, carrying value and version together — there is no window where one is updated and the other isn't, because they're the same object reference swap. If you track a node-wide "last applied sequence number" (useful for convergence/dedup, see Pitfall 6), update it as part of the same atomic apply path, ideally also via an atomic primitive (`Interlocked.Exchange`/`ConcurrentDictionary` entry), not a plain field written outside any synchronization.

**Warning signs:**
- A test that writes a key then immediately reads its version/value pair concurrently from multiple threads and asserts the (value, version) pair observed is always a pair that was actually written together — never a mix of old value with new version or vice versa.
- Code review check: search for any mutable field related to cache state that is not itself a `ConcurrentDictionary` entry, `Interlocked`-updated primitive, or otherwise explicitly synchronized.

**Phase to address:**
Concurrency phase, converging with the read-your-writes phase — this is where the version-stamping scheme (needed for Pitfall 7) must be designed as part of the atomic entry, not bolted on afterward.

---

### Pitfall 6: Unbounded in-memory queue for outbound replication, or a global stop-the-world block on a slow/dead replica

**What goes wrong:**
Two failure modes at opposite extremes, both common:
(a) "Just queue it": primary pushes every write into an in-memory `List<T>`/`Queue<T>`/unbounded `Channel` per replica and a background task drains it over the TCP connection. If a replica is slow or disconnected, the queue grows without bound — this "solves" backpressure by deferring the crash from "immediately blocked" to "eventually OOM," which is explicitly called out as unacceptable by the assignment ("nodes never accumulate unbounded pending messages in memory").
(b) The opposite over-correction: the primary's write path directly and synchronously writes to *all* replica sockets as part of handling the client's SET, with no bound and no isolation — if one replica is slow (large OS send-buffer backlog) or disconnected (write blocks or throws), the primary's entire write path for *all* clients stalls behind that one slow replica, even though the other replica (and local apply) are fine. This silently couples the primary's availability to the weakest replica, which the assignment's backpressure requirement is specifically trying to prevent.

**Why it happens:**
Unbounded collections are the path of least resistance — they "never fail" in a quick test because the test never runs long enough or the replica never actually lags behind in dev testing. The synchronous-write version is written by a developer trying to avoid the unbounded-queue trap but overcorrecting into "just write to the socket directly and let TCP's own backpressure propagate" — which does work for avoiding unbounded memory, but at the cost of coupling all replicas' health to each other and to the primary's write path.

**How to avoid:**
Use a **bounded, per-replica queue** — `System.Threading.Channels.Channel.CreateBounded<T>(capacity)` is the right primitive: it's a thread-safe async producer/consumer queue with an explicit capacity, and `BoundedChannelFullMode` controls what happens when full (`Wait` = backpressure producer waits, `DropOldest`/`DropWrite` = explicit lossy shedding). Give each replica its own channel and its own dedicated background task draining it onto that replica's socket, so a backlog or disconnect on replica B's channel has zero effect on replica C's channel or on local apply. Decide and **document explicitly in DESIGN.md** what happens when a replica's bounded channel is full: either (1) the primary's SET call itself is *not* blocked by a slow replica — the replica's channel absorbs up to its capacity, and beyond that capacity you choose to either drop the oldest buffered update for that replica (acceptable only if you also implement a resync mechanism, since the replica is now definitely behind and needs more than incremental replay) or block *only writes destined for that specific replica's channel* while still serving local apply and the client's own ack instantly, or (2) explicitly choose synchronous replication (see Pitfall 8) and own the availability tradeoff. The one answer that is never acceptable silently: letting a per-replica queue grow unbounded, or letting one replica's slowness block the whole primary without saying so in DESIGN.md.

**Warning signs:**
- A test that connects a replica, disconnects it (closes the socket) without the primary knowing yet, then issues a burst of SETs to the primary and asserts (a) the primary does not throw/hang, (b) the primary's memory for that replica's pending-message buffer is bounded (e.g., assert the channel capacity was respected, or that after N writes beyond capacity the bounded-queue's documented behavior — drop/backpressure — is what actually happened), and (c) writes to the *other*, still-connected replica and local apply/ack continue unaffected and promptly.
- A load test: with one replica artificially slowed (e.g., sleep before reading on its mock listener) and the other healthy, assert client-perceived SET latency for operations is dominated by the healthy path, not the slow replica — catches global synchronous-write-to-all-replicas blocking.

**Phase to address:**
Replication/convergence phase, specifically as part of designing the primary→replica send path before worrying about reconnect/convergence logic — the queueing/backpressure model must exist before you can reason about what a replica "missed" while disconnected.

---

### Pitfall 7: Non-idempotent apply logic breaks convergence after replica reconnect

**What goes wrong:**
After a replica disconnects and reconnects, the primary (or the replica itself, depending on design) re-sends some range of already-sent updates to be safe (since it can't be sure which messages the replica actually processed before the drop — TCP delivers reliably up to the point of disconnect, but the application-level ack of "I applied it" may not have happened before the socket died). If the replica's apply logic is not idempotent — e.g., `DEL` on a key that's already deleted throws or behaves differently the second time, or a numeric increment command applied twice doubles the value, or writes are applied without checking they haven't already been applied — replaying messages after reconnect corrupts state instead of converging it. This is the single most likely place for a subtle, hard-to-notice bug: it only manifests specifically on the disconnect/reconnect path, which is easy to under-test.

**Why it happens:**
It's natural to write `apply(SET key value)` and `apply(DEL key)` as simple direct operations without thinking about replay, because in the "happy path, no disconnects" case replay never happens, so the bug is invisible until the specific reconnect scenario is tested.

**How to avoid:**
Stamp every write (SET/DEL) with a monotonically increasing sequence number assigned by the primary at the moment it's applied locally (this is also your read-your-writes token, see Pitfall 8 — one sequence number serves both purposes). On the replica, apply logic becomes: "if incoming message's sequence number <= my last-applied sequence number for this stream, skip it (already applied); otherwise apply and advance." This makes apply idempotent *by construction* regardless of what the operation is (SET, DEL, or anything else) — you never need per-operation-type idempotency logic (e.g., special-casing "DEL after DEL is fine"), because the sequence-number gate rejects the replay before the operation logic even runs. Track, per replica connection, the last sequence number that replica has acknowledged/is known to have applied, so after a reconnect the primary knows the safe starting point to resume from (worst case, resend from the last-confirmed point, relying on the sequence gate to make the overlap harmless).

**Warning signs:**
- A test that applies the exact same SET message object twice in a row to a replica's apply function and asserts the resulting state is identical after the second application as after the first (not changed, not erroring).
- A test that applies DEL twice in a row (DEL on an already-deleted/never-existing key) and asserts no exception and no corrupted state.
- A disconnect/reconnect integration test: start all 3 nodes, disconnect a replica, perform several SETs on the primary (which the replica will miss), reconnect the replica, and assert the replica's final state exactly matches the primary's — including that whatever resend/catch-up mechanism ran did not double-apply anything from before the disconnect.

**Phase to address:**
Replication/convergence phase — idempotent apply (via sequence-number gating) should be designed in from the very first version of the apply function, not retrofitted after the happy path works, because retrofitting it later means re-touching every call site that mutates state.

---

### Pitfall 8: Acking the client before replication actually reached a replica (or the opposite: forcing full synchronous replication without admitting the availability cost)

**What goes wrong:**
Two mirror-image mistakes:
(a) The primary applies the write locally, immediately returns success to the client, and replication to the replicas happens asynchronously in the background. The client then immediately reads from a replica (as the read-your-writes test scenario explicitly does) and gets a stale/missing value, because the replica hasn't received or applied the update yet. This directly violates the stated read-your-writes guarantee — and because replication is fast on loopback, it often *appears* to work in casual testing (a race that usually wins) and only fails intermittently or under the exact adversarial ordering a grader's test would construct.
(b) The over-correction: the primary blocks the client's SET response until *all* replicas have acknowledged applying the write (full synchronous quorum/all-replica replication). This does satisfy read-your-writes trivially, but it also means the primary's write availability is now hostage to the slowest/disconnected replica — a single dead replica makes the whole system unable to accept writes. This is a legitimate design choice *only if* it's stated honestly in DESIGN.md as "writes are unavailable if any replica is down" — silently picking this without calling out the availability cost it imposes (especially right after also claiming good backpressure/isolation per Pitfall 6) is an internally inconsistent design that won't survive the follow-up conversation.

**Why it happens:**
Async "fire and forget" replication is the natural default because it's simpler to write and makes the primary feel fast and responsive in every test that doesn't specifically race a read against a very recent write. The synchronous-to-all alternative is the natural "fix" once someone notices the read-your-writes test failing, without stepping back to ask whether there's a cheaper guarantee that doesn't sacrifice availability.

**How to avoid:**
Decide and document one specific, defensible read-your-writes mechanism — the cheapest correct option for a 3-node fixed topology is: the client's write response from the primary includes the sequence number/version assigned to that write (see Pitfall 7). When the client then issues a read to *any* replica, it either (i) sends that sequence number along with the GET and the replica blocks/waits briefly until its last-applied sequence number is >= the requested one before answering (bounded wait with a timeout, not indefinite), or (ii) the client-side client class itself tracks "my last write's sequence number" and when reading from a replica, the replica exposes its own last-applied sequence number so the client library can retry/fall back to the primary if the replica is behind. Either approach gives read-your-writes without requiring synchronous all-replica acks on every write — the primary can still ack the client as soon as the write is durable *locally* and handed off to the (bounded, per-replica) replication queues, and only the specific *read* that needs the freshness guarantee pays the cost of waiting/checking, not every write. If, after weighing this, synchronous replication is still the chosen design, state explicitly in DESIGN.md: "writes block until confirmed by replicas; a disconnected replica makes the primary reject/block writes" — and make sure that statement doesn't contradict a separate claim elsewhere about per-replica backpressure isolation protecting write availability.

**Warning signs:**
- The read-your-writes test described in the assignment itself is the warning sign: write to primary, immediately read from a replica chosen to *not* be the "fast path" (e.g., force the test to read from whichever replica's replication channel is artificially delayed slightly), assert the value/version read is never older than what was written. Run this test with a small deliberate delay injected into the replication path to make the race window wide enough to reliably reproduce the bug if the guarantee isn't actually implemented (rather than relying on a race that usually loses on fast loopback).
- Re-read DESIGN.md's stated guarantee next to the backpressure section and check they don't contradict (e.g., "writes ack immediately, async replication" next to "read-your-writes guaranteed on every read" is a contradiction unless the read side does the waiting/checking, not the write side).

**Phase to address:**
Read-your-writes phase (depends on both the version-stamping from Pitfall 7 and the per-replica channel design from Pitfall 6 already existing) — this is the capstone correctness phase that ties replication and concurrency together, and should have its own dedicated, deliberately adversarial test (not just a happy-path "write then read" with no injected delay, which would pass even with the broken async-ack design on fast loopback).

---

### Pitfall 9: Scope creep — building leader election, persistence, or generalized infrastructure nobody asked for

**What goes wrong:**
Because this assignment touches genuinely interesting distributed-systems territory, it's tempting to build things that feel "more correct" or "more production-like": leader election/failover so a replica can be promoted if the primary dies, a write-ahead log or disk persistence "in case the process restarts," a generic pluggable replication/consensus abstraction, retry/backoff frameworks, configuration systems, or a CLI. All of these are explicitly listed as out of scope by the assignment, and building them both wastes the tight time budget (take-home due in days) and actively hurts the grade, since the assignment states a preference for ~400-600 defensible lines over an indefensible 1,500+, and the follow-up conversation will probe *why* each piece of code exists — unrequested infrastructure the author can't tightly justify is a worse outcome than a smaller, fully-understood solution.

**Why it happens:**
Engineers (and AI assistants generating code) default to "robustness" as an unqualified good, and distributed systems invite over-engineering because real production systems in this space *do* have leader election, WAL, etc. — so it feels incomplete not to have them, even though the assignment explicitly fixed the topology and excluded these pieces to keep the exercise scoped to framing/concurrency/replication/consistency fundamentals, which are the actual things being evaluated.

**How to avoid:**
Before writing any component, check it against the assignment's explicit "Out of Scope" list (already captured in PROJECT.md: no leader election/consensus, no persistence, no separate processes/CLI/config, no compact binary encoding requirement, no production-grade socket teardown polish, no padded test coverage). If a design decision doesn't serve one of the five stated guarantees (framing, concurrency safety, backpressure, convergence, read-your-writes), cut it. Treat the line-count ceiling as a forcing function: if the implementation is approaching 1,000+ lines, that's a signal to stop and ask "which of these lines defend a guarantee I was actually asked for?" rather than a signal to add more tests/abstractions to feel thorough.

**Warning signs:**
- Any class/file whose purpose is "in case the primary dies" or "in case the process restarts" or "to make this configurable" — these map directly to explicitly-excluded scope (failover, persistence, config systems) and should be deleted or never written.
- Total line count tracking: if core implementation (excluding tests) crosses ~800-1000 lines, stop and audit against the 4-5 decisions that actually matter (framing format, concurrency primitive choice, per-replica backpressure policy, idempotent-apply/sequence-number scheme, read-your-writes mechanism) — anything else is probably not earning its complexity budget.
- Self-check before adding any dependency/abstraction: "does DESIGN.md need to defend this in the follow-up conversation, and can I defend it in one sentence?" If not, cut it.

**Phase to address:**
Every phase, as a continuous constraint — but explicitly gate it at the roadmap-planning step (this research's direct consumer): each planned phase should map to exactly one of the five stated guarantees, and any phase that doesn't should be flagged as likely scope creep before implementation starts, not caught in a late review.

---

## Technical Debt Patterns

| Shortcut | Immediate Benefit | Long-term Cost | When Acceptable |
|----------|-------------------|-----------------|------------------|
| `BinaryFormatter`/ad-hoc string concatenation instead of explicit length-prefix framing | Faster to write initially | Breaks on any payload containing the delimiter character, or silently corrupts on partial reads | Never — framing correctness is one of the 4-5 decisions graded |
| Fire-and-forget async replication with no read-your-writes mechanism | Simple, fast local writes, nice latency numbers | Directly violates the assignment's explicit read-your-writes requirement | Never for this assignment — acceptable only in a system that doesn't claim read-your-writes |
| Single global `lock` around the whole request handler | Eliminates races trivially, very little code | Serializes all client I/O through one lock, destroys concurrency; may combine badly with async (Pitfall 4) | Only as a disposable first draft while building the test that will force you to narrow the lock scope — never ship it |
| Logging-and-swallowing exceptions on a dead replica connection instead of surfacing/documenting the behavior | Keeps the primary alive, looks resilient | Hides data loss (writes silently never reach that replica) unless paired with an explicit resync/backlog mechanism and a DESIGN.md statement of the tradeoff | Acceptable only if DESIGN.md explicitly states "writes to a disconnected replica are dropped; replica resyncs via [mechanism] on reconnect" |
| Resending the replica's *entire* current state on every reconnect instead of incremental catch-up | Trivially simple, always correct | Fine at this scale (small in-memory dataset, take-home scope) — not actually a long-term cost here | Acceptable and arguably the *right* choice for this assignment's scale; don't over-build incremental catch-up if full-resync is simpler and still correct |

## Integration Gotchas

| Integration | Common Mistake | Correct Approach |
|-------------|-----------------|-------------------|
| `TcpListener`/`TcpClient` in-process on loopback | Assuming same-process loopback sockets behave more like in-memory calls (always-immediate, always-whole-message delivery) than real TCP | Treat loopback exactly like a real network connection for framing/partial-read purposes — the OS TCP stack still chunks data; only latency is near-zero, not delivery semantics |
| `NetworkStream` vs `Socket` directly | Using `NetworkStream.Read` synchronously inside an `async` handler (sync-over-async) or mixing `Socket.Receive` and `NetworkStream` on the same underlying socket inconsistently | Pick one API surface (prefer `NetworkStream` + `ReadExactlyAsync`/`WriteAsync` for clarity) and use it consistently end-to-end; use the async overloads throughout so one slow connection doesn't block a thread-pool thread |
| xUnit async tests involving real sockets | Not awaiting background listener/accept tasks before asserting, causing flaky tests when the "server" task hasn't started accepting yet | Explicitly synchronize test setup: await a signal (e.g., `TaskCompletionSource` or checking `TcpListener.Pending()`not sufficient alone) that the listener is actively accepting before the test's client connects |

## Performance Traps

| Trap | Symptoms | Prevention | When It Breaks |
|------|----------|------------|-----------------|
| One `Task`/thread spun up per accepted connection with no `async`/await for I/O (blocking reads/writes on dedicated threads) | Works fine for 3 nodes + a handful of test client connections (this assignment's actual scale) | Not actually a problem at this scale — don't over-engineer thread-pool tuning or custom I/O completion handling for a 3-node take-home | Would break at hundreds/thousands of concurrent connections, far beyond this assignment's scope — explicitly not worth solving here |
| Allocating a new buffer per message instead of reusing/pooling | Minor GC pressure, invisible at this scale | Not worth `ArrayPool<byte>` complexity for a take-home with tiny message volume — mentioning you *considered* it in DESIGN.md is more valuable than implementing it | Only matters at real production throughput, irrelevant to grading criteria here |

## Security Mistakes

| Mistake | Risk | Prevention |
|---------|------|------------|
| Trusting an unbounded/attacker-controlled length prefix and allocating a buffer of that size immediately | Local OOM from a single corrupted or malicious length value (not a realistic grading concern, but a code-quality signal) | Cap the accepted length prefix at a sane maximum (e.g., 16 MB) and throw/reject cleanly above that, as noted in Pitfall 2 — cheap to add, shows defensive awareness without scope creep (no TLS/auth needed per explicit assignment scope) |

## "Looks Done But Isn't" Checklist

- [ ] **Framing:** Passes a basic single-message round trip test — but verify it also passes a test with the header split across two separate socket writes, and a test with two full messages written back-to-back before any read happens.
- [ ] **Concurrency:** No exceptions in a single-threaded test run — but verify with a genuinely concurrent (`Task.WhenAll` over dozens of tasks) stress test, run multiple times, not once.
- [ ] **Backpressure:** "Replication doesn't crash" in happy-path testing — but verify specifically that one disconnected/slow replica does not block writes to the other replica or to the client's ack, and that the per-replica buffer has a real, tested upper bound.
- [ ] **Convergence:** "Reconnect works" in one manual test — but verify the replica's state *exactly* matches the primary's after disconnect + several writes + reconnect, including that replayed/overlapping messages don't double-apply (test DEL-after-DEL and SET-after-SET replay explicitly).
- [ ] **Read-your-writes:** "Read after write works" on a quick manual check — but verify with an adversarial test that deliberately narrows or removes any timing cushion between the write and the read (e.g., inject a small artificial delay in the replication path during the test) so the test would actually fail if the guarantee weren't really implemented, not just pass because loopback is fast.
- [ ] **DESIGN.md:** States guarantees in prose — but verify each stated guarantee has a corresponding behavioral test, and that no two stated guarantees contradict each other (e.g., "async replication" next to "always read-your-writes" without explaining the read-side mechanism that reconciles them).

## Recovery Strategies

| Pitfall | Recovery Cost | Recovery Steps |
|---------|-----------------|------------------|
| Discovered non-idempotent apply late | MEDIUM | Introduce sequence-number gating (Pitfall 7) at the single apply entry point — if apply is already centralized, this is a contained change; if apply logic is scattered per-command, this is where the cost comes from, which argues for centralizing it from the start |
| Discovered lock-across-I/O serialization late | LOW-MEDIUM | Narrow the lock to just the in-memory mutation (switch to `ConcurrentDictionary` if not already); move all I/O (socket writes, replication sends) outside the lock — usually a localized refactor if the handler method is already factored into "parse -> apply -> respond -> replicate" stages |
| Discovered unbounded replication queue late | LOW | Swap the `List`/unbounded `Channel` for `Channel.CreateBounded<T>(capacity)` with a chosen `BoundedChannelFullMode` — the producer/consumer interface stays the same, so this is usually a constructor-level change plus deciding and documenting the full-queue policy |
| Discovered read-your-writes race late | MEDIUM-HIGH | Requires the sequence-number/version scheme to already exist (Pitfall 7) as a prerequisite; if it doesn't, this becomes the most expensive retrofit since it touches apply, storage, and the client/read path together — strong argument for designing versioning first, before read-your-writes logic |

## Pitfall-to-Phase Mapping

| Pitfall | Prevention Phase | Verification |
|---------|-------------------|----------------|
| Partial reads / assumed 1 Send = 1 Receive (Pitfall 1) | Framing phase | Test: two messages written back-to-back arrive as two correctly parsed messages; large payload forces multi-read assembly |
| Length-prefix encoding bugs (Pitfall 2) | Framing phase | Test: header round-trip for N=0 and large N; corrupted/oversized length is rejected cleanly, not OOM/hang |
| Dictionary races under concurrent SET/GET (Pitfall 3) | Concurrency phase | Stress test: dozens of concurrent mixed SET/GET/DEL tasks, run repeatedly, no exceptions, consistent final state |
| Lock held across I/O / deadlock or serialization (Pitfall 4) | Concurrency phase | Code review grep for lock+await; throughput test showing concurrent requests don't serialize behind one slow I/O call |
| Apply/read visibility race on auxiliary state (version counters) (Pitfall 5) | Concurrency phase (converges with read-your-writes phase) | Test: concurrent read of (value, version) pair always observes a pair that was actually written together |
| Unbounded replication queue / global replica blocking (Pitfall 6) | Replication/convergence phase | Test: disconnected/slow replica doesn't block writes to healthy replica or client ack; bounded channel capacity is enforced and documented |
| Non-idempotent apply breaking convergence (Pitfall 7) | Replication/convergence phase | Test: replay of an already-applied SET/DEL message is a no-op; full disconnect+writes+reconnect test ends with replica state == primary state |
| Read-your-writes violated by async ack, or silently sacrificed via forced sync replication (Pitfall 8) | Read-your-writes phase | Adversarial test with injected replication delay: read-after-write from a replica never observes stale data; DESIGN.md guarantee statement doesn't contradict backpressure section |
| Scope creep (leader election, persistence, CLI, etc.) (Pitfall 9) | Every phase / roadmap planning gate | Each planned phase maps to one of the 5 stated guarantees; line-count checkpoint at ~800-1000 lines triggers a scope audit |

## Sources

- Microsoft Learn — `Stream.ReadExactlyAsync` / `Stream.ReadExactly` method docs (net-7.0/net-8.0): confirms loop-until-filled semantics and `EndOfStreamException` on premature stream end. (MEDIUM-HIGH confidence, official docs via WebSearch summary)
- Microsoft Learn — `TcpClient.GetStream` docs: NetworkStream read/write semantics on a TCP connection. (MEDIUM confidence, WebSearch summary of official docs)
- General web consensus (multiple independent sources: codestudy.net, w3tutorials.net, Microsoft Q&A) on `NetworkStream.Read` partial-read behavior and the need for read loops / length-prefix framing — consistent across sources, aligns with well-established TCP semantics. (MEDIUM-HIGH confidence — matches known TCP byte-stream fundamentals, cross-checked against official API docs)
- `System.Threading.Channels` — `BoundedChannelOptions`/`BoundedChannelFullMode` (Wait/DropWrite/DropOldest/DropNewest) as the standard .NET bounded producer-consumer primitive for backpressure; consistent across multiple independent blog sources (milanjovanovic.tech, thecodeman.net, the-runtime.dev) and matches documented BCL behavior. (MEDIUM-HIGH confidence)
- Distributed-systems fundamentals (sequence-number/version-vector based idempotent apply, read-your-writes via version tokens, per-replica isolated backpressure) — standard, well-established patterns from primary-replica replication literature (not project-specific sources; applied from general distributed-systems domain knowledge, cross-checked for internal consistency against the assignment's explicit constraints in PROJECT.md). (MEDIUM confidence — sound pattern, not verified against a specific named system's postmortem for this exact exercise)
- `.planning/PROJECT.md` (this repository) — explicit scope boundaries (Out of Scope list, line-count ceiling, stated guarantees) used to ground Pitfall 9 and the phase-mapping table in the assignment's actual constraints rather than generic distributed-systems advice.

---
*Pitfalls research for: 3-node primary-replica in-memory TCP cache (C#/.NET take-home assignment)*
*Researched: 2026-12-13*
