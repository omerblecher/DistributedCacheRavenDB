# Project Research Summary

**Project:** Distributed Cache (RavenDB Home Assignment)
**Domain:** 3-node primary-replica in-memory TCP cache (C#/.NET 8 take-home assignment)
**Researched:** 2026-12-13
**Confidence:** HIGH

## Executive Summary

This is a scoped take-home engineering exercise, not a product: a single .NET 8 process hosts three "nodes" (1 primary, 2 replicas) communicating over raw loopback TCP with a hand-rolled, length-prefixed wire protocol. Experts build this kind of system with four well-understood pieces glued together deliberately: (1) explicit length-prefixed framing so TCP's byte-stream nature never causes partial-message bugs, (2) a `ConcurrentDictionary`-backed store with a single monotonically increasing sequence number stamped atomically on every write, (3) a bounded `Channel<T>` per replica for fire-and-forget, backpressure-safe replication that never lets a slow/dead replica stall the primary, and (4) a sequence-token ("read-your-writes") scheme where reads -- not writes -- pay the cost of waiting for replication to catch up. All of this is achievable in the BCL alone (`TcpListener`/`TcpClient`/`NetworkStream`, `BinaryPrimitives`, `System.Threading.Channels`) with zero NuGet dependencies beyond the default xUnit template.

The recommended approach is to build the sequence number as the single most load-bearing design decision: it is required for convergence/idempotent replay, and once it exists it becomes nearly free to reuse for read-your-writes and ack-tracking. Replication should be async/fire-and-forget (ack the client after local apply only), with the read path -- not the write path -- enforcing read-your-writes via a bounded wait against each node's `LastAppliedSeq`. This keeps the primary's write availability decoupled from replica health, which is the correct trade-off given the assignment's explicit backpressure requirement ("nodes must never accumulate unbounded pending messages").

The key risks are well-catalogued and mostly concentrated in two places: (a) subtle concurrency/framing bugs that only manifest under genuine load or adversarial timing (partial reads, lock-held-across-await, torn value/version pairs) -- mitigated by `ReadExactlyAsync` + `ConcurrentDictionary` + immutable `(value, version)` entries and by stress-testing, not just happy-path testing; and (b) scope creep into explicitly out-of-scope territory (leader election, persistence, CLI, TLS, config systems) -- mitigated by gating every phase against the assignment's five stated guarantees and a ~400-600 line budget. The single highest-value design choice, confirmed across all four research files, is building one sequence-number mechanism and reusing it for convergence, idempotency, and read-your-writes rather than inventing separate tracking for each.

## Key Findings

### Recommended Stack

No external NuGet packages are needed beyond the default xUnit test template -- everything required ships in the .NET 8 BCL. The core idiom is `Task`-per-connection using `async`/`await` over `NetworkStream`, with `Stream.ReadExactlyAsync` (stable since .NET 7) doing the heavy lifting for frame reads, and a single dedicated writer task per socket (fed by a `Channel<T>`) to avoid concurrent-writer corruption on the same stream.

**Core technologies:**
- `TcpListener`/`TcpClient`/`NetworkStream` (BCL) -- purpose-built accept/connect/stream abstractions; raw `Socket`/`SocketAsyncEventArgs` would be over-engineering at 3-node/loopback scale
- `Stream.ReadExactlyAsync` + `System.Buffers.Binary.BinaryPrimitives` -- the standard, allocation-light way to read a fixed-length frame header and decode it without endianness ambiguity
- `ConcurrentDictionary<string, CacheEntry>` (where `CacheEntry` is an immutable `(value, version)` record) -- thread-safe store with atomic value+version updates, avoiding split-state races
- `System.Threading.Channels.Channel<T>` (bounded) -- the idiomatic .NET backpressure primitive for per-replica replication queues; `BoundedChannelFullMode` (`Wait`/`DropOldest`) must be an explicit, documented choice
- xUnit (default `dotnet new xunit` template, v2.9.x) -- specified by the assignment; no reason to reach for xUnit v3

**What to explicitly avoid:** `BinaryReader`/`BinaryWriter` on `NetworkStream` (no async overload, silently blocks a thread), delimiter/newline-based framing, `BinaryFormatter` (obsolete/insecure), one-thread-per-connection with blocking I/O, concurrent writers on the same `NetworkStream`, and `Thread.Sleep`-based test synchronization.

### Expected Features

Feature research maps directly onto the assignment's own "Core Requirements" and "Deliberate Simplifications" sections -- there is no market to survey, only graded requirements vs. explicit anti-scope.

**Must have (table stakes -- explicit grading requirements):**
- Length-prefixed framing (4-byte header + payload) reused for both client<->node and primary<->replica traffic, one shared schema (e.g. JSON `{Op, Key, Value, Seq}`)
- Thread-safe store + async, non-blocking per-connection handling
- Bounded, per-replica replication queue with a named/justified capacity and `FullMode` policy
- Sequence numbers assigned by the primary, applied idempotently by replicas (`seq <= LastAppliedSeq` -> skip)
- Reconnect/resume: replica sends `Hello{lastAppliedSeq}`, primary replays from there or sends a full snapshot
- Some mechanism enforcing read-your-writes (version-stamped reads is the recommended, low-cost option; synchronous replicate-then-ack is a valid but more expensive alternative)
- 3-5 xUnit tests, each tied to a guarantee stated in DESIGN.md
- DESIGN.md, README.md, clean build, incremental git history

**Should have (differentiators, in priority order):**
- Version-stamped read-your-writes reusing the same seq counter (highest leverage, lowest incremental cost -- ~20-40 lines once convergence exists)
- Ack-based replication with a per-replica high-water mark (enables safe replay-log pruning and a concrete "degraded replica" story)
- Graceful degraded-replica handling (primary keeps serving if one replica is down) -- can be described in DESIGN.md instead of implemented if time runs short

**Defer / do not build (explicit anti-features):** leader election/failover, dynamic cluster membership/config systems, CLI/REPL, custom binary wire format or protocol versioning, persistence/WAL, TLS/auth, eviction/TTL, metrics/dashboards, containerization, padded test suites, production-grade shutdown orchestration.

### Architecture Approach

A single process hosts three `Node` instances on three loopback ports. `Protocol` (framing) and `KeyValueStore` (thread-safe store + sequence tracking) are pure, dependency-free, and should be built and unit-tested first. `PrimaryNode`/`ReplicaNode` share an accept-loop shape but diverge on whether writes are accepted locally. `ReplicationSession` (primary-side, one per replica: bounded `Channel<Operation>` + writer task + replay log) and `ReplicationClient` (replica-side: connect, `Hello` handshake, idempotent apply loop, reconnect/backoff) are isolated in their own module since they contain the one genuinely tricky subsystem. A thin `CacheClient` wraps `TcpClient` calls and tracks the caller's own last-write sequence number as its read-your-writes token.

**Major components:**
1. `Protocol` -- message types + length-prefixed read/write, shared by every socket in the system
2. `KeyValueStore` -- `ConcurrentDictionary`-backed store with atomic `(value, version)` entries, `LastAppliedSeq`, idempotent `Apply(seq, op)`, and a "wait for seq" signal
3. `PrimaryNode` / `ReplicaNode` -- client-facing listeners; primary assigns sequence numbers and fans out to replication sessions, replicas serve reads (optionally honoring a min-seq)
4. `ReplicationSession` / `ReplicationClient` -- the primary<->replica transport: bounded queue, backpressure, reconnect/replay-or-snapshot convergence
5. `CacheClient` -- thin test-facing wrapper tracking the caller's last write sequence for read-your-writes

The core architectural pattern that ties everything together: the primary acks the client immediately after local apply (never waiting on replicas), and read-your-writes is enforced entirely on the read side by comparing a client-presented sequence token against the serving node's `LastAppliedSeq`, with a short bounded wait. This is the same mechanism used by Cosmos DB session tokens and Postgres LSN-wait reads -- well-established, not novel.

### Critical Pitfalls

1. **Treating a single `Read`/`ReadAsync` as a whole message** -- TCP has no message boundaries; use `ReadExactlyAsync` for both the length header and the payload, never assume one write = one read. Test with back-to-back messages and large (multi-packet) payloads.
2. **Length-prefix encoding bugs** (endianness mismatch, off-by-one, no sanity cap) -- use `BinaryPrimitives` consistently on both ends, document that the length excludes the header itself, and cap max accepted length to avoid OOM on a corrupted stream.
3. **Lock held across `await`/I/O** -- the easy "fix" for dictionary races (wrap the whole handler in `lock`) serializes all client I/O and defeats the concurrency requirement. Scope locks (or `ConcurrentDictionary` operations) to the in-memory mutation only; never hold a lock across a network write.
4. **Unbounded replication queue, or synchronous all-replica blocking** -- both are explicitly called out failure modes. Use a bounded `Channel<T>` per replica with a documented `FullMode`; a disconnected/slow replica must never grow memory unboundedly nor stall writes to the primary or other replicas.
5. **Non-idempotent apply breaking convergence on reconnect** -- replaying already-applied messages (unavoidable with at-least-once redelivery) must be a safe no-op. Gate apply purely on `seq <= LastAppliedSeq`, not per-operation-type dedup logic.

(A sixth pitfall worth flagging at the roadmap level: acking the client before replication reaches a replica, without a read-side mechanism to compensate, silently violates read-your-writes -- and the inverse mistake, forcing full synchronous replication to "fix" it, silently sacrifices availability without saying so. Both must be reconciled explicitly in DESIGN.md.)

## Implications for Roadmap

Based on combined research, the suggested phase structure follows genuine build-order dependencies (confirmed independently by ARCHITECTURE.md's "Suggested Build Order" and FEATURES.md's "Feature Dependencies" graph) and maps each phase to one or more of the assignment's five stated guarantees (framing, concurrency, backpressure, convergence, read-your-writes) -- per PITFALLS.md's scope-creep gate, any phase that does not map to one of these should be flagged as likely scope creep before implementation starts.

### Phase 1: Wire Protocol & In-Memory Store
**Rationale:** Both are pure, dependency-free, and fully unit-testable before any socket exists -- the correct, lowest-risk starting point. Nothing else can be built without framing; the store's atomic (value, version) design must be decided now, not retrofitted later.
**Delivers:** `Protocol.cs` (length-prefixed read/write helpers, one shared schema) and `KeyValueStore.cs` (`ConcurrentDictionary`-backed store with atomic `(value, version)` entries, `LastAppliedSeq`, idempotent `Apply(seq, op)`, "wait for seq" signal).
**Addresses:** Stream Framing, Concurrency (store-level) table-stakes requirements from FEATURES.md.
**Avoids:** Pitfall 1 (partial reads), Pitfall 2 (length-prefix bugs), Pitfall 3 (dictionary races), Pitfall 5 (value/version visibility race) from PITFALLS.md.

### Phase 2: Primary Node -- Single-Node Write/Read Path
**Rationale:** First point a real socket exists; must be solid and tested in isolation (no replication yet) before layering distributed concerns on top.
**Delivers:** `PrimaryNode` listener accepting client connections over real TCP, applying SET/DEL locally with sequence assignment, serving GET locally, acking with the assigned seq.
**Uses:** `TcpListener`/`TcpClient`/`NetworkStream` + `ReadExactlyAsync` from STACK.md.
**Implements:** `PrimaryNode` component from ARCHITECTURE.md; async Task-per-connection pattern (avoiding Pitfall 4, lock-across-I/O).

### Phase 3: Replication Transport & Backpressure
**Rationale:** Cannot be meaningfully built or tested before Phase 2 exists (nothing to replicate from); this is where the bounded-channel backpressure decision must be made explicitly.
**Delivers:** `ReplicationSession` (primary-side: bounded `Channel<Operation>`, writer task, in-memory replay log) and `ReplicationClient` (replica-side: connect, apply loop). Replicas reflect primary writes eventually (not yet read-your-writes-enforced).
**Addresses:** Backpressure table-stakes requirement -- a named, justified channel capacity and `FullMode` policy.
**Avoids:** Pitfall 6 (unbounded queue / global stop-the-world block) from PITFALLS.md.

### Phase 4: Convergence & Reconnect
**Rationale:** Builds directly on Phase 3's queue/log infrastructure; this is the one genuinely non-trivial table-stakes item per FEATURES.md.
**Delivers:** Disconnect detection, `Hello{lastAppliedSeq}` handshake on reconnect, replay-from-log vs. snapshot-fallback, idempotent re-apply.
**Addresses:** Convergence table-stakes requirement (at-least-once delivery, replica must tolerate redelivery of already-applied messages).
**Avoids:** Pitfall 7 (non-idempotent apply breaking convergence), Anti-Pattern 3 (reconnect without replay/snapshot handshake) from PITFALLS.md/ARCHITECTURE.md.

### Phase 5: Read-Your-Writes
**Rationale:** Depends on both the sequence-number scheme (Phase 1-2) and cross-node replication (Phase 3-4) actually existing and being exercised by real network timing -- building this against a mock earlier would not test the real race it is meant to solve.
**Delivers:** `CacheClient` tracking `lastWriteSeq`; `Get` requests carrying `minSeq`; node handlers comparing against `LastAppliedSeq` with a bounded wait + timeout fallback.
**Addresses:** Read-Your-Writes table-stakes requirement -- the capstone correctness phase tying replication and concurrency together.
**Avoids:** Pitfall 8 (acking before replication reached a replica, or silently sacrificing availability via forced sync replication) -- requires a deliberately adversarial test (injected replication delay), not a happy-path check.

### Phase 6: Concurrency/Backpressure Stress Testing, Documentation & Polish
**Rationale:** Once every guarantee has been implemented, this phase proves them under genuine concurrent load and produces the two deliverables (DESIGN.md, README.md) that are graded equally alongside the code.
**Delivers:** Concurrent writer/reader stress tests across all three nodes; a stalled-replica test proving bounded memory and unaffected local/other-replica paths; DESIGN.md (guarantees, trade-offs, what was left out); README.md; final incremental commit history check.
**Addresses:** Tests and Deliverables table-stakes requirements from FEATURES.md.
**Avoids:** Pitfall 9 (scope creep) -- a final line-count/scope audit against the five stated guarantees before submission.

### Phase Ordering Rationale

- **Dependency-driven:** Protocol and Store (Phase 1) have zero networking dependency and must exist before any socket code; Primary (Phase 2) is the first real network surface; Replication (Phase 3) requires Phase 2 to have something to replicate; Convergence (Phase 4) requires Phase 3's queue/log; Read-Your-Writes (Phase 5) requires both the sequence mechanism and real cross-node replication to test the actual race, not a mock.
- **Architecture-driven grouping:** ARCHITECTURE.md isolates the replication subsystem (Phase 3-4) from the client-facing node handlers (Phase 2) specifically so the trickiest logic can be reasoned about and tested independently -- the roadmap phases should preserve that separation rather than merging replication and node-handling work.
- **Pitfall avoidance:** Each phase boundary corresponds to a cluster of pitfalls from PITFALLS.md's own "Phase to address" column (framing pitfalls -> Phase 1; concurrency pitfalls -> Phase 1-2; backpressure/convergence pitfalls -> Phase 3-4; read-your-writes pitfall -> Phase 5), so research and testing effort stays aligned with where bugs are actually likely to hide.
- **Sequence numbers as the unifying thread:** Per FEATURES.md's dependency notes, the sequence-number mechanism built in Phase 1 is deliberately reused -- unmodified -- in Phase 4 (convergence) and Phase 5 (read-your-writes) rather than rebuilt; the roadmap should treat this as one mechanism exercised progressively, not three separate features.

### Research Flags

Phases likely needing deeper research during planning:
- **Phase 4 (Convergence & Reconnect):** The replay-vs-snapshot decision and exact backoff/retry shape on disconnect are the most design-sensitive part of the system; architecture research flags this as "the one genuinely non-trivial table-stakes item" -- worth a `--research-phase` pass if the retention/pruning policy for the replay log is not obvious when work starts.
- **Phase 5 (Read-Your-Writes):** The bounded-wait mechanism (how long to wait, what to return on timeout, whether to fall back to the primary) has multiple valid variants (version-stamped wait vs. synchronous replicate-then-ack) -- worth confirming the chosen variant and its interaction with Phase 3's backpressure policy before coding, since PITFALLS.md explicitly warns these two choices can silently contradict each other.

Phases with standard patterns (skip research-phase):
- **Phase 1 (Protocol & Store):** Length-prefixed framing and `ConcurrentDictionary` usage are extremely well-documented, canonical .NET patterns (Stephen Cleary's framing writeup, official Channels/ConcurrentDictionary docs) -- no additional research needed.
- **Phase 2 (Primary Node):** `TcpListener`/`async` accept-loop-per-connection is a standard, widely-documented .NET 8 idiom.
- **Phase 6 (Stress Testing & Docs):** Testing approach and DESIGN.md structure are fully specified by the assignment itself and FEATURES.md's test-dependency notes; no external research needed.

## Confidence Assessment

| Area | Confidence | Notes |
|------|------------|-------|
| Stack | HIGH | All core APIs (`ReadExactlyAsync`, `ConcurrentDictionary`, `Channel<T>`, `BinaryPrimitives`) verified against official Microsoft Learn docs; no external dependencies required, minimizing version-compatibility risk |
| Features | HIGH (table stakes) / MEDIUM (differentiator patterns) | Table stakes trace directly to explicit assignment PDF text; differentiator implementation patterns (version-stamped reads, ack high-water marks) are corroborated by multiple independent distributed-systems sources but not assignment-specific |
| Architecture | HIGH | Framing, bounded-channel backpressure, and sequence-token read-your-writes are all well-established, independently verifiable patterns (official Channels docs, Cosmos DB session-token docs); component split is tailored to this exact line budget, not generic theory |
| Pitfalls | HIGH (framing/concurrency) / MEDIUM-HIGH (replication/consistency trade-offs) | Framing and concurrency primitives verified against .NET docs directly; replication/consistency pitfalls are standard distributed-systems patterns, cross-checked for internal consistency against the assignment's own constraints rather than a named system's postmortem |

**Overall confidence:** HIGH

### Gaps to Address

- **Read-your-writes variant choice (version-stamped wait vs. synchronous replicate-then-ack):** All four research files agree both are legitimate, but the assignment explicitly states "we are not looking for a particular choice." The roadmap/DESIGN.md must commit to one and ensure it does not contradict the backpressure phase's stated policy -- flag this as a decision to lock in during Phase 3/5 planning, not defer.
- **Replay log retention/pruning policy:** FEATURES.md and ARCHITECTURE.md note the in-memory replay log could in principle grow for the process lifetime (acceptable given no persistence requirement) or be pruned once all replicas ack past a point. Not a blocker, but should be explicitly decided (even if the decision is "do not prune, it is fine at this scale") during Phase 4 planning.
- **Bounded channel `FullMode` policy (`Wait` vs. `DropOldest`/`DropWrite`):** STACK.md presents this as a genuine fork affecting whether a slow replica can ever apply backpressure to the primary's apply path. Needs to be decided once, consistently, and stated in DESIGN.md during Phase 3 planning -- not left as an implicit default.

## Sources

### Primary (HIGH confidence)
- https://learn.microsoft.com/en-us/dotnet/api/system.io.stream.readexactlyasync?view=net-8.0 -- `ReadExactlyAsync` semantics and .NET 7+ availability
- https://learn.microsoft.com/en-us/dotnet/api/system.collections.concurrent.concurrentdictionary-2?view=net-8.0 -- thread-safety model, `GetOrAdd`/`AddOrUpdate` caveats
- https://learn.microsoft.com/en-us/dotnet/api/system.buffers.binary.binaryprimitives.writeint32bigendian -- length-prefix encoding API shape
- https://learn.microsoft.com/en-us/dotnet/core/extensions/channels -- bounded `Channel<T>` backpressure semantics
- https://learn.microsoft.com/en-us/azure/cosmos-db/consistency-levels -- session-token read-your-writes pattern (adapted, not copied)
- `RavenDB-Assignment-Distributed-Cache-v2.pdf` / `.planning/PROJECT.md` -- authoritative source for all table-stakes, anti-feature, and constraint classifications

### Secondary (MEDIUM confidence)
- Message Framing -- Stephen Cleary (https://blog.stephencleary.com/2009/04/message-framing.html) -- canonical length-prefixed TCP framing pattern
- https://milanjovanovic.tech/blog/backpressure-dotnet, https://thecodeman.net/posts/producer-consumer-with-channels-in-dotnet, https://the-runtime.dev/articles/channels-producer-consumer/ -- bounded `Channel<T>` as standard .NET backpressure mechanism, cross-checked across independent sources
- https://startdebugging.net/2026/09/migrate-a-test-project-from-xunit-v2-to-xunit-v3/ -- confirms default xUnit template provisions v2.9.x
- Chapter 04: Replication and Consistency -- System Design Notes (https://harut8.github.io/system-design/distributed-systems/04-replication-and-consistency/), Version Stamps -- Medium (https://medium.com/@parthnandode07/version-stamps-the-simple-trick-that-keeps-distributed-systems-sane-f727cce3fa23), Follower Reads Pattern (https://singhajit.com/distributed-systems/follower-reads/) -- version-stamp/sequence-number read-your-writes pattern, general distributed-systems literature

### Tertiary (LOW confidence)
- `BinaryFormatter` obsoletion timeline -- general .NET 8/9 knowledge, not re-verified against a dedicated fetch this session (well-established, non-controversial)

---
*Research completed: 2026-12-13*
*Ready for roadmap: yes*
