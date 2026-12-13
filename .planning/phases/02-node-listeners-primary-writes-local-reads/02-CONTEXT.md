# Phase 2: Node Listeners — Primary Writes & Local Reads - Context

**Gathered:** 2026-12-13
**Status:** Ready for planning

<domain>
## Phase Boundary

This phase wires the Phase 1 building blocks (`CacheRequest`/`CacheResponse` schema, `MessageFraming`, `KeyValueStore`) onto real TCP sockets for the first time. Three node listeners stand up in one process over loopback: one Primary (Node A) and two Replicas (Node B, Node C), each wrapping its own `KeyValueStore` instance. The Primary accepts `SET`/`DEL`, applies them via `KeyValueStore.ApplyLocal`, and acks with the assigned sequence number immediately — before any replica is contacted (there is no replica contact yet; that's Phase 3). Every node, including the Replicas, serves `GET` from its own local store.

No replication wiring, no cross-node traffic, no convergence — those start in Phase 3.

Maps to requirements: **PRIM-01, PRIM-02**.

</domain>

<decisions>
## Implementation Decisions

### Replica write rejection
- **D-13:** A Replica receiving a `Set`/`Del` request returns `CacheResponse` with the new `NotPrimary` status (see D-14) and the same `RequestId`, then keeps the connection open — the client can keep issuing other requests (e.g. retry on the Primary) without reconnecting.
- **D-14:** A new `ResponseStatus.NotPrimary` value is added to the existing (Phase 1-locked) enum, alongside `Ok`/`NotFound`/`NotCaughtUp`/`Error`. This is additive, not a breaking change to the schema — it lets tests assert "wrong node" specifically instead of overloading generic `Error`.

### Connection concurrency model
- **D-15:** Each connection's read loop dispatches every request it receives to its own concurrent task immediately — it does not wait for the prior request to finish before reading and dispatching the next. Pipelining (enabled by Phase 1's `RequestId` field, D-04) is a real Phase 2 behavior, not just a schema capability reserved for later.
- **D-16:** Responses are written back as soon as each task completes, **not** in arrival order. The client matches a response to its request via `RequestId`, never by socket position. A slow request must not head-of-line-block faster ones behind it on the same connection.
- **D-17:** Dispatch is **unbounded** per connection — no cap on in-flight request tasks per socket in this phase. (Phase 3's `REPL-02`/`REPL-03` bounded replication channels are the actual backpressure mechanism for this project; this unbounded choice applies only to client-facing request dispatch, not replication.)
- **Claude's discretion:** the single-writer-per-socket mechanism that makes out-of-order response writes safe (e.g. a `Channel<CacheResponse>` per connection drained by one dedicated writer task) — per `CLAUDE.md`'s `NetworkStream` concurrency rule, nothing may call `WriteAsync` on the same stream from more than one place concurrently. Implementation detail, not user vision.

### CacheClient scope now
- **D-18:** A real `CacheClient` type is built in **this** phase, not deferred to Phase 5 — `Connect`, `SetAsync`, `DelAsync`, `GetAsync`, built over a `TcpClient` plus the Phase 1-locked `MessageFraming`/`CacheRequest` schema. Phase 5 extends this same type with read-token tracking (RYW-01) rather than creating a client from scratch.
- **D-19:** `CacheClient` runs its own background reader loop and correlates responses to pending calls by `RequestId` (e.g. a `ConcurrentDictionary<long, TaskCompletionSource<CacheResponse>>`), so multiple calls can be in flight concurrently on one connection. This mirrors the server's pipelining model (D-15/D-16) — the client is not artificially serialized while the server supports concurrency.

### Node addressing & bootstrap
- **D-20:** Fixed, known loopback TCP ports per role, defined as named constants (e.g. Primary = 15001, Replica B = 15002, Replica C = 15003) — not ephemeral/OS-assigned port 0. Phase 3's Primary dials these same constants directly when it opens its two outgoing replica connections (per `CLAUDE.md`'s "fixed list of `TcpClient` connections, created once at startup" guidance).
- **D-21:** Socket/integration tests that stand up the 3-node cluster run with xUnit test-collection parallelization disabled (e.g. a shared `[CollectionDefinition]`/`[Collection]` grouping, or assembly-level `DisableParallelization`), so fixed ports never collide across concurrently-running test classes within the same test run.

### Claude's Discretion
- Whether Primary/Replica roles are expressed as one `NodeServer` type parameterized by role, or as distinct classes — architecture shape, not user vision.
- Exact port constant values beyond "fixed and known" (D-20) — pick free, defensible high loopback ports and state them in code.
- Listener/connection shutdown and dispose ordering — "do something reasonable and move on," per `PROJECT.md`'s explicit exclusion of production-polished teardown.

</decisions>

<canonical_refs>
## Canonical References

**Downstream agents MUST read these before planning or implementing.**

### Assignment source
- `RavenDB-Assignment-Distributed-Cache-v2.pdf` — original assignment brief (untracked, local only). Grounds PRIM-01/PRIM-02 and the "Primary accepts all writes, any node serves reads" requirement this phase implements.

### Project planning docs
- `.planning/PROJECT.md` — Core Value; locked Key Decisions (topology, test framework, .NET version, line budget); the "minimal client class usable directly from tests" requirement that D-18/D-19 fulfill now.
- `.planning/REQUIREMENTS.md` — PRIM-01, PRIM-02 (this phase's requirements, full acceptance language); also REPL-01 (why Phase 3's Primary needs known replica addresses, informing D-20).
- `.planning/ROADMAP.md` §Phase 2 — phase goal and the three success criteria this plan must satisfy.

### Stack guidance
- `CLAUDE.md` §Technology Stack — `TcpListener`/`TcpClient`/`NetworkStream`, the Task-per-connection idiom, and the single-writer-per-socket rule that directly constrains D-15/D-16's implementation (not the decision itself, but how it must be built safely).

### Phase 1 — locked building blocks (this phase's first consumer)
- `.planning/phases/01-wire-protocol-in-memory-store/01-CONTEXT.md` — Phase 1 decisions D-01–D-12: message schema shape, JSON framing, Store's two apply paths, DEL tombstone semantics. All reused unmodified here.
- `src/DistributedCache/Protocol/Messages.cs` — `CacheRequest`/`CacheResponse`/`Op`/`ResponseStatus` (D-14 adds one new enum value here; nothing else in this file changes).
- `src/DistributedCache/Protocol/MessageFraming.cs` — `WriteMessageAsync`/`ReadMessageAsync`, used as-is by both the node listeners and `CacheClient`.
- `src/DistributedCache/Storage/KeyValueStore.cs` — `ApplyLocal` (first real caller is this phase's Primary connection handler), `ApplyReplicated` (not called until Phase 4), `TryGetEntry`, `LastAppliedSeq`. Note: `Op.Get` must never reach `ApplyLocal`/`ApplyReplicated` — both throw `ArgumentOutOfRangeException` for it — so the connection handler must branch `Get` away from the apply path before calling into the Store.

</canonical_refs>

<code_context>
## Existing Code Insights

### Reusable Assets
- `CacheRequest`/`CacheResponse` (`Messages.cs`) — the wire schema this phase's listeners and `CacheClient` both serialize/deserialize; no changes needed beyond D-14's new `ResponseStatus` value.
- `MessageFraming.WriteMessageAsync`/`ReadMessageAsync` (`MessageFraming.cs`) — drop-in framing for both server-side connection handlers and `CacheClient`.
- `KeyValueStore` (`KeyValueStore.cs`) — one instance per node; `ApplyLocal` for the Primary's writes, `TryGetEntry`/`LastAppliedSeq` for every node's `GET` handling.

### Established Patterns
- JSON payload over big-endian length-prefixed framing (Phase 1 D-05/D-06) — no binary encoding, no delimiter framing.
- `ConcurrentDictionary`-backed store with a single narrow lock scoped only to `ApplyLocal`'s seq-allocate-and-publish step, never held across I/O (Phase 1 D-09, fixed in `01-REVIEW.md` CR-01).

### Integration Points
- `src/DistributedCache/Program.cs` is currently a one-line placeholder ("node bootstrap not yet implemented (Phase 2)") — this phase replaces it with real node startup (3 listeners, fixed ports per D-20).
- `tests/DistributedCache.Tests/` currently has no socket-based tests — Phase 2 introduces the first ones, subject to D-21's parallelization constraint.

</code_context>

<specifics>
## Specific Ideas

- Pipelining (D-15/D-16) and a concurrent-capable `CacheClient` (D-19) together mean this phase actually exercises the `RequestId` correlation field Phase 1 built but never used (D-04) — Phase 2 is where that field starts doing real work.
- Fixed ports (D-20) are a direct consequence of Phase 3's needs, not just this phase's — flagged explicitly so the planner doesn't pick ephemeral ports in isolation and break Phase 3's assumption.

</specifics>

<deferred>
## Deferred Ideas

None — discussion stayed within phase scope.

</deferred>

---

*Phase: 2-Node Listeners — Primary Writes & Local Reads*
*Context gathered: 2026-12-13*
