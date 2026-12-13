# Phase 3: Replication & Backpressure - Context

**Gathered:** 2026-12-13
**Status:** Ready for planning

<domain>
## Phase Boundary

This phase wires the Primary's already-applied writes (Phase 2) onto two new, persistent outgoing TCP connections — one to Replica B, one to Replica C — so every `SET`/`DEL` the Primary applies locally eventually reaches both Replicas and gets applied there via the already-idempotent `KeyValueStore.ApplyReplicated` (built in Phase 1 for exactly this purpose). Each replica's delivery path is bounded and isolated: a slow or dead replica may fall behind or stop receiving entirely, but it must never slow down the Primary's client-facing ack latency, the other replica's delivery, or any node's local `GET`s.

No reconnect-after-drop logic, no handshake, no catch-up-from-a-specific-point mechanism — those are Phase 4's job (`CONV-01`). Phase 3 connects to both replicas once at startup and keeps replicating while connected; a broken connection in this phase is a terminal, un-recovered state for that connection, modeled identically to "replica fully backpressured."

Maps to requirements: **REPL-01, REPL-02, REPL-03**.

</domain>

<decisions>
## Implementation Decisions

### Connection lifecycle (no reconnect yet)
- **D-22:** The Primary dials both Replicas once at startup, on the fixed ports already established in Phase 2 (`NodePorts.ReplicaB`/`ReplicaC`, D-20). There is no reconnect-on-failure loop in this phase — a dropped Primary→Replica connection is left dropped; Phase 4's `CONV-01` Hello-handshake is the actual reconnect mechanism and would make any reconnect loop built now throwaway work.
- **D-23:** When a replica's TCP connection actually fails (not just slow), that replica's dedicated sender task exits. Nothing resumes draining that replica's channel afterward, so the channel behaves exactly like "fully backpressured" once it fills — a broken connection and a stalled-but-connected replica are mechanically indistinguishable, with no special-case detection or branching for "disconnected" vs. "slow." This is what makes `REPL-03`'s guarantee ("disconnected or fully backpressured... stays at its fixed, named capacity") true by construction rather than by a separate code path.

### Channel capacity & blocking model
- **D-24:** Each replica's bounded replication channel has capacity **256**, using `BoundedChannelFullMode.Wait` (per `REPL-02`'s explicit "blocking (`Wait`) backpressure" requirement).
- **D-25:** Exactly **one dedicated, serialized producer per replica** feeds that replica's channel — never one independently-blocked task per write. When the channel is full and `Wait` blocks, only that single per-replica producer is ever paused, regardless of how many more writes land on the Primary in the meantime. This is the mechanism that actually satisfies `REPL-03`'s "no unbounded memory growth" under sustained writes against a stuck replica — a one-task-per-write model would instead accumulate one permanently-blocked task (and its captured write data) per write issued while that replica is stuck, which is the exact failure `REPL-03` rules out.

### Producer architecture (shared op log)
- **D-26:** A shared, append-only, in-memory op log backs both replicas' producers. `KeyValueStore.ApplyLocal` appends each applied op to this log as a cheap side effect of its existing seq-allocate-and-publish critical section (`_applyLocalLock`, Phase 1 D-09) — pure in-memory work, no I/O, nothing new held across an `await`. Each replica's producer is a single task that walks this log forward from its own independent cursor, at its own pace, completely decoupled from the Primary's write-apply/ack path and from the other replica's cursor. This is also the foundation Phase 4's `CONV-01`/`CONV-03` replay-on-reconnect needs — Phase 3 builds the log structure; Phase 4 adds the Hello-handshake and catch-up-from-cursor logic on top of it, rather than retrofitting a log in later.
  - **Resolves the apparent REPL-02 tension:** `REPL-02` requires blocking (`Wait`) backpressure per replica that never blocks the client's ack path. This is reconciled by decoupling: the op-log append (cheap, always succeeds immediately) is what the apply/ack path touches; the `Wait`-blocking channel write is only ever performed by a replica's own dedicated producer task, which has nothing to do with any client's in-flight ack.

### Observability
- **D-27:** Each replica's producer exposes per-replica lag/backpressure state — at minimum, that replica's own last-sent/acked cursor compared against the Primary's `LastAppliedSeq` (a lag count), and/or a simple "this replica's channel is currently full" indicator. This lets tests assert `REPL-02`/`REPL-03`'s guarantees directly (a replica is genuinely behind/backpressured) rather than inferring it from timing, and gives DESIGN.md a concrete paragraph on what's observable about a degraded replica.

### Claude's Discretion
- Exact shape/type of the shared op log (e.g., a `List<T>` under the existing `_applyLocalLock`, vs. a small dedicated type) — implementation detail, not user vision; keep it inside `KeyValueStore` or directly adjacent to it since the append happens inside `ApplyLocal`'s critical section.
- Whether each replica's "producer" (log cursor → channel) and "sender" (channel → socket) are the same task or two cooperating tasks — architecture shape.
- Exact form of the D-27 observability surface (lag count only, a bool, or both) and where it's exposed (on `NodeServer`, a new small type, etc.) — pick whatever is simplest to assert against in tests.
- Whether the op log additionally needs any trimming/capping within Phase 3 itself — no, per `PROJECT.md`'s deferred `REPL-V2-01` and `REQUIREMENTS.md`'s `CONV-03` ("retains its... replay log for the life of the process, no pruning"), unbounded op-log growth over the process lifetime is an already-accepted v1 simplification, distinct from the channel's own fixed capacity (D-24).

</decisions>

<canonical_refs>
## Canonical References

**Downstream agents MUST read these before planning or implementing.**

### Assignment source
- `RavenDB-Assignment-Distributed-Cache-v2.pdf` — original assignment brief (untracked, local only). Grounds `REPL-01`/`REPL-02`/`REPL-03`'s replication and backpressure requirements.

### Project planning docs
- `.planning/PROJECT.md` — Core Value; locked Key Decisions; the deferred `REPL-V2-01` (ack-based high-water mark/pruning) that justifies D-26's "no pruning in v1" discretion note.
- `.planning/REQUIREMENTS.md` — `REPL-01`, `REPL-02`, `REPL-03` (this phase's requirements, full acceptance language); also `CONV-01`/`CONV-02`/`CONV-03` (why the op log built in D-26 is shaped the way it is) and `REPL-V2-01` (deferred ack-based pruning).
- `.planning/ROADMAP.md` §Phase 3 — phase goal and the three success criteria this plan must satisfy.

### Stack guidance
- `CLAUDE.md` §Technology Stack and §Stack Patterns by Variant — bounded `Channel<T>` with `FullMode.Wait` as the chosen backpressure mechanism (directly informs D-24/D-25); the fixed-list-of-`TcpClient`s-with-simple-retry pattern (informs why D-22 explicitly declines to build that retry loop yet); the single-writer-per-socket rule (constrains how each replica's sender task is built, same discipline as Phase 2's `NodeServer`/`CacheClient`).

### Phase 1 — locked building blocks (this phase's apply-side consumer)
- `.planning/phases/01-wire-protocol-in-memory-store/01-CONTEXT.md` — D-08/D-09/D-10 (Store's two apply paths, `_applyLocalLock` discipline, `LastAppliedSeq`); D-11 (DEL tombstone semantics, why `ApplyReplicated`'s idempotency gate needs no per-op-type branching).
- `src/DistributedCache/Storage/KeyValueStore.cs` — `ApplyLocal` (D-26's append point), `ApplyReplicated` (the replica-side apply this phase's replica apply-loop calls; idempotent via `seq <= LastAppliedSeq`), `LastAppliedSeq`.

### Phase 2 — locked building blocks (this phase's transport foundation)
- `.planning/phases/02-node-listeners-primary-writes-local-reads/02-CONTEXT.md` — D-20 (fixed replica ports, built specifically so "Phase 3's Primary dials these same constants directly"); D-21 (test parallelization constraint, applies to this phase's tests too).
- `.planning/phases/02-node-listeners-primary-writes-local-reads/02-PATTERNS.md` — single-writer-per-socket fan-in channel pattern (`NodeServer.HandleConnectionAsync`'s per-connection response channel) as the direct analog for each replica's sender task; `CacheClient`'s `_sendLock` as the analog for guarding a single outgoing socket.
- `src/DistributedCache/Networking/NodeServer.cs` — existing `Handle()` Op/role routing; this phase's replication hook attaches after `ApplyLocal` returns, without touching the existing ack-return path.
- `src/DistributedCache/Networking/NodePorts.cs` — `ReplicaB`/`ReplicaC` constants the Primary dials (D-22).
- `src/DistributedCache/Networking/CacheClient.cs` — the existing `TcpClient`-wrapper pattern (connect, `NoDelay = true`, background reader loop, socket-closure-not-cancellation teardown) that this phase's replica connections should mirror, since the Primary acts as a client toward each Replica's listener.
- `src/DistributedCache/Protocol/Messages.cs` — `CacheRequest`/`Op`/`ResponseStatus`; replication traffic reuses this same schema (no new message type) per `PROTO-02`.

</canonical_refs>

<code_context>
## Existing Code Insights

### Reusable Assets
- `KeyValueStore.ApplyLocal`/`ApplyReplicated` (`KeyValueStore.cs`) — both already exist and need no signature changes; D-26 only adds an append as a side effect inside `ApplyLocal`'s existing lock.
- `NodePorts.ReplicaB`/`ReplicaC` — the Primary's two outgoing connection targets, already fixed constants.
- `MessageFraming.WriteMessageAsync`/`ReadMessageAsync` — reused as-is for the Primary→Replica wire traffic; same framing, same schema.
- The single-writer-per-socket fan-in channel pattern from `NodeServer.HandleConnectionAsync` — directly analogous to each replica's sender task (one channel, one dedicated drain-and-write task, per outgoing connection).

### Established Patterns
- `_applyLocalLock`-scoped, I/O-free critical section (`KeyValueStore.cs` D-09) — D-26's op-log append belongs inside this same critical section, continuing the existing discipline rather than adding a second lock.
- Socket-closure-not-cancellation for unblocking a pending read/teardown (`NodeServer.StopAsync`, `CacheClient.DisposeAsync`) — applies the same way to each replica connection's teardown in this phase.
- `[Collection("NodeCluster")]` + `NodeClusterFixture` test infrastructure (Phase 2) — this phase's socket-based replication tests reuse the same fixture/collection rather than building new test plumbing.

### Integration Points
- `src/DistributedCache/Networking/NodeServer.cs`'s `Handle()` method is where a Primary's successful `ApplyLocal` call currently returns an ack with nothing else happening — this phase adds the op-log append (D-26) right there, still inside `ApplyLocal`, with zero change to the ack-return path itself.
- `src/DistributedCache/Program.cs` currently starts three independent `NodeServer`s with no cross-node wiring — this phase is the first place the Primary needs a reference to each Replica's address to open outgoing connections (via `NodePorts`), and each Replica's `NodeServer`/`KeyValueStore` becomes the target of an incoming replication connection that must apply via `ApplyReplicated`, not `ApplyLocal`.

</code_context>

<specifics>
## Specific Ideas

- The REPL-02 tension between "blocking Wait backpressure" and "must never block the client's write-ack path" is real on first read of REQUIREMENTS.md, but resolved by architecture, not by picking a different FullMode: the op-log append (always fast, always succeeds) is what the ack path touches; only each replica's own dedicated producer ever experiences the `Wait` block. Any plan/implementation that has the client-facing `Handle()`/ack path itself calling a blocking `channel.Writer.WriteAsync` has misread this decision — flag it in review if seen.
- D-26's shared op log is deliberately scoped as "just enough structure for Phase 3's two independent per-replica cursors to work" — it is not yet Phase 4's full `Hello{lastAppliedSeq}` replay mechanism (no handshake, no "replay missed ops to a reconnecting replica" entry point). Phase 4 extends this same structure; Phase 3 should not build Phase 4's handshake logic prematurely.

</specifics>

<deferred>
## Deferred Ideas

None — discussion stayed within phase scope.

</deferred>

---

*Phase: 3-Replication & Backpressure*
*Context gathered: 2026-12-13*
