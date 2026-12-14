# Phase 5: Read-Your-Writes - Context

**Gathered:** 2026-12-14
**Status:** Ready for planning

<domain>
## Phase Boundary

Phases 1-4 already laid nearly all of the groundwork this phase needs: `KeyValueStore.LastAppliedSeq` is the per-node watermark, `WaitForAppliedSeqAsync(seq, ct)` already exists (built in Phase 3/4 specifically as "the primitive Phase 5's RYW-02 bounded read-wait is expected to reuse unmodified"), `CacheRequest.Seq` on a `Get` is already documented as the client's read-token field (D-02's dual-purpose convention), and `ResponseStatus.NotCaughtUp` already exists in the enum as a forward reference to this phase's timeout outcome. Phase 5 is the work of actually wiring these together: `CacheClient` tracks its own last-written seq and attaches it automatically to every `GetAsync`; `NodeServer.Handle`'s `Get` branch (today synchronous, immediate) becomes a bounded wait against `WaitForAppliedSeqAsync` before replying, returning `NotCaughtUp` if the wait times out; and a degraded-replica scenario (RYW-03) proves the Primary and the other Replica keep working normally throughout.

No new wire message type, no new `Op`, no new `ResponseStatus` value — every piece of protocol surface this phase needs was already added additively in earlier phases specifically to avoid retrofitting it now. No consistency-level configurability (CACHE-V2-02 is deferred to v2) — every `Get` with a nonzero `Seq` always waits up to the fixed timeout; a `Seq == 0` Get (a client that has never written, or doesn't care) never waits, which is already true by construction since `LastAppliedSeq >= 0` always holds.

Maps to requirements: **RYW-01, RYW-02, RYW-03**.

</domain>

<decisions>
## Implementation Decisions

### Read-token tracking (RYW-01)
- **D-34:** `CacheClient` tracks its own read-token as a ratcheting MAX of every seq it has ever been acked for, not a plain last-write-wins overwrite. Backed by an `Interlocked`-style compare-and-swap-to-max (same atomic-field discipline as `KeyValueStore.LastAppliedSeq`/`ReplicationSender.LastSentSeq`), so a late-arriving ack for an earlier write can never stomp a later write's higher seq if a single `CacheClient` instance is ever used concurrently from multiple callers. Costs nothing extra over a plain overwrite and removes a class of "which one landed last" bugs for free.
- **D-35:** Both `SetAsync` and `DelAsync` advance this token — DEL is a write for read-your-writes purposes, same as SET. A client that deletes a key and immediately `GetAsync`s it must see its own delete reflected (the tombstone, per D-11), not a stale pre-delete value it happened to still be caught up on.
- **D-36:** `GetAsync` attaches this tracked token automatically on every call (RYW-01's "no manual bookkeeping required by the caller") — the caller never passes a seq explicitly. This finally implements what `SetAsync`/`DelAsync`/`GetAsync`'s existing doc comments on `CacheClient` already forward-referenced as "Phase 5 makes ... record the acked seq into a `LastWrittenSeq` field."

### Bounded-wait timeout (RYW-02)
- **D-37:** A single fixed, named timeout constant (exact name Claude's discretion, e.g. `NodeServer.ReadYourWritesTimeout`) — not a per-call configurable parameter. Mirrors the existing `ChannelCapacity`/`ReconnectDelay` precedent (Phase 3 D-24, Phase 4 D-28): one thing to name, test against, and defend in DESIGN.md, no extra parameter surface on `CacheClient.GetAsync`.
- **D-38:** The timeout value is **~1 second**. Long enough that normal replication delay (sub-millisecond to low-millisecond on loopback) never legitimately trips it under correct operation; short enough that a test deliberately proving the timeout-triggers-`NotCaughtUp` path (via an injected delay held longer than the timeout) doesn't make the suite noticeably slow. Exact value (e.g. 800ms vs 1000ms vs 1200ms) is Claude's discretion within "about a second."

### Degraded-replica test scenario (RYW-03)
- **D-39:** RYW-03's test coverage exercises **both** degraded shapes, as separate test facts:
  - **Severed connection** — reuse Phase 4's existing D-30/D-31 mechanism (close the one accepted `TcpClient` on the Replica side via `ActiveClientsSnapshot`) so the Replica's `NodeServer`/`KeyValueStore` keep running underneath; this proves the Primary and the healthy Replica keep converging and serving read-your-writes correctly while one replica is merely unreachable.
  - **Fully stopped** — `StopAsync` a Replica's `NodeServer` entirely; this proves the Primary continues accepting writes and serving reads normally even when a replica is completely gone (listener closed, no process to reconnect to), which is a meaningfully different code path (connection refused / nothing listening) than a severed-but-still-running replica.
  - Both facts assert the same invariants on the Primary and on the still-healthy Replica: writes keep succeeding, read-your-writes keeps working, and (for the fully-stopped case) no exception escapes the Primary's write/read path over the stopped replica's dead connection.

### NotCaughtUp failure surface (RYW-02/RYW-03)
- **D-40:** A timed-out read-your-writes `Get` surfaces as a normal `CacheResponse{Status = ResponseStatus.NotCaughtUp}`, returned by `GetAsync` like any other outcome — never a thrown exception. Consistent with the existing precedent for every other negative-but-expected outcome in this protocol (`NotFound`, `NotPrimary`): the caller checks `.Status`. `ResponseStatus.NotCaughtUp` already exists in the enum for exactly this case — this decision is "use it as originally intended," not a new design.

### Claude's Discretion
- Exact name of the D-37 timeout constant and which type it lives on (`NodeServer` is the natural home, since that's where the wait is enforced — mirrors `ReplicationSender.ReconnectDelay` being named on the type that uses it).
- Exact timeout duration within "about 1 second" (D-38).
- How `NodeServer.Handle`'s `Get` branch becomes awaitable (today `Handle` is synchronous) and exactly how `HandleConnectionAsync`'s dispatch loop accommodates an async bounded wait on the Get path without breaking existing pipelining (D-15) or the existing inline-fast-path/dispatched-task split for replicated writes — architecture shape, not user vision, but must not regress Phase 2-4's pipelining or ordering guarantees.
- Exact mechanism for the D-39 "fully stopped" Replica test to later bring that Replica back if the same `NodeClusterFixture` instance is reused by subsequent tests (e.g. restart with a fresh `NodeServer` on the same port, vs. treating the fixture instance as consumed) — test infrastructure detail.
- Whether `WaitForAppliedSeqAsync`'s existing `CancellationToken` parameter is driven by a `CancellationTokenSource.CreateLinkedTokenSource` combining the connection's token with a `CancelAfter(timeout)`, or some other bounded-wait composition — implementation detail, the existing method signature already supports either.

</decisions>

<canonical_refs>
## Canonical References

**Downstream agents MUST read these before planning or implementing.**

### Assignment source
- `RavenDB-Assignment-Distributed-Cache-v2.pdf` — original assignment brief (untracked, local only). Grounds the read-your-writes core requirement this phase implements.

### Project planning docs
- `.planning/PROJECT.md` — Core Value; locked Key Decisions, including the sequence-number mechanism this phase reuses unmodified per the Research decision "sequence-number mechanism (STORE-02) is the single unifying thread reused unmodified for convergence (Phase 4) and read-your-writes (Phase 5)."
- `.planning/REQUIREMENTS.md` — `RYW-01`, `RYW-02`, `RYW-03` (this phase's requirements, full acceptance language); also `CACHE-V2-02` (deferred per-request consistency level — confirms D-37/D-38's "always wait up to the fixed timeout when Seq > 0" is the deliberate v1 choice, not an oversight) and `GUAR-01` (Phase 6 needs this phase's choices stated plainly in DESIGN.md).
- `.planning/ROADMAP.md` §Phase 5 — phase goal and the four success criteria this plan must satisfy.
- `.planning/STATE.md` — Accumulated Context notes read-your-writes is "enforced on the read side via bounded wait against `LastAppliedSeq`, not synchronous replicate-then-ack" — the architectural premise this phase's whole implementation rests on.

### Stack guidance
- `CLAUDE.md` §What NOT to Use — `Thread.Sleep`/`Task.Delay`-based test synchronization is banned; the injected-replication-delay test for RYW-02 must use a deterministic seam (see `ReplicationSender.BeforeSend` below), not a real sleep.

### Phase 1 — locked building blocks (the sequence mechanism this phase reads)
- `.planning/phases/01-wire-protocol-in-memory-store/01-CONTEXT.md` — D-10 (`LastAppliedSeq`, atomic `Interlocked.Read`), D-11 (DEL tombstone semantics — why a deleted key's seq is still comparable for D-35's "DEL also advances the token").
- `src/DistributedCache/Storage/KeyValueStore.cs` — `LastAppliedSeq`, `WaitForAppliedSeqAsync(seq, ct)` (built for exactly this phase, reused unmodified per its own doc comment), `TryGetEntry`.

### Phase 2 — locked building blocks (the dual-purpose Seq field and the Get/role routing this phase extends)
- `.planning/phases/02-node-listeners-primary-writes-local-reads/02-CONTEXT.md` — D-02 (`CacheRequest.Seq` dual-purpose convention — already documents "on an `Op.Get` request, `Seq` carries the client's own last-written sequence number, acting as the read-token for RYW-01/RYW-02"), D-14 (additive-enum precedent, why `ResponseStatus.NotCaughtUp` already exists rather than being added now).
- `src/DistributedCache/Networking/NodeServer.cs` — `Handle()` (gets the bounded-wait change on its `Get` branch), `HandleConnectionAsync` (dispatch loop whose inline-fast-path/dispatched-task split must accommodate an async Get wait).
- `src/DistributedCache/Networking/CacheClient.cs` — `SetAsync`/`DelAsync`/`GetAsync` (their existing doc comments already forward-reference this exact phase's `LastWrittenSeq` field), `SendAsync` (shared send path the token-attach logic hooks into).
- `src/DistributedCache/Protocol/Messages.cs` — `ResponseStatus.NotCaughtUp` (already exists, this phase is its first real producer/consumer), `CacheRequest`/`CacheResponse` (Seq's dual-purpose doc comment already describes this phase's usage).

### Phase 3 — locked building blocks (the deterministic test seam for injected replication delay)
- `.planning/phases/03-replication-backpressure/03-CONTEXT.md` — D-27 (per-replica observability surface — `Lag`/`ChannelCount`/`IsChannelFull` useful for asserting a replica is genuinely lagging in the RYW-02 injected-delay test).
- `src/DistributedCache/Networking/ReplicationSender.cs` — `BeforeSend` (the existing deterministic test-only seam — "awaited at the top of each sender-loop iteration... lets a test pause a replica's sender deterministically" — this is the injected-replication-delay mechanism for RYW-02's test, not a new seam).

### Phase 4 — locked building blocks (the degraded-replica mechanisms this phase's RYW-03 tests reuse)
- `.planning/phases/04-convergence-reconnect/04-CONTEXT.md` — D-30 (severed-connection-only disconnect semantics — the replica's store keeps running, directly reused for D-39's "severed connection" fact), D-31 (`ActiveClientsSnapshot` test seam for closing one specific accepted connection).
- `src/DistributedCache/Networking/NodeServer.cs` — `ActiveClientsSnapshot` (D-31, the severed-connection test trigger), `StopAsync` (the fully-stopped-replica test trigger for D-39's second fact).

</canonical_refs>

<code_context>
## Existing Code Insights

### Reusable Assets
- `KeyValueStore.WaitForAppliedSeqAsync(seq, ct)` — already exists, already documented as this phase's bounded-wait primitive; no changes needed to the store itself.
- `ReplicationSender.BeforeSend` — existing deterministic test-only seam, directly reusable to hold up delivery to one specific replica long enough for a test to prove the RYW-02 wait-then-catch-up path.
- `NodeServer.ActiveClientsSnapshot` / `StopAsync` — existing test seams for, respectively, severing one connection and fully stopping a node; both reused as-is for D-39's two test facts.
- `CacheResponse`'s existing `Seq` field and `ResponseStatus.NotCaughtUp` — no protocol/schema changes needed anywhere in this phase.

### Established Patterns
- Named constants for timing/capacity decisions (`ChannelCapacity`, `ReconnectDelay`) — D-37's timeout constant follows this same convention.
- `Interlocked`-backed atomic fields for cross-task-visible counters/watermarks (`LastAppliedSeq`, `LastSentSeq`, `ReconnectAttempts`) — D-34's ratcheting max token follows the same discipline.
- Status-based (not exception-based) negative outcomes (`NotFound`, `NotPrimary`) — D-40 extends this to `NotCaughtUp`.
- Deterministic test seams over `Task.Delay`/`Thread.Sleep` (`BeforeHandle`, `BeforeSend`) — the RYW-02 injected-delay test reuses `BeforeSend` rather than inventing a new mechanism.

### Integration Points
- `NodeServer.Handle()`'s `Get` branch currently returns synchronously and immediately — this phase's core integration point is making that branch (and only that branch) await `WaitForAppliedSeqAsync` with a bounded timeout before building its response.
- `CacheClient`'s three `SendAsync`-based methods (`SetAsync`/`DelAsync`/`GetAsync`) currently always pass `Seq: 0` — this phase's core client-side integration point is replacing that hardcoded `0` with the tracked token on `GetAsync`, and updating the token from the ack on `SetAsync`/`DelAsync`.

</code_context>

<specifics>
## Specific Ideas

- The user confirmed every "Recommended" option across all four discussed areas — this phase's implementation path has unusually low ambiguity because Phases 1-4 already forward-engineered the exact primitives (`WaitForAppliedSeqAsync`, `ResponseStatus.NotCaughtUp`, the `Seq` dual-purpose doc comments) this phase needs, rather than this being a case of the user having no opinion.
- Worth a line in DESIGN.md: the fact that `ResponseStatus.NotCaughtUp`, `WaitForAppliedSeqAsync`, and the Seq-as-read-token convention were all added in earlier phases specifically as forward references to this one is itself evidence of deliberate design, not improvisation — directly supports GUAR-01's "the choice was made deliberately, not by accident."

</specifics>

<deferred>
## Deferred Ideas

None — discussion stayed within phase scope. (`CACHE-V2-02`, configurable per-request consistency level, was already deferred to v2 in REQUIREMENTS.md before this discussion; D-37/D-38 confirm it stays deferred, not introduce a new deferral.)

</deferred>

---

*Phase: 5-Read-Your-Writes*
*Context gathered: 2026-12-14*
