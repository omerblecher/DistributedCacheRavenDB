# Phase 1: Wire Protocol & In-Memory Store - Context

**Gathered:** 2026-12-13
**Status:** Ready for planning

<domain>
## Phase Boundary

This phase delivers two sockets-free building blocks that every later phase depends on:

1. A correct wire **framing/encoding layer** — length-prefixed frames carrying a JSON-encoded message, round-trippable over any `Stream` (no `TcpClient`/`TcpListener` involved yet — tested via in-memory streams or pipe pairs).
2. A thread-safe, **sequence-stamped in-memory Store** — `SET`/`DEL`/`GET` semantics with atomic `(value, seq)` entries, safe under concurrent access, exposing both per-key sequence numbers and a global `LastAppliedSeq` counter that Phase 4 (Convergence) and Phase 5 (Read-Your-Writes) will reuse unmodified.

No real TCP sockets, no primary/replica roles, no replication — that starts in Phase 2.

Maps to requirements: **PROTO-01, PROTO-02, STORE-01, STORE-02**.

</domain>

<decisions>
## Implementation Decisions

### Message schema & envelope
- **D-01:** One shared schema serves both client-facing and inter-node traffic (per PROTO-02). `Op` enum has three values: `Set`, `Del`, `Get`. A separate, lightweight `Ack`/`Response` type exists for replies — requests and responses are distinct but related structs, not one overloaded type.
- **D-02:** The `Seq` field is dual-purpose: on `Set`/`Del` requests it's ignored (Primary assigns it on apply); on `Get` requests the client sets `Seq` to its own last-written sequence number, acting as the read-token. This is the same field reused by meaning, not a separate `ReadToken` field — keeps the schema minimal and sets up Phase 5's read-your-writes mechanism directly.
- **D-03:** `Value` is null/empty string for `Del` and `Get` requests — plain convention, no special-casing in the schema shape.
- **D-04:** The schema includes a correlation/request ID field (distinct from `Seq`) so a single connection can support multiple in-flight requests (pipelining) rather than strictly one-at-a-time request/response.

### Wire payload encoding
- **D-05:** Frame payload is **JSON** (`System.Text.Json`), wrapped in length-prefixed framing. Chosen over a hand-written binary layout — the assignment explicitly allows any payload format, and this keeps the message types directly inspectable/debuggable.
- **D-06:** The 4-byte length prefix is **big-endian** and covers the entire JSON-encoded frame body (the whole serialized message, not just the value). Use `BinaryPrimitives.WriteInt32BigEndian`/`ReadInt32BigEndian`.
- **D-07:** The framing reader enforces a **fixed max frame size** and throws if the length prefix exceeds it — a cheap guard against a corrupt length value forcing a huge allocation, worth having since "correctly handle message framing" is one of the assignment's Core Requirements.

### Store concurrency & seq ownership
- **D-08:** Backing structure is `ConcurrentDictionary<string, (string? Value, long Seq)>` — idiomatic .NET choice, lock-free reads, per-bucket write locking.
- **D-09:** The Store owns sequence allocation via an internal `Interlocked.Increment` counter, exposed through **two apply methods**:
  - `ApplyLocal(Op, Key, Value)` — allocates the next `Seq` itself; used by the Primary's own writes (Phase 2+).
  - `ApplyReplicated(Op, Key, Value, Seq)` — applies a caller-supplied `Seq` idempotently (no-op if `Seq <= LastAppliedSeq`); used by a Replica applying replicated operations (Phase 4+).

  Both methods exist on the Store now, even though only `ApplyLocal` has a caller in this phase — Phase 2–4 reuse this same Store type for both Primary and Replica roles without changing its public shape.
- **D-10:** The Store exposes a global `LastAppliedSeq` (separate from each key's own `Seq`), updated atomically on every apply regardless of which apply method was used. Built now so Phase 4 (CONV-02 idempotent replay) and Phase 5 (RYW-02 bounded-wait reads) reuse it unmodified rather than retrofitting it onto the Store's internals later.

### DEL semantics
- **D-11:** `Del` writes a **tombstone** — the key stays in the dictionary with `Value = null` and its own `Seq = N`. It is never hard-removed. This makes idempotent re-delivery (CONV-02) correct by construction: there's always a per-key entry to compare `Seq` against, regardless of operation type.
- **D-12:** `Get` does **not** distinguish "deleted" from "never existed" in its response — both simply report not-found (`Value == null`). No extra protocol surface for this distinction; out of the assignment's scope.

### Claude's Discretion
- Exact field names/types in the message/Ack structs (e.g. naming the correlation ID field) — pick whatever reads cleanest in C#, consistent with D-01–D-04.
- Max frame size cap value (D-07) — pick a small, defensible constant (e.g. low single-digit MB) and state the reasoning in DESIGN.md.
- Solution/project structure (how the Protocol and Store code is organized into projects/folders/namespaces) — this is a greenfield repo with no code yet; Claude sets up the initial `.sln`/`.csproj` layout since this is architecture, not user vision.

</decisions>

<canonical_refs>
## Canonical References

**Downstream agents MUST read these before planning or implementing.**

### Assignment source
- `RavenDB-Assignment-Distributed-Cache-v2.pdf` — original assignment brief (untracked, local only). Core Requirements (Stream Framing, Concurrency, Backpressure, Convergence, Read-Your-Writes, Stated Guarantees), Constraints, and Deliberate Simplifications sections ground every decision in this phase and beyond.

### Project planning docs
- `.planning/PROJECT.md` — Core Value, locked Key Decisions (topology, test framework, .NET version, line budget).
- `.planning/REQUIREMENTS.md` — PROTO-01, PROTO-02, STORE-01, STORE-02 (this phase's requirements, full acceptance language); also CONV-02, RYW-02 (why `LastAppliedSeq` is being built now in D-10).
- `.planning/ROADMAP.md` §Phase 1 — phase goal and the four success criteria this plan must satisfy.

### Stack guidance
- `CLAUDE.md` §Technology Stack — recommended BCL types (`Stream.ReadExactlyAsync`, `BinaryPrimitives`, `ConcurrentDictionary`) and the explicit "What NOT to Use" table (no `BinaryReader`/`BinaryWriter` for framing, no delimiter-based framing, no `BinaryFormatter`). Directly informs D-06/D-07/D-08.

</canonical_refs>

<code_context>
## Existing Code Insights

This is a **greenfield repository** — no `.sln`, `.csproj`, or source files exist yet. There is nothing to reuse or integrate with; this phase establishes the first code in the repo.

### Reusable Assets
- None — first phase.

### Established Patterns
- None yet. CLAUDE.md's Technology Stack section stands in for "established patterns" until real code exists (see Canonical References above).

### Integration Points
- None yet. Phase 2 (Node Listeners) will be the first consumer of both the framing helpers and the Store built here.

</code_context>

<specifics>
## Specific Ideas

- The Store's public API is deliberately shaped around two apply paths (`ApplyLocal` / `ApplyReplicated`) specifically so Phase 2 (Primary local writes), Phase 3 (replication), and Phase 4 (replica apply/convergence) can reuse this exact Store type for every node role without modification — confirm this shape still fits before replanning if Phase 2/4 research surfaces a different need.
- JSON was chosen deliberately over hand-written binary encoding, diverging from CLAUDE.md's stack-doc default recommendation — this is a conscious user choice (debuggability over wire compactness/line-count optics), not an oversight. Worth a one-line mention in DESIGN.md's "what I chose and why" per GUAR-01.

</specifics>

<deferred>
## Deferred Ideas

None — discussion stayed within phase scope.

</deferred>

---

*Phase: 1-Wire Protocol & In-Memory Store*
*Context gathered: 2026-12-13*
