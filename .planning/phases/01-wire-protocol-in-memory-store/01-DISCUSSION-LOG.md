# Phase 1: Wire Protocol & In-Memory Store - Discussion Log

> **Audit trail only.** Do not use as input to planning, research, or execution agents.
> Decisions are captured in CONTEXT.md — this log preserves the alternatives considered.

**Date:** 2026-12-13
**Phase:** 1-Wire Protocol & In-Memory Store
**Areas discussed:** Message schema & envelope, Wire payload encoding, Store concurrency & seq ownership, DEL semantics (tombstone vs. remove)

---

## Message schema & envelope

| Option | Description | Selected |
|--------|-------------|----------|
| SET, DEL, GET + Ack | One enum covers requests and a generic Ack/Response — same struct shape both directions | |
| SET, DEL, GET only (separate Ack type) | Requests and a distinct lightweight Ack/Response type exist as two related but separate structs | ✓ |
| You decide | Claude picks based on what keeps Phase 2/3 simplest | |

**User's choice:** SET, DEL, GET only (separate Ack type)

| Option | Description | Selected |
|--------|-------------|----------|
| Same Seq field, dual purpose | Seq is empty/ignored on SET/DEL; on GET, client sets Seq as its read-token | ✓ |
| Separate ReadToken field | Seq is write-only; GET carries a distinct ReadToken field | |
| You decide | Claude picks the minimal shape | |

**User's choice:** Same Seq field, dual purpose

| Option | Description | Selected |
|--------|-------------|----------|
| Null/empty string | Value is unset for DEL and GET — convention only | ✓ |
| Omit conceptually, but field still always present | Same wire shape, documentation of convention | |
| You decide | Claude picks the convention | |

**User's choice:** Null/empty string

| Option | Description | Selected |
|--------|-------------|----------|
| No — one in-flight request per connection | Client awaits each response before sending the next; no correlation ID | |
| Yes — add a correlation/request ID now | Support pipelined concurrent requests per connection from the start | ✓ |
| You decide | Claude picks based on Phase 2's test client needs | |

**User's choice:** Yes — add a correlation/request ID now
**Notes:** None.

---

## Wire payload encoding

| Option | Description | Selected |
|--------|-------------|----------|
| Hand-written binary (opcode byte + length-prefixed UTF-8 fields) | Smaller wire size, no JSON dependency, reads as deliberate protocol design | |
| JSON payload (still length-prefixed framing) | System.Text.Json inside the same 4-byte length-prefix framing — explicitly allowed by the assignment | ✓ |
| You decide | Claude picks based on line count vs. defensibility | |

**User's choice:** JSON payload (still length-prefixed framing)
**Notes:** Diverges from CLAUDE.md's stack-doc default recommendation (hand-written binary) — a deliberate choice for debuggability, captured in CONTEXT.md `<specifics>` as worth a one-line DESIGN.md mention.

| Option | Description | Selected |
|--------|-------------|----------|
| Big-endian, whole frame body | BinaryPrimitives.WriteInt32BigEndian; length counts everything up to the next frame | ✓ |
| Little-endian, same scope | Host-native, since both ends are the same process | |
| You decide | Claude picks the conventional choice | |

**User's choice:** Big-endian length prefix covering the whole frame body

| Option | Description | Selected |
|--------|-------------|----------|
| Yes — cap, throw on violation | Small, defensible guard against a corrupt length prefix causing huge allocation | ✓ |
| No — trust the length prefix | Loopback, same-process, no untrusted input | |
| You decide | Claude picks based on defensibility vs. complexity | |

**User's choice:** Yes — cap at a fixed max frame size, throw on violation

---

## Store concurrency & seq ownership

| Option | Description | Selected |
|--------|-------------|----------|
| ConcurrentDictionary<string,(string Value, long Seq)> | Idiomatic .NET thread-safe KV store, lock-free reads | ✓ |
| Dictionary + single lock | Simplest mental model, one lock guards everything | |
| You decide | Claude picks and documents the tradeoff | |

**User's choice:** ConcurrentDictionary<string,(string Value, long Seq)>

| Option | Description | Selected |
|--------|-------------|----------|
| Store owns counter, two apply methods | ApplyLocal(Op,Key,Value) allocates Seq; ApplyReplicated(Op,Key,Value,Seq) applies idempotently | ✓ |
| Caller supplies Seq via separate Sequencer | Store has single Apply(Op,Key,Value,Seq); separate class owns counter allocation | |
| You decide | Claude picks the simplest shape supporting both roles | |

**User's choice:** Store owns the counter (Interlocked.Increment), two apply methods

| Option | Description | Selected |
|--------|-------------|----------|
| Yes — expose now | LastAppliedSeq updated atomically on every apply, built now for Phase 4/5 reuse | ✓ |
| No — defer to Phase 4/5 | Keep Store to just per-key (value, seq) for now | |
| You decide | Claude picks based on API stability across phases | |

**User's choice:** Yes — Store exposes LastAppliedSeq now

---

## DEL semantics (tombstone vs. remove)

| Option | Description | Selected |
|--------|-------------|----------|
| Tombstone (value=null, seq=N) — key stays | GET returns not-found via Value==null; Seq preserved for idempotent replay | ✓ |
| Hard remove — key disappears | Simpler model; idempotency/read-your-writes rely on global LastAppliedSeq instead | |
| You decide | Claude picks based on simplest idempotent replay | |

**User's choice:** Tombstone (value=null, seq=N) — key stays in the dictionary

| Option | Description | Selected |
|--------|-------------|----------|
| Identical — both not found | Simplest client-facing contract, no distinction between never-set and deleted | ✓ |
| Distinguish them in the response | Adds protocol surface the assignment doesn't require | |
| You decide | Claude picks based on existing schema support | |

**User's choice:** Identical — both are just "not found"

---

## Claude's Discretion

- Exact field names/types in the message/Ack structs (e.g. naming the correlation ID field).
- Max frame size cap value — pick a small, defensible constant and state the reasoning in DESIGN.md.
- Solution/project structure (initial `.sln`/`.csproj` layout) — greenfield repo, no prior code to match.

## Deferred Ideas

None — discussion stayed within phase scope.
