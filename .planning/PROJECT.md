# Distributed Cache (RavenDB Home Assignment)

## What This Is

A 3-node primary-replica in-memory cache system over raw TCP, built in C#/.NET as a take-home engineering assignment for RavenDB. One Primary node (Node A) accepts all writes (`SET`, `DEL`) and replicates them to two Replica nodes (Node B, Node C) over TCP streams; any of the three nodes can serve reads from its local in-memory store. All three nodes run in a single process over loopback (127.0.0.1) — an explicitly sanctioned shortcut in the assignment.

## Core Value

A correct, defensible 3-node cache that satisfies the assignment's stated guarantees — read-your-writes, convergence after dropped/reconnected replica connections, safe concurrent access, and bounded backpressure — with every design decision documented in DESIGN.md and explainable in a follow-up conversation with the RavenDB team. Being able to defend 400 lines beats having built 1,500 that can't be explained.

## Requirements

### Validated

- Primary accepts `SET`/`DEL`, applies locally, replicates to both replicas over TCP — Validated in Phase 3: Replication & Backpressure
- Backpressure: nodes never accumulate unbounded pending messages in memory — Validated in Phase 3: Replication & Backpressure (bounded per-replica channel, capacity 256, `Wait` backpressure; a slow/disconnected replica cannot degrade the Primary, the other replica, or local reads)
- Read-your-writes guarantee: a client that writes a key to the Primary and immediately reads it from any Replica never observes a state older than its write — Validated in Phase 5: Read-Your-Writes (automatic ratcheting read token on `CacheClient`, bounded wait against `KeyValueStore.WaitForAppliedSeqAsync` on the server, proven over real loopback sockets for the normal case, an injected-delay lagging replica, and both degraded-replica shapes — severed socket and fully-stopped listener)
- Safe concurrent handling of simultaneous client reads and writes — Validated in Phase 6: Stress Testing, Documentation & Delivery (24 concurrent client tasks over real loopback TCP across all three nodes, no deadlock, no lost writes, no faulted tasks, three-way `(value, seq)` convergence on contended keys)
- 3-5 meaningful behavioral tests (xUnit) covering happy path, concurrent cross-node access, and every guarantee claimed in DESIGN.md — Validated in Phase 6 (62 facts across 20 fact-bearing files; the designated 5 plus the concurrent stress fact, all over real loopback sockets)
- README.md: build and test instructions — Validated in Phase 6 (clone/build/test steps proven against a fresh `git clone .` using only the documented commands)
- DESIGN.md (1-2 pages): what a client can/cannot rely on after a write; concurrency and backpressure approach; convergence and degraded-operation handling; what was deliberately left out, awkward test scenarios, and what you'd change with more time — Validated in Phase 6 (1,096 words; all four open design decisions stated in explicit can/cannot-rely-on terms; nine deliberately-left-out items; two with-more-time items)
- Clean `dotnet build` from a fresh clone, no missing files/projects — Validated in Phase 6 (fresh clone: 0 warnings, 0 errors, 64/64 tests)
- Real incremental git commit history (not a single squashed commit) — Validated in Phase 6 (192 commits, pushed to https://github.com/omerblecher/DistributedCacheRavenDB)

### Active

- [ ] 3-node fixed topology: 1 Primary (writer), 2 Replicas (readers), all in-process over loopback TCP
- [ ] Custom wire protocol with correct stream framing (length-prefixed or equivalent) over raw `TcpClient`/`TcpListener`/`Socket`
- [ ] Any node (primary or replica) serves `GET` from its local in-memory store
- [ ] Convergence: replica reconnect after a dropped primary→replica connection re-syncs to primary's state, tolerating re-delivery of already-applied messages (idempotent apply)
- [ ] A minimal client class (no CLI/REPL) usable directly from tests

### Out of Scope

- Leader election, consensus protocols, dynamic cluster discovery — fixed 3-node topology is assumed, explicitly excluded by the assignment
- Separate processes/executables, CLI args, env vars, config systems — single-process/loopback is the sanctioned shortcut
- CLI/REPL client tooling — a minimal client class for tests is sufficient
- Compact binary wire encoding — any payload format (e.g. JSON) is fine; framing is still designed explicitly
- Failover/promotion, eviction policies, TTL, metrics/dashboards, containerization — explicitly excluded
- Persistent disk storage, TLS, authentication — explicitly excluded
- Higher-level messaging/RPC frameworks (gRPC, SignalR, WCF, ASP.NET Core endpoints, HTTP, Orleans, Akka.NET, MassTransit, RabbitMQ, Kafka, ZeroMQ) — raw TCP only, the protocol work is the point of the exercise
- Building on an existing DB/cache/store (Redis, Memcached, LiteDB, IDistributedCache backends, etc.)
- Production-polished socket teardown/disposal ordering — "do something reasonable and move on" per the assignment
- Padded test coverage / exhaustive permutation testing — 3-5 high-value scenario tests preferred over broad line coverage; awkward-to-test scenarios get documented in DESIGN.md instead of forced into code

## Context

- This is a RavenDB engineering home assignment (see `RavenDB-Assignment-Distributed-Cache-v2.pdf` in the project root), not a product with real users — "who it's for" is the RavenDB interview panel, who will have a follow-up conversation asking why specific decisions were made.
- Scope calibration from the assignment: designed to be a day's work at most; ~1,500 lines is a ceiling signaling over-build, not a target. The assignment explicitly prefers 400 defensible lines over 1,500 indefensible ones.
- Deadline: submission due Thursday, 2026-12-17 (4 days from project start on 2026-12-13).
- AI-assisted implementation is explicitly permitted and encouraged by the assignment for boilerplate — but the author remains fully responsible for explaining every decision in the follow-up conversation. "That's what the model produced" is explicitly called out as not an acceptable answer.
- Several core guarantees (what exactly a client can/cannot rely on, concurrency approach, convergence strategy) are deliberately left as open design decisions by the assignment — DESIGN.md must state these choices plainly rather than leave them implicit.

## Constraints

- **Language/Runtime**: C#, .NET 8 (LTS) — per assignment requirement for a "current supported .NET version"
- **Transport**: Raw TCP only, via `TcpClient`/`TcpListener`/`Socket` — no higher-level RPC/messaging frameworks, no HTTP as transport
- **Storage**: In-memory only — no persistent disk storage, no existing DB/cache/store as a backing dependency
- **Security**: No TLS, no authentication — explicitly out of scope
- **Topology**: Fixed 3-node (1 primary, 2 replicas), single-process over loopback — no dynamic membership or leader election
- **Testing**: xUnit, 3-5 meaningful behavioral tests — favor high-value scenarios over line coverage
- **Timeline**: Due Thursday, 2026-12-17 (4 days) — why: hard external submission deadline set by RavenDB
- **Size**: Target ~400-600 lines; hard ceiling ~1,500 — why: assignment scope calibration explicitly signals over-build past that point

## Key Decisions

| Decision | Rationale | Outcome |
|----------|-----------|---------|
| .NET 8 (LTS) over .NET 9 | Safest "current supported" choice, widest tooling support | Validated (Phase 1) — builds and tests clean on net8.0 |
| xUnit over NUnit/MSTest | Most common in modern .NET, strong async support for TCP/concurrency tests | Validated (Phase 1) — 29 tests incl. a 3-row concurrency stress theory, all green |
| Single-process/loopback topology over separate processes | Explicitly sanctioned shortcut; avoids non-graded process-orchestration code against a tight line budget; makes failure-injection (dropped/reconnected replica links) directly controllable in tests | Validated (Phase 2) — real `TcpListener`/`TcpClient` sockets wired across all 3 in-process nodes on fixed loopback ports; 39 tests pass over real sockets |
| Target lean ~400-600 lines over pushing toward the 1,500 ceiling | Assignment explicitly prefers defensible code over padded line count | Exceeded — `src/` is 1,904 lines as of Phase 6 (final), ~27% over the stated ~1,500 hard ceiling. DESIGN.md self-discloses this plainly rather than hiding it (flagged by both 06-REVIEW.md and 06-VERIFICATION.md as a cross-phase scope finding, not a Phase 6 defect) |
| Lock-free `ConcurrentDictionary`/`Interlocked` store design | Avoids a lock that could later get accidentally held across socket I/O | Revised (Phase 1) — code review found a real visibility race between concurrent `ApplyLocal` callers; fixed with one narrow lock scoped to pure in-memory allocate+publish, never held across I/O. See `01-REVIEW.md` CR-01. |
| Per-replica bounded `Channel<T>` (capacity 256, `FullMode.Wait`) with a dedicated producer + sender task | Structurally isolates a slow/disconnected replica from the client-facing apply/ack path — no code-level reference from `NodeServer`/`KeyValueStore` to `ReplicationSender` | Validated (Phase 3) — confirmed by verifier via `grep -c "ReplicationSender"` returning 0 in both files; 52/52 tests pass including backpressure and disconnected-replica proofs |
| Per-connection ratcheting read token (`CacheClient.LastWrittenSeq`) over a shared session object | A `CacheClient` is one TCP connection to one node; a session spanning Primary-write-then-Replica-read carries its token across the connection boundary explicitly via `RecordWrittenSeq` rather than a shared cross-connection session type — a deliberate v1 simplification | Validated (Phase 5) — 9/9 must-haves verified; 63/63 tests pass twice consecutively, including the normal case, an injected lagging-replica delay, a bounded `NotCaughtUp` timeout, and both degraded-replica shapes (severed socket, fully-stopped listener) |

## Evolution

This document evolves at phase transitions and milestone boundaries.

**After each phase transition** (via `/gsd-transition`):
1. Requirements invalidated? → Move to Out of Scope with reason
2. Requirements validated? → Move to Validated with phase reference
3. New requirements emerged? → Add to Active
4. Decisions to log? → Add to Key Decisions
5. "What This Is" still accurate? → Update if drifted

**After each milestone** (via `/gsd:complete-milestone`):
1. Full review of all sections
2. Core Value check — still the right priority?
3. Audit Out of Scope — reasons still valid?
4. Update Context with current state

---
*Last updated: 2026-12-14 after Phase 6 completion — final phase of the milestone. All deliverables pushed to https://github.com/omerblecher/DistributedCacheRavenDB (SHA c987f6d).*
