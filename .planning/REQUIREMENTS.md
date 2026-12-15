# Requirements: Distributed Cache (RavenDB Home Assignment)

**Defined:** 2026-12-13
**Core Value:** A correct, defensible 3-node cache that satisfies read-your-writes, convergence, concurrency safety, and backpressure — with every design decision explainable in the follow-up conversation.

## v1 Requirements

Requirements for the submitted assignment. Each maps to roadmap phases.

### Protocol & Framing

- [x] **PROTO-01**: Every socket in the system (client↔node and primary↔replica) reads and writes length-prefixed frames correctly, tolerating partial reads/writes and multi-message buffering (TCP has no message boundaries — never assume one send equals one receive)
- [x] **PROTO-02**: One shared message schema (e.g. `{Op, Key, Value, Seq}`) is reused across both client-facing and inter-node traffic

### Store & Concurrency

- [x] **STORE-01**: The in-memory key-value store handles concurrent `SET`/`DEL`/`GET` operations safely with no data races (no lock held across network I/O)
- [x] **STORE-02**: Every applied write is stamped with a primary-assigned, monotonically increasing sequence number, stored atomically alongside its value (single `(value, seq)` entry, not split state)

### Primary & Reads

- [x] **PRIM-01**: The Primary node accepts client connections and applies `SET`/`DEL` locally, acknowledging the client with the assigned sequence number immediately after local apply — it does not wait for replica acknowledgement
- [x] **PRIM-02**: Any node (Primary or either Replica) serves `GET` requests from its own local in-memory store

### Replication & Backpressure

- [x] **REPL-01**: The Primary replicates every applied write to both Replicas over a persistent TCP stream, one per replica
- [x] **REPL-02**: Each replica has its own bounded, named-capacity replication channel using blocking (`Wait`) backpressure — a full channel pauses delivery to *that* replica only, and must never block the client's write-ack path, delivery to the *other* replica, or local reads on any node (per-replica isolation is what makes degraded-replica handling possible)
- [x] **REPL-03**: A disconnected or fully-backpressured replica cannot cause unbounded memory growth on the Primary

### Convergence & Reconnect

- [x] **CONV-01**: On replica reconnect, the replica sends a `Hello{lastAppliedSeq}` handshake; the Primary replays missed operations from its in-memory replay log (or sends a full snapshot) so the replica converges to the Primary's current state
- [x] **CONV-02**: Replica apply logic is idempotent — re-delivery of an already-applied sequence number (`seq <= LastAppliedSeq`) is a safe no-op, not a dedup-by-operation-type check
- [x] **CONV-03**: The Primary retains its in-memory replay log for the life of the process (no pruning) to support reconnect replay

### Read-Your-Writes

- [x] **RYW-01**: The client (test-facing `CacheClient`) tracks its own last-written sequence number and presents it as a read token on subsequent reads
- [x] **RYW-02**: A `GET` carrying a client's read token, served by any node, waits (bounded, with a timeout) until that node's `LastAppliedSeq` has caught up to the token before serving — guaranteeing the client never observes a state older than its own write
- [x] **RYW-03**: The Primary continues serving writes and reads normally even when one Replica is down or behind (graceful degraded-replica handling), relying on REPL-02's per-replica isolation

### Stated Guarantees

- [x] **GUAR-01**: For every design decision this assignment leaves open — read-your-writes mechanism (version-stamped reads, chosen), backpressure full-mode policy (`Wait`, chosen), degraded-replica handling (implemented, chosen), replay-log retention (no pruning, chosen) — the choice was made deliberately, not by accident, and DESIGN.md states plainly, per decision, what a client can and cannot rely on as a result

### Tests

- [x] **TEST-01**: 3-5 xUnit behavioral tests run over real loopback TCP sockets (not mocks), each named after the behavior it asserts and tied to a specific guarantee stated in DESIGN.md — favoring high-value scenarios over broad line/permutation coverage
- [x] **TEST-02**: Tests cover at minimum: happy-path `SET`/`GET`/`DEL` across nodes, concurrent cross-node read/write access, replica reconnect/convergence (including re-delivery of already-applied messages), and read-your-writes under an adversarial (injected-delay) replication scenario

### Documentation & Deliverables

- [x] **DOC-01**: README.md documents how to build the solution and run the tests
- [x] **DOC-02**: DESIGN.md (1-2 pages) delivers GUAR-01's stated guarantees, plus the concurrency/backpressure approach, how convergence and degraded operation are handled (whether implemented or described), what was deliberately left out, any awkward testing scenarios (what you'd exercise, how you'd test it, what made it awkward), and what you would change with more time
- [x] **DELIV-01**: A clean `dotnet build` succeeds from a fresh clone with no missing files or projects
- [x] **DELIV-02**: Real, incremental git commit history is pushed to a git repository — https://github.com/omerblecher/DistributedCacheRavenDB

## v2 Requirements

Deferred — not scheduled for implementation. These exist so DESIGN.md's "what I'd do with more time" section has concrete, specific answers instead of vague hand-waving, per the assignment's own framing: "if you run out of energy to implement something you think should exist, say so in DESIGN.md and write down what you would have done next and why."

### Replication Hardening

- **REPL-V2-01**: Ack-based replication with a per-replica high-water mark, enabling safe replay-log pruning and a sharper "how far behind is this replica" signal

### Resilience & Topology

- **TOPO-V2-01**: Leader election / automatic Primary failover if Node A becomes unreachable — the assignment's fixed-topology shortcut means a dead Primary currently has no recovery path
- **TOPO-V2-02**: Dynamic cluster membership (add/remove replicas at runtime) instead of a fixed 3-node topology baked in at startup

### Durability

- **DUR-V2-01**: A persistent write-ahead log or periodic snapshot to disk, so cache state survives a process restart instead of being purely in-memory

### Security

- **SEC-V2-01**: TLS for inter-node and client-node traffic, plus basic authentication/authorization for client connections

### Cache Semantics

- **CACHE-V2-01**: TTL/expiry and an eviction policy (e.g. LRU), relevant once the cache runs longer than a single test/assignment session
- **CACHE-V2-02**: A configurable per-request consistency level (eventual vs. read-your-writes) instead of always paying the bounded-wait read cost

### Protocol Evolution

- **PROTO-V2-01**: Protocol version negotiation and/or a compact binary encoding, so the wire format can evolve without breaking existing clients — deferred because the assignment explicitly says any payload format, including JSON, is fine for v1

### Observability

- **OBS-V2-01**: Per-node/per-replica metrics (replication lag, queue depth, reconnect counts) for operational visibility — explicitly out of scope for v1 but the natural next step for running this beyond a test suite

## Out of Scope

Explicitly excluded. Documented to prevent scope creep against the ~400-600 line target (hard ceiling ~1,500).

| Feature | Reason |
|---------|--------|
| Leader election, consensus, dynamic cluster discovery | Fixed 3-node topology assumed; explicitly excluded by the assignment |
| Separate processes/executables, CLI args, env vars, config systems | Single-process/loopback is the sanctioned shortcut |
| CLI/REPL client tooling | A minimal client class used directly by tests is sufficient |
| Compact binary wire encoding / protocol versioning | Any payload format (JSON) is fine; framing is still designed explicitly, encoding format is not |
| Failover/promotion, eviction policies, TTL, metrics/dashboards, containerization | Explicitly excluded by the assignment |
| Persistent disk storage, TLS, authentication | Explicitly excluded by the assignment |
| Higher-level messaging/RPC frameworks (gRPC, SignalR, WCF, ASP.NET Core endpoints, HTTP-as-transport, Orleans, Akka.NET, MassTransit, RabbitMQ, Kafka, ZeroMQ) | Raw TCP only — the protocol work is the point of the exercise |
| Building on an existing DB/cache/store (Redis, Memcached, LiteDB, IDistributedCache backends) | Explicitly excluded by the assignment |
| Production-polished socket teardown/disposal ordering | "Do something reasonable and move on" per the assignment |
| Padded test coverage / exhaustive permutation testing | 3-5 high-value scenario tests preferred; awkward-to-test scenarios documented in DESIGN.md instead |
| Replay-log pruning / ack-based high-water marks (v1) | No persistence requirement + short-lived process makes unbounded in-memory replay log acceptable; deferred to v2 |

## Traceability

| Requirement | Phase | Status |
|-------------|-------|--------|
| PROTO-01 | Phase 1 | Complete |
| PROTO-02 | Phase 1 | Complete |
| STORE-01 | Phase 1 | Complete |
| STORE-02 | Phase 1 | Complete |
| PRIM-01 | Phase 2 | Complete |
| PRIM-02 | Phase 2 | Complete |
| REPL-01 | Phase 3 | Complete |
| REPL-02 | Phase 3 | Complete |
| REPL-03 | Phase 3 | Complete |
| CONV-01 | Phase 4 | Complete |
| CONV-02 | Phase 4 | Complete |
| CONV-03 | Phase 4 | Complete |
| RYW-01 | Phase 5 | Complete |
| RYW-02 | Phase 5 | Complete |
| RYW-03 | Phase 5 | Complete |
| GUAR-01 | Phase 6 | Complete |
| TEST-01 | Phase 6 | Complete |
| TEST-02 | Phase 6 | Complete |
| DOC-01 | Phase 6 | Complete |
| DOC-02 | Phase 6 | Complete |
| DELIV-01 | Phase 6 | Complete |
| DELIV-02 | Phase 6 | Complete |

**Coverage:**
- v1 requirements: 22 total
- Mapped to phases: 22/22 ✓
- Unmapped: 0

---
*Requirements defined: 2026-12-13*
*Last updated: 2026-12-15 after verifying all v1 requirements against the shipped implementation*
</content>
