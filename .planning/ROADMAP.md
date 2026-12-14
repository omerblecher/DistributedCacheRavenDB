# Roadmap: Distributed Cache (RavenDB Home Assignment)

## Overview

Build a 3-node primary-replica in-memory cache over raw TCP in six dependency-ordered phases. Start with the two pure, dependency-free building blocks (wire protocol and thread-safe store), then stand up the Primary's write/read path over a real socket, then layer in replication with explicit backpressure, then convergence/reconnect on top of that transport, then read-your-writes on top of the sequence-number mechanism built in phase 1, and finish by proving every stated guarantee under concurrent/adversarial stress and producing the two graded documents (README.md, DESIGN.md) alongside a clean, incrementally-committed build.

## Phases

**Phase Numbering:**

- Integer phases (1, 2, 3): Planned milestone work
- Decimal phases (2.1, 2.2): Urgent insertions (marked with INSERTED)

Decimal phases appear between their surrounding integers in numeric order.

- [x] **Phase 1: Wire Protocol & In-Memory Store** - Length-prefixed framing and a thread-safe, sequence-stamped key-value store, fully unit-testable with no sockets yet (completed 2026-12-13)
- [x] **Phase 2: Node Listeners — Primary Writes & Local Reads** - Primary and Replica nodes accept real TCP connections; Primary applies writes locally and acks immediately; every node serves GET from its own store (completed 2026-12-13)
- [x] **Phase 3: Replication & Backpressure** - Primary replicates every write to both Replicas over persistent per-replica channels with bounded, isolated backpressure (completed 2026-12-14)
- [x] **Phase 4: Convergence & Reconnect** - A disconnected replica that reconnects re-syncs to the Primary's current state via handshake-and-replay, tolerating idempotent re-delivery (gaps found 2026-12-14 — see 04-VERIFICATION.md) (completed 2026-12-14)
- [x] **Phase 5: Read-Your-Writes** - A client that writes to the Primary and immediately reads from any node never observes a state older than its own write, even under replication delay or a degraded replica (completed 2026-12-14)
- [x] **Phase 6: Stress Testing, Documentation & Delivery** - Every guarantee is proven under concurrent/adversarial load, documented in DESIGN.md/README.md, and delivered via a clean build with real incremental commit history (completed 2026-12-14)

## Phase Details

### Phase 1: Wire Protocol & In-Memory Store

**Goal**: The system has a correct wire format and a thread-safe, sequence-stamped store ready to support networked nodes, verified before any socket exists
**Depends on**: Nothing (first phase)
**Requirements**: PROTO-01, PROTO-02, STORE-01, STORE-02
**Success Criteria** (what must be TRUE):

  1. A framing round-trip test sends multiple length-prefixed messages back-to-back (and split across partial reads/writes) through the protocol helpers, and every message decodes intact and in the original order
  2. The same message schema type (e.g. `{Op, Key, Value, Seq}`) is used to encode both a client-facing request and a primary-to-replica replication message — no separate schema exists for each direction
  3. A concurrency stress test hammering the store with simultaneous SET/DEL/GET calls from multiple threads completes with no exceptions, no lost writes, and no torn reads
  4. Reading any key after a write returns its value and sequence number together as one atomic `(value, seq)` entry, and sequence numbers strictly increase with each applied write

**Plans**: 2 plans

Plans:
**Wave 1**

- [x] 01-01-PLAN.md — Solution scaffold + shared message schema + length-prefixed framing codec (PROTO-01, PROTO-02)

**Wave 2** *(blocked on Wave 1 completion)*

- [x] 01-02-PLAN.md — Sequence-stamped thread-safe KeyValueStore with idempotent replicated apply (STORE-01, STORE-02)

### Phase 2: Node Listeners — Primary Writes & Local Reads

**Goal**: A test client can connect to any node over real TCP and get correct, immediate read/write behavior from the Primary, with every node serving reads from its own store
**Depends on**: Phase 1
**Requirements**: PRIM-01, PRIM-02
**Success Criteria** (what must be TRUE):

  1. A test client connects to the Primary over a real TCP socket, sends SET/DEL, and receives an ack carrying the sequence number assigned at the moment of local apply — before any replica is contacted
  2. A GET sent to the Primary returns the most recently applied local value immediately, with no dependency on replica state
  3. A GET sent directly to a Replica node's listener returns a value from that replica's own local store, not proxied through the Primary

**Plans**: 3 plans

Plans:
**Wave 1**

- [x] 02-01-PLAN.md — `NotPrimary` status + fixed port constants + `NodeServer` (accept loop, pipelined dispatch, fan-in response channel, Op/role routing, StopAsync) + 3-node bootstrap (PRIM-01, PRIM-02)

**Wave 2** *(blocked on Wave 1 completion)*

- [x] 02-02-PLAN.md — `CacheClient` with RequestId correlation + `NodeClusterFixture` + PRIM-01 ack-with-assigned-seq proof (PRIM-01)

**Wave 3** *(blocked on Wave 2 completion)*

- [x] 02-03-PLAN.md — Local-read, replica-write-rejection, and deterministic pipelining integration tests (PRIM-02)

### Phase 3: Replication & Backpressure

**Goal**: Every write applied on the Primary reaches both Replicas, and a slow or disconnected replica cannot degrade the Primary, the other replica, or local reads
**Depends on**: Phase 2
**Requirements**: REPL-01, REPL-02, REPL-03
**Success Criteria** (what must be TRUE):

  1. After a SET/DEL on the Primary, both Replicas eventually apply the same operation, delivered over their own persistent TCP stream from the Primary
  2. Filling one replica's replication channel (e.g. by pausing that replica's consumer) does not block or slow writes to the Primary, delivery to the other healthy replica, or local GETs on any node
  3. A replica that is disconnected or fully backpressured for an extended period does not cause the Primary's memory usage to grow without bound — that replica's channel stays at its fixed, named capacity

**Plans**: 5 plans

Plans:
**Wave 1**

- [x] 03-01-PLAN.md — Op-log foundation in `KeyValueStore`: `ReplicatedOp`, seq-keyed op log, broadcast apply signal, `FollowFromAsync`, `WaitForAppliedSeqAsync` + Wave 0 test scaffolds (REPL-01)
- [x] 03-02-PLAN.md — Replica-side `Seq > 0` replicated-apply routing and response suppression in `NodeServer.Handle` (REPL-01, REPL-03)

**Wave 2** *(blocked on Wave 1 completion)*

- [x] 03-03-PLAN.md — `ReplicationSender`: bounded 256-capacity `Wait` channel, one producer + one sender task per replica, D-27 observability, `BeforeSend` seam, and the `Program.cs` bootstrap (REPL-01, REPL-02, REPL-03)

**Wave 3** *(blocked on Wave 2 completion)*

- [x] 03-04-PLAN.md — `NodeClusterFixture` replication wiring + REPL-01 convergence proof on both replicas (REPL-01)

**Wave 4** *(blocked on Wave 3 completion)*

- [x] 03-05-PLAN.md — REPL-02 isolation proof, REPL-03 fixed-capacity proof, and the D-23 disconnected-replica proof (REPL-02, REPL-03)

### Phase 4: Convergence & Reconnect

**Goal**: A replica that falls behind or disconnects and later reconnects converges to the Primary's current state, safely tolerating redelivery of operations it already applied
**Depends on**: Phase 3
**Requirements**: CONV-01, CONV-02, CONV-03
**Success Criteria** (what must be TRUE):

  1. A replica that reconnects after being disconnected sends a `Hello{lastAppliedSeq}` handshake, and the Primary replays exactly the operations the replica missed, after which the replica's state matches the Primary's
  2. Re-delivering an operation whose sequence number is `<= LastAppliedSeq` on a replica is a safe no-op regardless of whether the operation is a SET or a DEL — verified without any per-operation-type dedup logic
  3. A replica reconnecting after many writes catches up fully with no gaps, confirming the Primary's in-memory replay log retains every applied operation for the life of the process

**Plans**: 5 plans (3 original + 2 gap-closure)

Plans:
**Wave 1**

- [x] 04-01-PLAN.md — `Op.Hello` wire contract + Replica-side Hello responder in `NodeServer.Handle` + D-31 `ActiveClientsSnapshot` test seam + raw-socket handshake proof (CONV-01)

**Wave 2** *(blocked on Wave 1 completion)*

- [x] 04-02-PLAN.md — `ReplicationSender` retry-forever supervisor loop (D-28/D-29), `Op.Hello` handshake with clamped replay cursor, per-attempt channel rebuild, `ReconnectAttempts` (D-32) and live/clearable `IsConnectionFaulted` (D-33) (CONV-01, CONV-03)

**Wave 3** *(blocked on Wave 2 completion)*

- [x] 04-03-PLAN.md — Reconnect-and-gapless-catch-up proof, socket-level SET/DEL re-delivery no-op proof, and the D-22/D-23 stale-comment sweep (CONV-01, CONV-02, CONV-03)

**Wave 4** *(gap closure — blocked on Wave 3 completion; closes 04-VERIFICATION.md gap 2 / CR-01)*

- [x] 04-04-PLAN.md — Catch `ProtocolException` in `ReplicationSender`'s retry-forever supervisor so a malformed/oversized frame is retried instead of permanently killing the reconnect loop, plus a malformed-Hello regression fact (CONV-01, CONV-03)

**Wave 5** *(gap closure — blocked on Wave 4 completion; closes 04-VERIFICATION.md gap 1 / CR-02)*

- [x] 04-05-PLAN.md — Exclude `Op.Hello` from `NodeServer`'s inline replicated-apply fast path so a nonzero-`Seq` Hello is answered instead of silently discarded, plus a raw-socket regression fact (CONV-01)

### Phase 5: Read-Your-Writes

**Goal**: A client that writes a key to the Primary and immediately reads it from any node never observes a state older than its own write, even when replication is delayed or a replica is degraded
**Depends on**: Phase 4
**Requirements**: RYW-01, RYW-02, RYW-03
**Success Criteria** (what must be TRUE):

  1. `CacheClient` automatically attaches its own last-written sequence number as a read token on its next GET, with no manual bookkeeping required by the caller
  2. Under an injected replication delay, a client that writes a key to the Primary and immediately GETs it from a lagging Replica receives the up-to-date value — the GET blocks briefly (bounded by a timeout) until that node's `LastAppliedSeq` catches up, rather than returning a stale or missing value
  3. A GET whose read token never catches up within the timeout returns a clear bounded failure rather than hanging indefinitely
  4. With one Replica stopped or disconnected entirely, the Primary continues accepting writes and serving reads normally, and the remaining healthy Replica continues to converge and serve read-your-writes correctly

**Plans**: 3 plans

Plans:
**Wave 1**

- [x] 05-01-PLAN.md — `CacheClient` ratcheting read-token (`LastWrittenSeq`/`RecordWrittenSeq`, auto-attached on `GetAsync`) + `NodeServer.ReadYourWritesTimeout` and the `HandleAsync` bounded `Get` wait returning `NotCaughtUp` (RYW-01, RYW-02)

**Wave 2** *(blocked on Wave 1 completion)*

- [x] 05-02-PLAN.md — `ReadYourWritesTests`: token-tracking + zero-token facts, the injected-replication-delay wait-then-catch-up fact, and the timeout->`NotCaughtUp` bounded-failure fact (RYW-01, RYW-02)

**Wave 3** *(blocked on Wave 2 completion — fixed-port D-21 serialization: two plans running `dotnet test` concurrently would collide on ports 15001-15003)*

- [x] 05-03-PLAN.md — RYW-03 degraded-replica proofs in two dedicated classes (severed connection via `ActiveClientsSnapshot`, fully stopped via `StopAsync`) + stale forward-reference comment sweep (RYW-03)

### Phase 6: Stress Testing, Documentation & Delivery

**Goal**: Every stated guarantee is proven under genuine concurrent and adversarial conditions, explained plainly in DESIGN.md, and delivered as a clean, buildable, incrementally-committed repository
**Depends on**: Phase 5
**Requirements**: GUAR-01, TEST-01, TEST-02, DOC-01, DOC-02, DELIV-01, DELIV-02
**Success Criteria** (what must be TRUE):

  1. A concurrent SET/GET/DEL stress test driving all three nodes simultaneously from multiple client tasks passes with no data races, no lost writes, and no deadlocks
  2. 3-5 xUnit tests run over real loopback TCP sockets (no mocks), each named after the behavior it asserts and verifying one specific guarantee stated in DESIGN.md, favoring high-value scenarios over broad/permutation coverage, collectively covering happy-path SET/GET/DEL across nodes, concurrent cross-node access, replica reconnect/convergence with re-delivery of already-applied messages, and read-your-writes under injected replication delay
  3. DESIGN.md states plainly, per open design decision (read-your-writes mechanism, backpressure full-mode policy, degraded-replica handling, replay-log retention), what was chosen and what a client can and cannot rely on as a result — including convergence/degraded-operation handling whether implemented or merely described
  4. DESIGN.md names what was deliberately left out, any awkward testing scenarios (what you'd exercise, how you'd test it, what made it awkward), and what you would change with more time — short and honest, not padded
  5. DESIGN.md is 1-2 pages — short and specific, not long and thorough; if a section is tempted to grow past that, it moves into criterion 4's "more time" list as a one-line note instead of being spelled out in full
  6. README.md lets a new developer clone the repo, build it, and run the test suite using only the documented steps
  7. A clean `dotnet build` succeeds from a fresh clone with no missing files or projects, and the git history pushed to https://github.com/omerblecher/DistributedCacheRavenDB shows real incremental commits rather than a single squashed commit

**Plans**: 4 plans

Plans:
**Wave 1**

- [x] 06-01-PLAN.md — `ConcurrentStressTests`: 24 concurrent client tasks across all 3 nodes proving no deadlock, no lost writes, no faulted tasks, and 3-way (value, seq) convergence on contended keys (TEST-01, TEST-02)
- [x] 06-02-PLAN.md — `.gitignore` entry excluding the assignment PDF (D-51) + README.md orientation paragraph and clone/build/test steps (DOC-01, DELIV-01)

**Wave 2** *(blocked on Wave 1 — DESIGN.md names the stress fact by its exact method name)*

- [x] 06-03-PLAN.md — DESIGN.md: four open decisions in can/cannot-rely-on terms, the 5 designated tests, 9 deliberately-left-out items, awkward testing scenarios, exactly 2 with-more-time items, audited to 700-1,100 words (GUAR-01, DOC-02, TEST-01, TEST-02)

**Wave 3** *(blocked on Wave 2 — fresh-clone check requires every deliverable committed; also D-21 fixed-port serialization: its `dotnet test` run must not overlap 06-01's)*

- [x] 06-04-PLAN.md — Fresh-clone `dotnet build`/`dotnet test` using only README's documented steps + incremental-history check + user-controlled final push checkpoint (DELIV-01, DELIV-02)

## Progress

**Execution Order:**
Phases execute in numeric order: 1 → 2 → 3 → 4 → 5 → 6

| Phase | Plans Complete | Status | Completed |
|-------|----------------|--------|-----------|
| 1. Wire Protocol & In-Memory Store | 2/2 | Complete   | 2026-12-13 |
| 2. Node Listeners — Primary Writes & Local Reads | 3/3 | Complete   | 2026-12-13 |
| 3. Replication & Backpressure | 5/5 | Complete   | 2026-12-14 |
| 4. Convergence & Reconnect | 5/5 | Complete   | 2026-12-14 |
| 5. Read-Your-Writes | 3/3 | Complete   | 2026-12-14 |
| 6. Stress Testing, Documentation & Delivery | 4/4 | Complete   | 2026-12-14 |
