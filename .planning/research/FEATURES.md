# Feature Research

**Domain:** 3-node primary-replica in-memory TCP cache (C#/.NET take-home assignment)
**Researched:** 2026-12-13
**Confidence:** HIGH (table stakes map directly to explicit spec text); MEDIUM (differentiator implementation patterns, verified against established distributed-systems literature); HIGH (anti-features, derived directly from the assignment's own "Deliberate Simplifications" list)

## Context Note

This is not a market/product feature landscape — there are no competitors or users to survey. "Table stakes" here means **graded requirements explicitly stated in the assignment PDF**; "differentiators" means **optional engineering choices that demonstrate judgment without materially growing the line count**; "anti-features" means **things the assignment explicitly tells you not to build**, plus adjacent scope-creep traps that LLM-assisted implementation tends to introduce unprompted (the assignment specifically warns about this: "that's what the model produced" is not an acceptable answer).

Every table-stakes row below traces to one of: Stream Framing, Concurrency, Backpressure, Convergence, Read-Your-Writes, Stated Guarantees (DESIGN.md), Tests, or Deliverables, as named in the assignment's "Core Requirements" and "Deliverables" sections.

## Feature Landscape

### Table Stakes (Required by the Assignment Spec)

Missing any of these means the solution does not satisfy a stated Core Requirement or Deliverable — it is an incomplete submission, not a judgment call.

| Feature | Maps to Requirement | Complexity | Notes |
|---------|---------------------|------------|-------|
| Length-prefixed message framing (4-byte length header + payload, loop-read until full frame, handle partial reads/writes across TCP packet boundaries) | **Stream Framing** | LOW | Standard pattern (confirmed via Stephen Cleary's canonical .NET async-socket writeup and general protocol-design literature: length-prefixing is "the dominant choice for protocols designed to last" — same technique used by HTTP chunked encoding, gRPC, Thrift). Must handle a read that returns fewer bytes than requested; do **not** assume one `Read()` == one message. ~40-60 lines for a reusable frame reader/writer used by both client↔primary and primary↔replica links. |
| One wire message schema reused for client↔node and primary↔replica traffic (e.g. `{Op, Key, Value, Seq}` as JSON) | **Stream Framing** | LOW | Assignment explicitly permits JSON — "any payload format is fine... we do not need a compact binary encoding." Don't invent two separate schemas; reuse one envelope for client commands and replication messages, differentiated by an `Op` field (`SET`/`DEL`/`GET`/`REPLICATE`/`ACK`). |
| Thread-safe in-memory store (`ConcurrentDictionary<string,string>` or equivalent lock-guarded dictionary) | **Concurrency** | LOW | A client doing `SET` while another does `GET` on the same node must not corrupt state or throw. `ConcurrentDictionary` alone is sufficient for key-level atomicity; a `lock` is only needed if you require atomic multi-step read-modify-write (unlikely for `SET`/`DEL`/`GET`). |
| Each client connection handled without blocking other connections (async `Read`/`Write` via `NetworkStream`/`Socket`, one task/loop per connection) | **Concurrency** | LOW-MEDIUM | Must support "concurrent client read and write operations" per spec — a single-threaded accept-and-block loop fails this. `async`/`await` over `NetworkStream` with one handler task per accepted socket is enough; no custom thread pool needed. |
| Bounded queue per outbound replication link (e.g. `Channel<T>` with fixed capacity and `BoundedChannelFullMode.Wait` or `DropOldest`) | **Backpressure** | LOW-MEDIUM | Spec: "nodes must not accumulate unlimited pending messages in memory." A bounded `System.Threading.Channels.Channel<T>` gives this "for free" — writes block (or drop per a stated policy) once the channel is full instead of growing an unbounded list/queue. This is the idiomatic .NET mechanism for this exact problem (producer/consumer handoff with real flow control). ~10-20 lines to declare and wire per replica link. |
| A stated, enforced bound (document the chosen capacity/policy) | **Backpressure + DESIGN.md** | LOW | The bound itself must be a real number you can name and justify (e.g. "1024 pending ops per replica link, `Wait` mode applies backpressure to the primary's apply loop rather than silently dropping writes") — DESIGN.md must state this plainly, not leave it implicit. |
| Sequence number (or monotonically increasing offset) per replicated write, applied in order by replica, with replica tracking "last applied seq" | **Convergence** | LOW-MEDIUM | Spec: primary "may lose its connection to a replica and re-send on reconnect, including messages the replica has already applied" — i.e., **at-least-once delivery**, replica must be idempotent. Simplest correct mechanism: primary assigns a monotonically increasing sequence number per write (global, not per-key); replica stores `lastAppliedSeq`; on receiving a message with `seq <= lastAppliedSeq`, skip re-apply but still ack. This is the same idea as a Kafka consumer offset or a WAL replay cursor — well-established, not novel. |
| Reconnect/resume logic: replica (re)connects, primary knows (or is told) replica's last-applied seq and resends from there | **Convergence** | MEDIUM | This is the one genuinely non-trivial table-stakes item. Minimal viable version: on reconnect, replica sends its `lastAppliedSeq` to primary as a handshake message; primary replays its in-memory write log from that point forward. Requires primary to retain a replay buffer (can be a simple `List<(seq,op)>` capped/pruned once all replicas have acked past that point — or, if staying truly minimal, an unbounded-but-process-lifetime in-memory log, which is acceptable here since there's no persistence requirement anyway). |
| Read-your-writes guarantee implementation (client must never see pre-write state on any replica after writing to primary) | **Read-Your-Writes** | MEDIUM | This is the second genuinely non-trivial item and the one most likely to be gotten wrong by a naive implementation. See differentiator row below for the specific recommended mechanism (version-stamped reads) — but *some* mechanism satisfying this guarantee is table stakes, not optional. A naive "just also write synchronously to both replicas before returning" approach is a valid, simpler, fully table-stakes-satisfying alternative (see dependency note below) if you're willing to pay the latency/availability cost and say so in DESIGN.md. |
| DESIGN.md stating: what a client can/cannot rely on after a write; concurrency + backpressure approach; convergence + degraded-operation handling; what was deliberately left out / awkward test scenarios / what you'd change with more time | **Stated Guarantees** | LOW (writing) / HIGH (thinking) | This is a required deliverable, not a feature in the code — but it is graded as a first-class requirement equal to the implementation. 1-2 pages, specific over thorough, per the assignment's own instruction. |
| 3-5 xUnit tests: happy path, concurrent cross-node access, and a test for every guarantee claimed in DESIGN.md | **Tests** | LOW-MEDIUM | Assignment is explicit: "If you assert a property there, we should be able to find the test for it." Minimum set: (1) basic SET on primary → GET on replica returns value; (2) concurrent writers + readers across nodes don't corrupt/crash; (3) read-your-writes — write then immediate read from a replica never sees stale/missing value; (4) convergence — simulate a dropped replica connection, write more keys, reconnect, assert replica converges including replay of "already applied" messages without error/duplication; (5) backpressure — optionally, assert a bounded channel doesn't grow unbounded under a write burst (can be a lighter assertion, e.g. channel capacity enforcement, if 4 tests already cover the rest). |
| Minimal client class (no CLI/REPL) usable directly from tests | **Deliverables** | LOW | A thin wrapper around a TCP connection with `Set`, `Delete`, `Get` methods returning `Task<T>`. Do not add argument parsing, interactive prompts, or a `Main` entry point beyond what's needed to host the 3 in-process nodes for tests. |
| README.md (build + test instructions) | **Deliverables** | LOW | Few paragraphs: `dotnet build`, `dotnet test`, one line on solution layout. |
| Clean `dotnet build` from fresh clone; incremental (non-squashed) git history | **Deliverables** | LOW | Process hygiene, not a "feature," but graded — verify a fresh `git clone` + `dotnet build` actually succeeds before submitting, and commit in logical increments (e.g. framing → store → concurrency → replication → convergence → read-your-writes → tests → docs) rather than one giant commit. |

### Differentiators (Worth Doing Given the Line Budget)

These are not required, but each is a well-known, narrowly-scoped pattern that a reviewer familiar with distributed systems will recognize as "did this on purpose" rather than padding. Each includes an honest cost estimate against the ~400-600 line target (ceiling ~1,500).

| Feature | Value Proposition | Complexity / Cost | Notes |
|---------|-------------------|--------------------|-------|
| Version-stamped read-your-writes (global or per-key monotonic counter returned to client on write; client/`GetAsync` passes "wait for at least version N" to the chosen replica; replica blocks briefly or retries until its applied-version ≥ N, or request is served by primary as fallback) | Turns "read-your-writes" from an ad-hoc special case into the *same* sequence-number mechanism already built for convergence — one mental model, reused machinery, directly defensible in the follow-up conversation as "I track a single monotonic write counter and use it for both convergence replay and read freshness." This is the textbook mechanism (same idea as Postgres `WAIT FOR LSN`, DynamoDB consistent read tokens, "follower reads" pattern) rather than an ad hoc workaround. | **LOW** (~20-40 lines) if you already built sequence numbers for convergence — it's the same counter, exposed to the client and checked on read. This is the single highest-leverage differentiator here: it costs almost nothing additional once convergence tracking exists, and it directly answers the assignment's own framing ("the choices here are genuinely yours to make, but know which ones you made"). | Simplest variant: on `Set`, primary returns the assigned seq to the caller; client's `Get(key)` call includes `minSeq`; replica, if its `lastAppliedSeq < minSeq`, either (a) waits briefly (a few ms, bounded) for replication to catch up, or (b) returns a clearly-flagged "not yet caught up" signal that the client retries. Document the choice and bound explicitly. |
| Lightweight ack-based replication (replica sends `ACK{seq}` back to primary after applying; primary tracks per-replica high-water mark) | Lets the primary know what each replica has actually applied — needed for a correct, non-wasteful reconnect resync (resend only from the replica's actual ack point, not from zero) and gives DESIGN.md something concrete to say about degraded-replica handling ("if a replica stops acking, primary continues serving writes/applies locally and queues bounded backlog for that replica; other replica is unaffected"). | **LOW-MEDIUM** (~30-50 lines) — one more message type, one dictionary of `replicaId → lastAckedSeq`. | Natural pairing with the bounded channel backpressure row above: ack tracking is what lets you prune the in-memory replay log safely instead of retaining it for the whole process lifetime. |
| Graceful handling of a replica that's behind/disconnected (primary continues serving writes and local reads even if one replica is down; queued replication backlog is bounded and replayed on reconnect; other replica/primary reads unaffected) | Demonstrates understanding of "degraded operation" explicitly called out as a DESIGN.md topic ("how you handle convergence and degraded operations, whether implemented or described"). Shows the system doesn't wedge or throw when 1-of-3 nodes drops. | **LOW** (~15-30 lines) if layered on top of the bounded channel + seq/ack machinery already described above — mostly a matter of catching/ignoring a broken-pipe exception on one replica's send loop and letting other replicas and the primary's own apply path continue unaffected. | This can also be handled as a **described-not-implemented** item in DESIGN.md if time runs short — the assignment explicitly sanctions that trade (describe the awkward scenario and what you'd do, rather than force it into code). |
| Idempotency keyed by seq, not by naive dedup-by-content | Avoids an incorrect shortcut where "idempotent" is implemented as "skip if value unchanged" (wrong — breaks on legitimate re-SET of the same value, and doesn't generalize to DEL). Using seq numbers as the idempotency key is both simpler to implement and more obviously correct to a grader. | **Included in table-stakes convergence cost above** — listed here only to flag it as the correct approach vs. a tempting-but-wrong shortcut. | — |

### Anti-Features (Scope Traps Specific to This Assignment)

These are not generic "avoid scope creep" advice — each is either explicitly named in the assignment's "Deliberate Simplifications & Shortcuts" section as something to skip, or is a predictable over-build pattern an LLM-assisted implementation tends to reach for unprompted (version negotiation, protocol extensibility, "just in case" persistence) despite nobody asking for it.

| Feature | Why It's Tempting | Why Problematic Here | Alternative |
|---------|--------------------|-----------------------|-------------|
| Leader election / failover / promotion (e.g. "what if the primary dies, promote a replica") | Feels incomplete without it — "real" distributed caches (Redis Sentinel, Raft-based systems) have this, and it's the natural next thing to build once replication exists | **Explicitly excluded by the assignment**: "You are not expected to build leader election, consensus protocols, or dynamic cluster discovery." Building it burns line budget on an infrastructure problem that isn't graded, and risks introducing the very consensus complexity the assignment is deliberately sidestepping. | State in DESIGN.md that topology is fixed/assumed and primary failure handling is out of scope per the assignment; optionally note what you'd explore (e.g. "would need quorum-based promotion, which requires solving split-brain — out of scope here"). |
| Dynamic cluster membership / node discovery / config-driven topology (env vars, config files, CLI args for node addresses) | Feels more "production-like," and LLM-generated boilerplate often defaults to this pattern for any multi-node system | **Explicitly excluded**: "All three nodes may run inside a single process over loopback... You do not need separate executables, command-line arguments, environment variables, or configuration systems." This is a sanctioned shortcut, not a gap — building it is pure line-budget waste. | Hardcode the 3-node topology (ports, in-process `TcpListener` instances) directly; this is sanctioned and expected. |
| CLI / REPL / interactive client shell | Natural instinct to make the system "runnable" and demoable from a terminal | **Explicitly excluded**: "No CLI, REPL, or interactive shell. A minimal client class used directly by your tests is sufficient." A CLI adds argument-parsing and I/O-loop code that is graded as scope creep, not a strength. | A plain C# client class with `Set`/`Delete`/`Get` methods, exercised only from xUnit tests. |
| Compact/custom binary wire format, protocol versioning, or extensibility fields ("version byte" in every frame, reserved fields for future message types, pluggable serializers) | Looks professional; "real" protocols (gRPC, Thrift) version their wire format, and this is a common LLM-suggested embellishment when writing "a custom protocol" | **Explicitly excluded**: "Any payload format is fine (e.g., JSON). We do not need a compact binary encoding." Nobody is asking the protocol to evolve across versions — there is one version, one schema, one deployment. Adding version negotiation is unasked-for infrastructure that inflates line count without demonstrating anything the spec cares about. | JSON payload with a 4-byte length prefix. If you want one small nod to extensibility, a single `Op` string/enum field is enough — do not add a schema-version field or capability negotiation handshake. |
| Persistent disk storage / write-ahead log / snapshot-to-disk "just in case of crash" | Feels incomplete for a "cache" without it, and durability is an instinctive good practice to reach for | **Explicitly excluded**: "Do not build persistent disk storage... In-memory only." The in-memory replay log needed for convergence (table stakes above) must stay in-memory; do not reach for `File.AppendAllText` or SQLite as a "lightweight" durability layer. | State in DESIGN.md that state is lost on full-process restart by design, and that this is a known, accepted limitation of the fixed scope. |
| TLS / authentication / per-client credentials | Reflexive "production hardening" instinct | **Explicitly excluded**: "Do not build... TLS, or authentication." | Plain-text TCP on loopback; note the limitation in DESIGN.md as accepted given the assignment's own scope. |
| Eviction policies / TTL / memory limits on the cache store itself | "Cache" in the name invites building LRU/TTL eviction as if this were a production cache | **Explicitly excluded**: "No... eviction policies, TTL." | Unbounded in-memory dictionary; the backpressure requirement is about *pending replication messages*, not about the keyspace itself — don't conflate the two. |
| Metrics/dashboards/structured logging infrastructure (OpenTelemetry, Prometheus exporters, a metrics endpoint) | Feels like "good engineering practice" and is a common unprompted LLM addition when scaffolding a networked service | **Explicitly excluded**: "No... metrics/dashboards." Any time spent here is directly against the assignment's own line-budget guidance (~400-600 target, 1,500 ceiling signals over-build). | A few `Console.WriteLine`/`ILogger` calls at key transition points (reconnect, backlog-full) are fine if trivially cheap; a metrics pipeline is not. |
| Containerization / Docker Compose / multi-process orchestration scripts | Instinct to make a "distributed system" look deployable | **Explicitly excluded**, and contradicts the explicitly sanctioned single-process/loopback shortcut. | None needed — single process, in-proc `TcpListener`s on distinct loopback ports, started directly from test fixtures. |
| Exhaustive/padded test coverage (property-based testing frameworks, permutation matrices of every op ordering, 20+ small unit tests) | More tests "feels" more rigorous and is an easy way for an LLM assistant to pad output when asked for "tests" | Assignment explicitly prefers **3-5 meaningful behavioral tests** over broad coverage: "We would rather see a short, honest list than padded test coverage." Over-testing here reads as not having internalized the assignment's own calibration signal. | Pick the 3-5 tests that each assert one DESIGN.md-claimed guarantee; list any awkward-to-test scenario (e.g. true network partition, high-concurrency timing races) as a prose description in DESIGN.md instead of forcing a flaky test. |
| Production-grade socket teardown / graceful shutdown orchestration (drain queues, multi-phase close handshakes, cancellation token trees across every layer) | Reflexive defensive-programming instinct once `IDisposable`/`CancellationToken` patterns are introduced | **Explicitly excluded**: "Socket teardown and disposal ordering do not need production polish—do something reasonable and move on." | Catch and swallow/log the expected `IOException`/`SocketException` on disconnect, close the socket, move on. Don't build a shutdown state machine. |

## Feature Dependencies

```
Length-prefixed framing (table stakes)
    └──requires──> nothing (foundational — build first)

One wire message schema (table stakes)
    └──requires──> Length-prefixed framing

Thread-safe store + async per-connection handling (table stakes)
    └──requires──> Length-prefixed framing (need a parsed message before you can touch the store)

Bounded replication channel / backpressure (table stakes)
    └──requires──> One wire message schema (needs a message type to queue)

Sequence numbers + idempotent apply (table stakes, convergence)
    └──requires──> One wire message schema
    └──enables──>   Reconnect/resume replay (table stakes)
    └──enables──>   Version-stamped read-your-writes (differentiator)
    └──enables──>   Ack-based replication (differentiator)

Reconnect/resume replay (table stakes)
    └──requires──> Sequence numbers + idempotent apply
    └──requires──> Bounded replication channel (replay must also respect the bound)

Version-stamped read-your-writes (differentiator) ──reuses──> Sequence numbers + idempotent apply
Ack-based replication (differentiator) ──enables──> Graceful degraded-replica handling (differentiator)
Ack-based replication (differentiator) ──enables──> Safe pruning of in-memory replay log (optional refinement)

Tests (table stakes) ──depends on all of the above existing──> cannot write the read-your-writes
    or convergence tests until sequence numbers + reconnect replay are implemented

DESIGN.md (table stakes) ──depends on──> every design decision above being made consciously,
    not accidentally — write DESIGN.md alongside the code, not purely after
```

### Dependency Notes

- **Sequence numbers are the single most load-bearing design decision in this project.** They are required for convergence (table stakes) and, once built, become nearly free to reuse for read-your-writes (differentiator) and ack tracking (differentiator). Build this mechanism once, generically (a monotonically increasing counter assigned at the primary on every accepted write), and reuse it everywhere rather than inventing separate tracking for convergence vs. freshness.
- **Read-your-writes has a valid "cheap" alternative to the version-stamp differentiator**: synchronously replicate to both replicas (wait for both to ack) before acknowledging the write to the client. This satisfies the table-stakes requirement with less code but at the cost of write latency being bound by the slowest replica, and it removes the "continue operating if one replica is degraded" story. Either choice is legitimate — the assignment explicitly says "we are not looking for a particular choice" — but DESIGN.md must state which was chosen and why, and the chosen approach must have a test that would fail if it were broken.
- **Bounded backpressure and reconnect/resume replay are in tension and must be reconciled explicitly**: if the replication channel is bounded and a replica is disconnected long enough, the backlog of writes awaiting replication could itself need bounding or (if replication log is separate from the live channel) the replay log needs its own retention policy. Decide and document: does the primary drop backlog, block new writes, or just grow an in-memory log for the process lifetime (acceptable here, since there's no persistence requirement and the assignment's scope is a single bounded exercise, not a long-running service)? Pick one and say so.

## MVP Definition

### Launch With (table stakes — see table above for full list)

- [ ] Length-prefixed framing + single JSON message schema
- [ ] Thread-safe store, async per-connection handling
- [ ] Bounded channel per replication link with a named, justified capacity
- [ ] Sequence numbers + idempotent replica apply
- [ ] Reconnect/resume replay from replica's last-applied seq
- [ ] *Some* mechanism (version-stamped read or sync-replicate-then-ack) satisfying read-your-writes
- [ ] 3-5 xUnit tests covering happy path, concurrency, and every DESIGN.md guarantee
- [ ] DESIGN.md, README.md, clean build, incremental commits

### Add If Time Permits (differentiators, in priority order)

- [ ] Version-stamped read-your-writes reusing the seq counter (highest leverage, lowest incremental cost)
- [ ] Ack-based replication with per-replica high-water mark
- [ ] Graceful degraded-replica handling (continue serving if one replica is down) — or describe in DESIGN.md if skipped

### Explicitly Defer / Do Not Build (see Anti-Features table)

- [ ] Leader election, failover/promotion, dynamic membership
- [ ] CLI/REPL, config systems, separate processes
- [ ] Binary wire format, protocol versioning/extensibility
- [ ] Persistence, TLS, auth, eviction/TTL, metrics/dashboards, containerization
- [ ] Padded test suites, production-grade shutdown orchestration

## Feature Prioritization Matrix

| Feature | Grading Value | Implementation Cost | Priority |
|---------|----------------|----------------------|----------|
| Length-prefixed framing | HIGH (explicit requirement) | LOW | P1 |
| Thread-safe concurrent access | HIGH (explicit requirement) | LOW | P1 |
| Bounded backpressure | HIGH (explicit requirement) | LOW-MEDIUM | P1 |
| Sequence numbers + idempotent convergence | HIGH (explicit requirement) | MEDIUM | P1 |
| Reconnect/resume replay | HIGH (explicit requirement) | MEDIUM | P1 |
| Read-your-writes mechanism (either variant) | HIGH (explicit requirement) | MEDIUM | P1 |
| DESIGN.md | HIGH (explicit, equally-weighted deliverable) | LOW (writing) / HIGH (thinking) | P1 |
| 3-5 targeted tests | HIGH (explicit requirement) | LOW-MEDIUM | P1 |
| Version-stamped read-your-writes (vs. sync-replicate alternative) | MEDIUM-HIGH (shows judgment, reuses existing machinery) | LOW | P2 |
| Ack-based replication + high-water mark | MEDIUM (enables cleaner degraded-ops story) | LOW-MEDIUM | P2 |
| Graceful degraded-replica handling | MEDIUM (explicitly invited by DESIGN.md prompt, can be described instead) | LOW | P2 |
| Any anti-feature in the table above | NEGATIVE (reads as not having read the spec) | MEDIUM-HIGH (wasted) | P3 (do not build) |

**Priority key:**
- P1: Required — missing it fails a stated Core Requirement or Deliverable
- P2: Should have if time remains after P1 is solid and tested — demonstrates judgment
- P3: Explicitly do not build — directly contradicts the assignment's stated scope

## Sources

- RavenDB-Assignment-Distributed-Cache-v2.pdf (project root) — primary source for all table-stakes and anti-feature classifications; direct quotes used throughout (Core Requirements, Constraints, Deliberate Simplifications & Shortcuts, Tests, Deliverables sections)
- `.planning/PROJECT.md` — project framing, scope calibration, constraints as already established for this project
- [Message Framing — Stephen Cleary](https://blog.stephencleary.com/2009/04/message-framing.html) — length-prefixed framing pattern, partial-read handling (MEDIUM-HIGH confidence, well-known canonical .NET async-socket source)
- [Protocol Design — Framing & Versioning](https://adhdecode.com/networking/network-programming/protocol-design-principles/) — confirms length-prefixing as the dominant framing choice (MEDIUM confidence, single source, consistent with Cleary and training-data knowledge)
- [Producer-Consumer in .NET with System.Threading.Channels](https://thecodeman.net/posts/producer-consumer-with-channels-in-dotnet) and [System.Threading.Channels for Producer-Consumer Pipelines](https://the-runtime.dev/articles/channels-producer-consumer/) — bounded `Channel<T>` as the idiomatic .NET backpressure mechanism (MEDIUM-HIGH confidence, multiple independent sources agree, consistent with documented `System.Threading.Channels` API semantics)
- [Version Stamps: The Simple Trick That Keeps Distributed Systems Sane](https://medium.com/@parthnandode07/version-stamps-the-simple-trick-that-keeps-distributed-systems-sane-f727cce3fa23), [How do you guarantee read-your-writes in otherwise eventual systems?](https://www.designgurus.io/answers/detail/how-do-you-guarantee-readyourwrites-in-otherwise-eventual-systems), [Read Your Own Writes on Async Replicas: PostgreSQL 19's WAIT FOR LSN](https://dev.to/sanme/read-your-own-writes-on-async-replicas-postgresql-19s-wait-for-lsn-4gjp), [Follower Reads Pattern in Distributed Systems](https://singhajit.com/distributed-systems/follower-reads/) — version-stamp/sequence-number read-your-writes pattern, cross-checked against Postgres LSN-wait and general "follower reads" literature (MEDIUM confidence, multiple independent sources converge on the same mechanism; this is established distributed-systems theory, not a novel claim)

---
*Feature research for: 3-node primary-replica in-memory TCP cache (RavenDB take-home assignment)*
*Researched: 2026-12-13*
