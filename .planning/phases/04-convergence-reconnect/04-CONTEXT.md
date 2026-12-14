# Phase 4: Convergence & Reconnect - Context

**Gathered:** 2026-12-14
**Status:** Ready for planning

<domain>
## Phase Boundary

Phase 3 built a Primary that replicates to two Replicas but never recovers from a dropped connection (D-22/D-23: dial once, exit permanently on fault, "disconnected" and "fully backpressured" are mechanically the same state). Phase 4 adds the actual recovery path: the Primary detects a faulted replica connection, retries connecting to it, and on reconnect runs a `Hello{lastAppliedSeq}` handshake so the replica reports where it left off — the Primary then replays exactly the operations that replica is missing (reusing `KeyValueStore.FollowFromAsync`, built in Phase 3 specifically for this), rather than always restarting from seq 0.

`KeyValueStore.ApplyReplicated`'s idempotency gate (`seq <= LastAppliedSeq` → no-op, Phase 1 D-09) and the op log's no-pruning retention (Phase 3 D-26) are already structurally in place and need no changes — this phase is about the reconnect *lifecycle* (detect → retry → handshake → resume replay from the right cursor), not about building new idempotency or storage mechanics.

No leader election, no replica-initiated outbound connections, no snapshot transfer (the replay log is the chosen mechanism per CONV-01's "or sends a full snapshot" alternative — not exercised). No changes to client-facing read/write behavior — that's Phase 5 (RYW).

Maps to requirements: **CONV-01, CONV-02, CONV-03**.

</domain>

<decisions>
## Implementation Decisions

### Reconnect trigger & cadence
- **D-28:** The Primary retries a faulted/down replica connection **forever**, on a fixed short delay — not bounded attempts followed by a terminal "permanently down" state. Matches `CLAUDE.md`'s stated pattern ("a loop with a short delay") for this fixed 3-node topology; a replica that comes back up at any point reconnects with no operator action and no "give up" threshold to design, justify, or test.
- **D-29:** The retry loop logs/observes on a **throttled** basis (e.g. only on state transitions, or every Nth attempt) rather than every single retry — same flat fixed-delay cadence as D-28, just without spamming output for a replica that stays down for a long time.

### What "disconnect" means for tests and DESIGN.md
- **D-30:** A simulated disconnect in Phase 4's tests **severs only the TCP connection** between the Primary's `ReplicationSender` and the target Replica's listener. The Replica's `NodeServer` and its `KeyValueStore` keep running — `LastAppliedSeq` is preserved across the outage. This is what makes the `Hello{lastAppliedSeq}` handshake meaningful: reconnect has a real, nonzero gap to replay, matching ROADMAP's success criterion 3 ("reconnecting after many writes catches up fully with no gaps"). Tearing down and restarting the whole Replica node (with a fresh, empty store) was explicitly rejected — it would make reconnect degenerate into "replay everything from seq 0," which `FollowFromAsync(0, ...)` already does today and would prove nothing new.
- **D-31:** Tests trigger the disconnect by **closing the replica-side socket** — the specific `TcpClient` the Replica's `NodeServer` accepted for that replication connection — not by adding a new test-only trigger method on `ReplicationSender`. The Primary's sender task then hits a real `IOException` on its next write, the same organic failure path D-23 already established in Phase 3. This requires `NodeServer` to expose a way for a test to identify and close the one accepted connection that corresponds to a given `ReplicationSender` (Claude's discretion on exact shape — see Claude's Discretion below).

### Reconnect observability
- **D-32:** `ReplicationSender` gains a new reconnect-attempt counter/flag (exact name/shape is Claude's discretion) alongside the existing D-27 surface (`Lag`, `ChannelCount`, `IsChannelFull`, `IsConnectionFaulted`), so tests can assert "the sender is actively retrying" directly and DESIGN.md can describe the retry loop concretely.
- **D-33:** `IsConnectionFaulted` becomes a **live, clearable** signal instead of Phase 3's sticky "has ever faulted" meaning: `true` while down/retrying, `false` again once reconnected and sending. This is a deliberate behavior change from Phase 3's D-23 doc comment ("never cleared... there is no reconnect loop to clear it") — that comment is now stale and must be updated to describe the new retry-forever lifecycle, not just cite it as-is.

### Claude's Discretion
- **Hello handshake wire mechanics:** `Messages.cs`'s existing doc comment already commits to expressing Hello "as a value on this same record" (the shared `CacheRequest`/`CacheResponse` schema, no second message type). Given only the Primary ever dials out (Replicas are pure listeners, locked since Phase 2/3), the natural shape is: on each (re)connect, the Primary's `ReplicationSender` sends a request (e.g. a new additive `Op.Hello` value, mirroring D-14's precedent of adding `ResponseStatus.NotPrimary` without disturbing existing ordinals) and the Replica's `NodeServer.Handle()` responds with its own `LastAppliedSeq`. The producer then calls `FollowFromAsync(helloSeq, ct)` using that reported cursor instead of always starting at 0. This was not asked of the user directly (it's wire-level mechanics, not vision), but it is load-bearing for CONV-01 and should not be inverted (e.g. making the Replica dial out) without re-opening this discussion — that would conflict with Phase 2/3's locked connection-direction decisions (D-20, D-22).
- Exact name/shape of the D-32 reconnect-attempt field (a counter, a bool, or both) — pick whatever is simplest to assert against in tests, same discretion Phase 3's D-27 was given.
- How a test identifies "the one accepted connection belonging to this `ReplicationSender`" on the Replica's `NodeServer` side (D-31) — e.g. exposing the list of active accepted `TcpClient`s, or tagging a connection by arrival order/role. Implementation detail, not user vision.
- Whether reconnect creates a brand-new `ReplicationSender`/channel/producer/sender-task triple per attempt, or reuses the existing instance's fields — since the new cursor always comes from the replica's freshly-reported `LastAppliedSeq` (not from wherever an old, possibly-stale channel left off), discarding and rebuilding on each successful reconnect is the simpler and safer default, but this is architecture shape, not a user decision.
- Whether the fixed retry delay constant lives as a named constant on `ReplicationSender` (mirroring `ChannelCapacity`, D-24) — yes, for the same "tests and DESIGN.md can both reference it" reasoning; exact value (e.g. 250ms–1s) is Claude's discretion.

</decisions>

<canonical_refs>
## Canonical References

**Downstream agents MUST read these before planning or implementing.**

### Assignment source
- `RavenDB-Assignment-Distributed-Cache-v2.pdf` — original assignment brief (untracked, local only). Grounds the Convergence core requirement this phase implements.

### Project planning docs
- `.planning/PROJECT.md` — Core Value; locked Key Decisions, including the per-replica bounded-channel decision this phase's reconnect loop must not disturb.
- `.planning/REQUIREMENTS.md` — `CONV-01`, `CONV-02`, `CONV-03` (this phase's requirements, full acceptance language); also `REPL-V2-01` (deferred ack-based high-water mark/pruning — explicitly NOT built now, confirms the op log stays unbounded-for-process-life per D-26).
- `.planning/ROADMAP.md` §Phase 4 — phase goal and the three success criteria this plan must satisfy.

### Stack guidance
- `CLAUDE.md` §Stack Patterns by Variant — "a fixed list of `TcpClient` connections... with simple reconnect-on-failure retry logic (a loop with a short delay)" is the exact pattern D-28/D-29 implement now, deferred from Phase 3's D-22 specifically for this phase.
- `CLAUDE.md` §What NOT to Use — `Thread.Sleep`/`Task.Delay`-based test synchronization is banned (informs D-31's organic-failure test trigger and any reconnect test's completion-signal design); single-writer-per-socket rule still applies to `ReplicationSender`'s rebuilt connection.

### Phase 1 — locked building blocks (idempotency and signal infra this phase reuses unmodified)
- `.planning/phases/01-wire-protocol-in-memory-store/01-CONTEXT.md` — D-09 (`ApplyLocal`/`ApplyReplicated` split), D-10 (`LastAppliedSeq`), D-11 (DEL tombstone semantics — why CONV-02's idempotency gate needs no per-op-type branching).
- `src/DistributedCache/Storage/KeyValueStore.cs` — `ApplyReplicated` (already idempotent via `seq <= LastAppliedSeq`, CONV-02 — no changes needed), `LastAppliedSeq` (what a Hello handshake reports and what reconnect's starting cursor comes from).

### Phase 2 — locked building blocks (connection-direction constraint)
- `.planning/phases/02-node-listeners-primary-writes-local-reads/02-CONTEXT.md` — D-14 (additive `ResponseStatus` enum precedent — the model for adding `Op.Hello`), D-20/D-21 (fixed ports, test-parallelization-disabled convention this phase's reconnect tests also depend on).
- `.planning/phases/02-node-listeners-primary-writes-local-reads/02-PATTERNS.md` — test naming convention (`MethodOrScenario_Condition_ExpectedResult`), still in force per 03-PATTERNS.md.

### Phase 3 — locked building blocks (this phase's direct foundation and the decisions it supersedes)
- `.planning/phases/03-replication-backpressure/03-CONTEXT.md` — D-22/D-23 (no-reconnect-loop, sender-exits-permanently — **this phase changes D-23's "never cleared" sticky-fault behavior per D-33**, D-22's "no reconnect loop" per D-28/D-29), D-24/D-25 (channel capacity/mode — unchanged, must survive reconnect unmodified), D-26 (shared op log + `FollowFromAsync` — this phase's actual replay mechanism), D-27 (existing `Lag`/`ChannelCount`/`IsChannelFull`/`IsConnectionFaulted` observability surface — this phase extends it per D-32/D-33, does not replace it).
- `.planning/phases/03-replication-backpressure/03-PATTERNS.md` — `BeforeSend` deterministic test-seam convention (mirrors `NodeServer.BeforeHandle`), exception catalog for "connection failed, exit/retry" handling (`IOException`/`ObjectDisposedException`/`SocketException`), socket-closure-not-cancellation teardown discipline — all directly reusable for this phase's reconnect-loop implementation and tests.
- `src/DistributedCache/Storage/KeyValueStore.cs` — `FollowFromAsync(fromSeqExclusive, ct)` (built in Phase 3 explicitly as "the foundation Phase 4's CONV-01/CONV-03 replay-on-reconnect needs" — call with the replica's Hello-reported seq instead of always `0`).
- `src/DistributedCache/Networking/ReplicationSender.cs` — `StartAsync` (dials once, no retry — D-22, to be extended with D-28's retry loop), `RunProducerAsync`/`RunSenderAsync` (the producer/sender pair whose lifecycle this phase's reconnect loop re-creates per attempt), `IsConnectionFaulted`/`Lag`/`ChannelCount`/`IsChannelFull` (D-27, to be extended per D-32/D-33).
- `src/DistributedCache/Networking/NodeServer.cs` — `Handle()` (gets the new `Op.Hello` branch), `HandleConnectionAsync` (where a test needs a seam to identify/close one specific accepted replication connection per D-31), `StopAsync` (existing force-close-tracked-clients precedent to mirror for D-31's narrower "close just one connection" need).
- `src/DistributedCache/Protocol/Messages.cs` — `Op` enum (gains `Op.Hello`, additive per D-14's precedent), `CacheRequest`/`CacheResponse` (Hello's `Seq` field carries the replica's own `LastAppliedSeq`, reusing D-02's dual-purpose field convention rather than adding a new field).

</canonical_refs>

<code_context>
## Existing Code Insights

### Reusable Assets
- `KeyValueStore.FollowFromAsync(fromSeqExclusive, ct)` — already supports starting from any cursor, not just 0; this phase's entire replay mechanism is "call this with the replica's Hello-reported seq instead of the current hardcoded `0`."
- `KeyValueStore.ApplyReplicated` — already idempotent (CONV-02); no changes.
- `ReplicationSender`'s existing bounded-channel/producer/sender-task structure (D-24/D-25) — the reconnect loop rebuilds this same triple per attempt rather than inventing a new structure.
- `NodeServer.BeforeHandle` / `ReplicationSender.BeforeSend` — existing test-only deterministic seams; the reconnect tests' "disconnect" trigger (D-31) is a new, different mechanism (closing a real socket, not gating on a `TaskCompletionSource`), but these seams remain useful for pausing delivery during a reconnect test if needed.

### Established Patterns
- Additive, non-breaking enum extension (D-14's `ResponseStatus.NotPrimary` precedent) — directly reused for adding `Op.Hello`.
- Socket-closure-not-cancellation teardown (`NodeServer.StopAsync`, `ReplicationSender.DisposeAsync`, `CacheClient.DisposeAsync`) — the same discipline applies to both the D-31 test-triggered disconnect and the reconnect loop's own teardown of a failed attempt before retrying.
- `[Collection("NodeCluster")]` + `NodeClusterFixture` test infrastructure, fixed ports (D-20/D-21) — this phase's reconnect tests reuse the same fixture rather than building new test plumbing.
- Exception catalog for "this connection failed" (`IOException`/`ObjectDisposedException`/`SocketException`, Phase 3 D-23) — the reconnect loop's retry trigger is "catch one of these, then retry," not a new detection mechanism.

### Integration Points
- `ReplicationSender.StartAsync` currently dials once and never retries (D-22) — this phase wraps that dial in a loop that keeps retrying on a fixed delay (D-28/D-29) instead of letting the sender task exit permanently.
- `NodeServer.Handle()` currently has no branch for anything but `Get`/`Set`/`Del` — gains the `Op.Hello` branch (responds with `_store.LastAppliedSeq`).
- `NodeServer`'s connection tracking (`_activeClients`/`_connectionTasks`, used today only by `StopAsync`) is the natural place to add whatever narrow accessor D-31's test seam needs to identify one specific accepted connection.

</code_context>

<specifics>
## Specific Ideas

- The Hello handshake direction (Primary asks, Replica answers with its own seq) was deliberately reasoned through during discussion rather than left ambiguous, specifically because the ROADMAP/REQUIREMENTS phrasing ("replica sends Hello{lastAppliedSeq}") could be misread as requiring the Replica to dial out or push unprompted — it does not; the Replica's answer to the Primary's request still "sends" its own lastAppliedSeq, satisfying the intent without inverting the locked connection topology.
- D-30's "sever connection only, don't wipe the replica's store" choice was explicitly chosen because the alternative (full replica restart with a fresh store) would make the reconnect catch-up trivial/uninteresting — this is worth a line in DESIGN.md's "what I chose and why" for CONV-01, since it's the thing that makes the handshake's nonzero-cursor behavior actually get exercised by tests.

</specifics>

<deferred>
## Deferred Ideas

None — discussion stayed within phase scope.

</deferred>

---

*Phase: 4-Convergence & Reconnect*
*Context gathered: 2026-12-14*
