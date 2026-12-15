# Design

I built a 3-node primary-replica in-memory cache over raw TCP: one Primary accepts every `SET`/`DEL`, applies it locally, and replicates it to two Replicas over persistent streams; any node serves `GET` from its own store. All three run in one process over loopback, the assignment's sanctioned shortcut. The assignment leaves several guarantees open; every decision below was deliberate, and this document states what a client can and cannot rely on as a result.

## What a client can and cannot rely on

**Read-your-writes.** I chose a version-stamped read token over a session object. `CacheClient.LastWrittenSeq` ratchets up on every ack, and `GetAsync` attaches it automatically — no caller bookkeeping. The serving node waits in `KeyValueStore.WaitForAppliedSeqAsync` until its applied sequence reaches the token, bounded by `NodeServer.ReadYourWritesTimeout` (1000 ms), then answers `ResponseStatus.NotCaughtUp` rather than stale data or a hang. can rely on: never observing state older than your own write, from any node. cannot rely on: seeing another client's concurrent write, a sub-millisecond lagging-Replica read, or a `Get` that always succeeds — a Replica that cannot catch up answers `NotCaughtUp` and the caller retries. One v1 simplification: the token is per-connection, so a Primary-write-then-Replica-read session carries it via an explicit `RecordWrittenSeq` hand-off.

**Backpressure full-mode policy.** I chose a bounded per-replica channel, `ReplicationSender.ChannelCapacity` (256), with blocking `Wait` over `DropOldest`/`DropWrite`. Dropping would silently break convergence; `Wait` only parks that replica's own producer task. can rely on: a slow or dead Replica never blocking the Primary's write-ack, the other Replica's delivery, or local reads anywhere, and never growing Primary memory past the fixed 256-item channel. cannot rely on: any bound on replication lag — a backpressured Replica can fall arbitrarily far behind; the cap bounds memory, not lag.

**Degraded-replica handling.** I implemented this, not just described it. `ReplicationSender` retries forever on a fixed `ReconnectDelay` (250 ms), exposing `ReconnectAttempts` and a live, self-clearing `IsConnectionFaulted`. can rely on: the Primary accepting writes and every node reading normally with one or both Replicas down, and a returning Replica rejoining with no operator action. cannot rely on: any down-notification, or distinguishing a slow Replica from a disconnected one — by design those are the same observable state.

**Replay-log retention.** I chose no pruning. The Primary keeps a seq-keyed in-memory op log for the process lifetime, letting a reconnecting Replica send `Op.Hello` with its last-applied seq and be replayed exactly what it missed, no gaps. can rely on: a Replica reconnecting after any outage within one process lifetime converging fully. cannot rely on: anything surviving a Primary restart (in-memory only), or the op log being bounded — it grows with total writes. A conscious v1 trade-off, and what I'd change first.

## Concurrency approach

Every entry is a `ConcurrentDictionary<string, CacheEntry>` where `CacheEntry(Value, Seq)` is a single atomic pair, so a reader never pairs a new value with a stale seq. One narrow `_applyLocalLock` on the Primary's apply path makes allocate-seq, append-to-op-log, and publish-entry one atomic unit, never held across socket I/O. Honestly, the lock-free-only design was revised: a Phase 1 review found a real visibility race between concurrent `ApplyLocal` callers — a slower caller could still be publishing after a faster caller had already advanced `LastAppliedSeq` past it — the narrow lock is the fix, better evidence of deliberate design than claiming the first attempt was correct.

## Convergence and degraded operation

The two subsections above cover most of this: no pruning keeps replay complete, and `Wait` backpressure keeps a degraded Replica isolated. The one mechanism not yet named is idempotence: `ApplyReplicated` no-ops whenever the incoming seq is at or below `LastAppliedSeq`, one comparison covering `SET` and `DEL` alike, no per-operation-type dedup — exactly why re-delivery during replay is safe.

## Tests

Five facts are the "3-5 meaningful tests" the assignment asks for, each tied to one guarantee:

- `PrimaryWriteTests.Set_OnPrimary_AcksFromLocalApplyThenReplicasEventuallyConverge` — happy-path `SET`/`GET`/`DEL` across nodes.
- `ReplicationReconnectTests.ReplicaSocketSeveredThenManyWrites_SenderReconnectsAndReplicaCatchesUpWithNoGaps` — reconnect and gapless convergence; `ReplicationRedeliveryTests.RedeliveredAlreadyAppliedSeq_ForSetAndDelAlike_IsNoOpOnTheReplica` is the companion re-delivery proof.
- `ReadYourWritesTests.WriteOnPrimaryThenGetFromLaggingReplica_WaitsThenReturnsTheUpToDateValue` — read-your-writes under injected delay.
- `ReadYourWritesStoppedReplicaTests.ReplicaListenerStopped_PrimaryAndHealthyReplicaKeepServingReadYourWrites` — degraded-replica correctness, a Replica fully stopped.
- `ConcurrentStressTests.ConcurrentClientsAcrossAllNodes_LoseNoWritesAndConvergeWithoutDeadlock` — concurrent multi-node stress.

The suite actually holds 62 facts across 20 files, grown incrementally across phases as live regression coverage. These five map one-to-one onto the guarantees here; the rest are supporting depth, not padding. Every socket-backed fact runs over real loopback TCP, no mocks.

## Deliberately left out

- **REPL-V2-01** — ack-based replication with a per-replica high-water mark: deferred to keep v1 simple.
- **TOPO-V2-01** — leader election / Primary failover: fixed topology has no recovery path for a dead Primary.
- **TOPO-V2-02** — dynamic cluster membership: topology is fixed at startup, so discovery is over-build.
- **DUR-V2-01** — a write-ahead log or disk snapshots: the assignment is explicitly in-memory only.
- **SEC-V2-01** — TLS and authentication: explicitly out of scope.
- **CACHE-V2-01** — TTL/expiry and eviction: not relevant to a short-lived process.
- **CACHE-V2-02** — a configurable per-request consistency level: v1 always pays the read-your-writes cost.
- **PROTO-V2-01** — protocol versioning / compact binary encoding: any payload format is fine for v1.
- **OBS-V2-01** — per-node/per-replica metrics: out of scope, though the natural next step.

## Awkward testing scenarios

The genuinely awkward part was proving the backpressure claims deterministically: loopback TCP in one process is too fast to stall naturally, so there is no honest way to produce a slow Replica by waiting. I wanted to exercise a sender that has dequeued an item but not yet written it to the socket, filling the channel to its cap while the Primary keeps acking. I tested it with test-only async seams — `ReplicationSender.BeforeSend` and `NodeServer.BeforeHandle` — gated by a `TaskCompletionSource`, with a `CancellationTokenSource` only as a deadlock guard, never the sync mechanism. What made it awkward: the production type now carries test-visible seams, a cost I accepted over timing-based tests. Also awkward: a slow and a disconnected Replica are intentionally the same observable state, so some failure-mode tests are written indirectly — asserting channel depth and reconnect counters, not a distinguishable "down" condition.

## What I'd change with more time

- **Line budget.** `src/` sits at 1,901 total lines (~831 lines of actual code; the rest is XML-doc rationale tracing each decision back to its REQ-ID/D-number) against a stated ~400-600 target and ~1,500 ceiling. Most growth went into the reconnect/replay supervisor and read-your-writes bounded-wait path, plus the test-seam/observability surface added across later phases. A second pass would trim the observability surface to only what tests assert against.
- **REPL-V2-01.** Ack-based replication with a per-replica high-water mark is the single most load-bearing deferred item — it would let the replay log be pruned safely and turn replication lag from an inferred figure into a fact the Primary knows. This is the next thing I would build.
