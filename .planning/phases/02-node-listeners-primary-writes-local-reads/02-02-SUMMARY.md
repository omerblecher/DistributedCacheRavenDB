---
phase: 02-node-listeners-primary-writes-local-reads
plan: 02
subsystem: networking
tags: [tcpclient, taskcompletionsource, correlation, xunit, dotnet8]

requires:
  - phase: 02-node-listeners-primary-writes-local-reads
    plan: 01
    provides: NodeServer (accept loop, fan-in response channel, Op/role routing, StopAsync), NodePorts fixed loopback constants, NodeClusterCollection serialized xUnit collection
  - phase: 01-wire-protocol-in-memory-store
    provides: CacheRequest/CacheResponse/Op/ResponseStatus schema, MessageFraming.WriteMessageAsync/ReadMessageAsync
provides:
  - "CacheClient: TcpClient wrapper with background reader loop, RequestId correlation via ConcurrentDictionary<long, TaskCompletionSource<CacheResponse>>, register-before-send ordering, SemaphoreSlim-serialized single-writer-per-socket sends (D-18/D-19)"
  - "NodeClusterFixture: IAsyncLifetime per-test-class 3-node cluster lifecycle, consumed via IClassFixture + [Collection(\"NodeCluster\")]"
  - "PrimaryWriteTests: PRIM-01 proof over real loopback sockets"
affects: [03-replication-primary-to-replicas, 04-convergence-reconnect, 05-read-your-writes]

tech-stack:
  added: []
  patterns:
    - "Register-before-send correlation: _pending[requestId] = tcs precedes the framing write in SendAsync, closing the loopback race where a response could otherwise land before registration"
    - "TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously) so the reader loop thread never runs an awaiting caller's continuation synchronously"
    - "SemaphoreSlim(1,1) held only across the single WriteMessageAsync call, never across the awaited response -- the client's one physical NetworkStream has no other write path to serialize against, so a channel+writer-task model (used server-side) would be unnecessary ceremony here"
    - "IClassFixture (not a collection fixture) for NodeClusterFixture: fresh stores and a fresh cluster per test class, while the NodeCluster collection's DisableParallelization keeps fixed ports from colliding across classes"

key-files:
  created:
    - src/DistributedCache/Networking/CacheClient.cs
    - tests/DistributedCache.Tests/NodeClusterFixture.cs
    - tests/DistributedCache.Tests/PrimaryWriteTests.cs
  modified: []

key-decisions:
  - "SemaphoreSlim over a Channel<T>+dedicated-writer-task for CacheClient's send-side serialization, per CLAUDE.md's explicit guidance that SemaphoreSlim is for exactly this case: one socket, no other write path to serialize against"
  - "Reader loop drops responses for RequestIds with no registered waiter instead of throwing -- an already-cancelled/disposed caller's late response must not crash the loop for every other in-flight caller"
  - "DisposeAsync faults all pending callers with ObjectDisposedException as a final safety net, even though the reader loop's own exception/EOF path already faults them first in the normal case"

requirements-completed: [PRIM-01]

duration: 2min
completed: 2026-12-13
---

# Phase 2 Plan 2: CacheClient, NodeClusterFixture & PRIM-01 Proof Summary

**A `TcpClient`-wrapping `CacheClient` with a background reader loop that correlates responses to in-flight calls by `RequestId` (never socket arrival order), a per-test-class 3-node cluster fixture, and two integration tests proving the Primary acks SET/DEL with its own locally-assigned sequence numbers before any replica is contacted.**

## Performance

- **Duration:** ~2 min (first task commit 21:33:22+02:00, last task commit 21:34:56+02:00)
- **Tasks:** 3
- **Files modified:** 3 (3 created, 0 modified)

## Accomplishments

- `CacheClient` connects to any node over loopback, exposes `SetAsync`/`DelAsync`/`GetAsync`/`DisposeAsync`, and supports multiple concurrent in-flight calls on one connection, each resolved against its own `RequestId` via a `ConcurrentDictionary<long, TaskCompletionSource<CacheResponse>>` registered **before** the request is written -- closing the loopback race where a fast response could otherwise arrive before registration completes.
- Every request write is serialized behind a `SemaphoreSlim(1,1)` held only across the single `WriteMessageAsync` call, never across the awaited response -- so concurrent `SendAsync` callers can never interleave bytes on the one physical `NetworkStream`.
- The reader loop never throws over an orphaned response (a `RequestId` nobody is waiting on is dropped silently) and, on any exception or clean EOF, drains and faults every still-pending caller so a dead connection fails its callers instead of hanging them forever.
- `NodeClusterFixture` (`IAsyncLifetime`) stands up all three `NodeServer` instances on the fixed `NodePorts`, each with its own `KeyValueStore`, tracks every `CacheClient` it hands out via `ConnectAsync`, and tears down clients before nodes in `DisposeAsync` so the fixed ports are reliably released for the next test class in the serialized `NodeCluster` collection.
- `PrimaryWriteTests` proves PRIM-01 over real sockets: a SET then DEL on the Primary ack with consecutive sequence numbers cross-checked against the Primary's own store state (including the DEL tombstone), and a SET's ack returns while neither replica's store holds the key -- the "ack after local apply only, no replica contact" half of PRIM-01 made observable, with a comment documenting that Phase 3 will replace (not silently delete) that assertion once replication exists.
- Full suite: 32/32 passed, run twice back-to-back with no `AddressInUse` failures, confirming the fixture genuinely releases the fixed ports.

## Task Commits

Each task was committed atomically:

1. **Task 1: Build CacheClient with a background reader loop and RequestId correlation** - `102f137` (feat)
2. **Task 2: Build NodeClusterFixture for per-test-class 3-node lifecycle** - `95c75cf` (feat)
3. **Task 3: Prove PRIM-01 -- SET and DEL on the Primary ack with consecutive assigned sequence numbers** - `24afc48` (test)

**Plan metadata:** (final docs commit recorded separately by orchestrator in worktree mode)

## Files Created/Modified

- `src/DistributedCache/Networking/CacheClient.cs` - TcpClient wrapper, background reader loop, RequestId correlation, single-writer-per-socket send serialization (D-18/D-19)
- `tests/DistributedCache.Tests/NodeClusterFixture.cs` - Per-test-class 3-node cluster lifecycle plus tracked `CacheClient` connect helper
- `tests/DistributedCache.Tests/PrimaryWriteTests.cs` - PRIM-01 proof: SET/DEL on the Primary ack with consecutive assigned seqs, no replica contact

## Decisions Made

- `SemaphoreSlim` over a `Channel<T>` + dedicated-writer-task for `CacheClient`'s send-side serialization, per CLAUDE.md's explicit guidance that `SemaphoreSlim` is the right tool when there is no other write path on the socket to serialize against (unlike the server side, which has many concurrently-dispatched handler tasks all wanting to write).
- Reader loop drops (does not throw on) a response whose `RequestId` has no registered waiter -- an already-cancelled or disposed caller's late response must not crash the loop for every other in-flight caller on the same connection.
- `DisposeAsync` faults all remaining pending callers with `ObjectDisposedException` as a final safety net after awaiting the reader task, even though the reader loop's own exception/EOF path already faults them in the normal shutdown case -- belt-and-suspenders against a caller registered between the reader loop's last fault pass and dispose.

## Deviations from Plan

None - plan executed exactly as written. No auto-fixes, no architectural changes, no scope creep.

## Issues Encountered

None. Build succeeded cleanly with `-warnaserror` on every task, and both `dotnet test --filter "FullyQualifiedName~PrimaryWriteTests"` and the full suite passed on the first attempt.

## User Setup Required

None - no external service configuration required.

## Next Phase Readiness

- `CacheClient` is now the one client type every later phase extends. Phase 5 (RYW-01) will add a `LastWrittenSeq` field and have `SetAsync`/`DelAsync` record the acked seq, then have `GetAsync` pass it as the read token -- the `Seq` parameter's forward reference is documented in `CacheClient`'s XML-doc, not stubbed.
- `NodeClusterFixture` is ready for Phase 3's replication tests and Phase 4's convergence tests to reuse directly (`Primary`/`ReplicaB`/`ReplicaC` are exposed, not just ports, so tests can pre-seed a Replica's store or set `BeforeHandle`).
- `PrimaryWriteTests`' `Set_OnPrimary_AcksWithoutAnyReplicaInvolvement` fact explicitly documents that Phase 3 will replace its "replica stores never hold the write" assertion with a convergence assertion once replication exists -- not a gap, a tracked boundary.
- No blockers.

## Self-Check: PASSED

- FOUND: src/DistributedCache/Networking/CacheClient.cs
- FOUND: tests/DistributedCache.Tests/NodeClusterFixture.cs
- FOUND: tests/DistributedCache.Tests/PrimaryWriteTests.cs
- FOUND: commit 102f137 (git log --oneline --all)
- FOUND: commit 95c75cf (git log --oneline --all)
- FOUND: commit 24afc48 (git log --oneline --all)
- FOUND: `dotnet test` passes 32/32, run twice back-to-back with no AddressInUse failures

---
*Phase: 02-node-listeners-primary-writes-local-reads*
*Completed: 2026-12-13*
