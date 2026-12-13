---
phase: 02-node-listeners-primary-writes-local-reads
plan: 01
subsystem: infra
tags: [tcp, tcplistener, tcpclient, channels, xunit, dotnet8]

requires:
  - phase: 01-wire-protocol-in-memory-store
    provides: CacheRequest/CacheResponse/Op/ResponseStatus schema, MessageFraming.WriteMessageAsync/ReadMessageAsync, KeyValueStore.ApplyLocal/TryGetEntry
provides:
  - "NodeServer: TcpListener accept loop, pipelined per-connection dispatch, fan-in response channel with single socket writer, Op/role routing, StopAsync"
  - "NodePorts: fixed loopback port constants (Primary=15001, ReplicaB=15002, ReplicaC=15003)"
  - "ResponseStatus.NotPrimary enum value"
  - "Program.cs: real 3-node in-process bootstrap"
  - "NodeClusterCollection: xUnit collection serializing fixed-port socket tests"
affects: [03-replication-primary-to-replicas, 04-convergence-reconnect, 05-read-your-writes]

tech-stack:
  added: []
  patterns:
    - "One NodeServer type parameterized by isPrimary (not separate Primary/Replica classes)"
    - "Per-connection fan-in Channel<CacheResponse> (SingleReader=true, SingleWriter=false) drained by exactly one writer task per connection -- the only call site for WriteMessageAsync on that connection's stream"
    - "Op routed before role: Op.Get always checked first and routed to TryGetEntry, since ApplyLocal/ApplyReplicated throw ArgumentOutOfRangeException for Op.Get"
    - "Socket closure (not CancellationToken) as the shutdown unblock mechanism for in-flight NetworkStream reads"
    - "BeforeHandle test seam on NodeServer for deterministic pipelining-order tests without Task.Delay/Thread.Sleep"

key-files:
  created:
    - src/DistributedCache/Networking/NodePorts.cs
    - src/DistributedCache/Networking/NodeServer.cs
    - tests/DistributedCache.Tests/NodeClusterCollection.cs
    - tests/DistributedCache.Tests/NodeServerTests.cs
  modified:
    - src/DistributedCache/Protocol/Messages.cs
    - src/DistributedCache/Program.cs

key-decisions:
  - "ResponseStatus.NotPrimary appended as the last enum member (D-14) to keep existing ordinals stable"
  - "Fixed named loopback ports 15001/15002/15003 (D-20), shared verbatim by Phase 3's outgoing replica connections"
  - "One NodeServer type parameterized by isPrimary rather than separate Primary/Replica classes, to avoid duplicating accept/reader/writer plumbing against the project's line budget"
  - "StopAsync closes tracked TcpClient sockets to unblock in-flight reads, deliberately not relying on CancellationToken cancellation of NetworkStream reads (documented .NET 8 reliability issue)"

patterns-established:
  - "Pipelined per-connection dispatch: reader loop never awaits a handler before reading the next frame (D-15); responses funnel through a per-connection channel so out-of-order completion (D-16) never risks concurrent WriteAsync calls on one NetworkStream"
  - "Any unexpected exception inside a dispatched handler task is converted to a CacheResponse(ResponseStatus.Error, ...) written to the channel, so a fire-and-forget task failure can never silently hang a client awaiting that RequestId"

requirements-completed: [PRIM-01, PRIM-02]

duration: 25min
completed: 2026-12-13
---

# Phase 2 Plan 1: Node Listeners, Primary Writes & Local Reads Summary

**Three in-process `NodeServer` TCP listeners (1 Primary, 2 Replicas) on fixed loopback ports, with pipelined per-connection request dispatch, a fan-in response channel enforcing the single-writer-per-socket rule, and Op/role routing that applies writes locally on the Primary and rejects them with `NotPrimary` on a Replica.**

## Performance

- **Duration:** 25 min
- **Started:** 2026-12-13T21:20:00+02:00 (approx, first task commit 21:23:47+02:00)
- **Completed:** 2026-12-13T21:26:10+02:00
- **Tasks:** 3
- **Files modified:** 6 (4 created, 2 modified)

## Accomplishments
- `NodeServer` stands up a real `TcpListener` accept loop on `IPAddress.Loopback`, dispatches each inbound request to its own task without awaiting the previous one (D-15), and drains all responses for a connection through one `Channel<CacheResponse>` consumed by exactly one writer task per connection — the only code path that ever calls `MessageFraming.WriteMessageAsync` on that connection's stream.
- The Primary applies `Set`/`Del` via `KeyValueStore.ApplyLocal` and acks with the exact sequence number the store assigned; every node (Primary and both Replicas) serves `Get` from its own local store via `TryGetEntry`, checked before any role branching so `Op.Get` never reaches `ApplyLocal`/`ApplyReplicated` (both throw for it by design).
- A Replica returns `ResponseStatus.NotPrimary` for `Set`/`Del` and keeps the connection open for further requests (D-13/D-14).
- `Program.cs` is now a real bootstrap: three `NodeServer` instances (one per role), each with its own `KeyValueStore`, started on `NodePorts.Primary`/`ReplicaB`/`ReplicaC`, running until Ctrl-C and shutting down via `StopAsync`.
- `StopAsync` closes tracked sockets (not token cancellation) to reliably unblock in-flight reads and release the port — verified by running the full test suite twice in a row with no `AddressInUse` failures.
- A raw-socket `NodeServerTests` fact proves a SET against the Primary over a real loopback connection acks `Ok` with `Seq == 1`/`RequestId == 1`, cross-checked against `Store.TryGetEntry`.
- `NodeClusterCollection` establishes the `NodeCluster` xUnit collection (`DisableParallelization = true`, D-21) that every fixed-port socket/integration test class in this phase and later must opt into.

## Task Commits

Each task was committed atomically:

1. **Task 1: Add ResponseStatus.NotPrimary and the fixed node port constants** - `123df57` (feat)
2. **Task 2: Build NodeServer and the 3-node bootstrap** - `81406d7` (feat)
3. **Task 3: Add the serialized socket-test collection and raw-socket SET proof** - `dce4f84` (test)

**Plan metadata:** (final docs commit recorded separately by orchestrator in worktree mode)

## Files Created/Modified
- `src/DistributedCache/Networking/NodePorts.cs` - Fixed named loopback port constants per node role (D-20)
- `src/DistributedCache/Networking/NodeServer.cs` - Accept loop, pipelined dispatch, fan-in response channel, Op/role routing, StopAsync
- `src/DistributedCache/Protocol/Messages.cs` - Appended `ResponseStatus.NotPrimary` (D-14)
- `src/DistributedCache/Program.cs` - Real 3-node bootstrap replacing the Phase 1 placeholder
- `tests/DistributedCache.Tests/NodeClusterCollection.cs` - `[CollectionDefinition("NodeCluster", DisableParallelization = true)]` marker (D-21)
- `tests/DistributedCache.Tests/NodeServerTests.cs` - Raw-socket proof the Primary acks a SET with the assigned seq

## Decisions Made
- `ResponseStatus.NotPrimary` appended last, not inserted, so existing serialized ordinals stay stable (the wire format uses `JsonStringEnumConverter`, so this costs nothing but was still worth preserving per the plan's explicit instruction).
- One `NodeServer` type parameterized by `isPrimary` rather than separate `PrimaryNodeServer`/`ReplicaNodeServer` types, per RESEARCH.md Pitfall 4 and the project's line-budget concern — the only behavioral difference is the one `if (!isPrimary)` branch inside `Handle`.
- `StopAsync` closes tracked `TcpClient` sockets (not `CancellationToken` cancellation of the `NetworkStream` read) to unblock in-flight reads, per RESEARCH.md Pitfall 2's documented .NET 8 `NetworkStream` cancellation reliability issue.

## Deviations from Plan

None - plan executed exactly as written. One compile-time fix was required and is documented below as it falls under Rule 3 (blocking issue).

### Auto-fixed Issues

**1. [Rule 3 - Blocking] Reordered exception catch clauses in the connection reader loop**
- **Found during:** Task 2 (`dotnet build -warnaserror`)
- **Issue:** The reader loop's `catch` clauses were written in the order `IOException, ObjectDisposedException, ProtocolException, EndOfStreamException`. `EndOfStreamException` derives from `IOException` in the BCL, so the compiler reported CS0160 ("previous catch clause already catches all exceptions of this or of a super type") and the build failed under `-warnaserror`.
- **Fix:** Reordered the catches so `EndOfStreamException` is checked before the broader `IOException`, matching the standard most-derived-first exception handling convention.
- **Files modified:** `src/DistributedCache/Networking/NodeServer.cs`
- **Verification:** `dotnet build -warnaserror` exits 0 for the whole solution.
- **Committed in:** `81406d7` (part of Task 2 commit)

---

**Total deviations:** 1 auto-fixed (1 blocking/compile error)
**Impact on plan:** Purely a compile-order fix with no behavioral change; no scope creep.

## Issues Encountered
None beyond the auto-fixed compile ordering issue above.

## User Setup Required

None - no external service configuration required.

## Next Phase Readiness
- `NodePorts.Primary/ReplicaB/ReplicaC` are ready for Phase 3's Primary to dial directly when opening its two outgoing replica connections.
- `NodeServer.Store` is exposed and ready for Phase 3's replication sender to read from / Phase 4's replica apply loop to write into.
- `NodeServer.BeforeHandle` test seam is available for future deterministic pipelining/ordering tests without resorting to `Task.Delay`/`Thread.Sleep`.
- No blockers. `CacheClient` (D-18/D-19) is this phase's other planned deliverable per CONTEXT.md but is scoped to a separate plan within Phase 2 (02-02 per the phase's plan map) — not built in this plan.

## Self-Check: PASSED

- FOUND: src/DistributedCache/Networking/NodePorts.cs
- FOUND: src/DistributedCache/Networking/NodeServer.cs
- FOUND: tests/DistributedCache.Tests/NodeClusterCollection.cs
- FOUND: tests/DistributedCache.Tests/NodeServerTests.cs
- FOUND: commit 123df57 (git log --oneline --all)
- FOUND: commit 81406d7 (git log --oneline --all)
- FOUND: commit dce4f84 (git log --oneline --all)
- FOUND: `dotnet test` passes 30/30, run twice back-to-back with no AddressInUse failures

---
*Phase: 02-node-listeners-primary-writes-local-reads*
*Completed: 2026-12-13*
