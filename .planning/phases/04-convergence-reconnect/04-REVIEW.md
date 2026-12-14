---
phase: 04-convergence-reconnect
reviewed: 2026-12-14T00:00:00Z
depth: standard
files_reviewed: 9
files_reviewed_list:
  - src/DistributedCache/Protocol/Messages.cs
  - src/DistributedCache/Networking/NodeServer.cs
  - tests/DistributedCache.Tests/NodeServerTests.cs
  - src/DistributedCache/Networking/ReplicationSender.cs
  - tests/DistributedCache.Tests/ReplicationReconnectTests.cs
  - tests/DistributedCache.Tests/ReplicationRedeliveryTests.cs
  - src/DistributedCache/Program.cs
  - tests/DistributedCache.Tests/ReplicationTests.cs
  - tests/DistributedCache.Tests/ReplicationDisconnectedReplicaTests.cs
findings:
  critical: 2
  warning: 3
  info: 1
  total: 6
status: issues_found
---

# Phase 04: Code Review Report

**Reviewed:** 2026-12-14T00:00:00Z
**Depth:** standard
**Files Reviewed:** 9
**Status:** issues_found

## Summary

Reviewed the Phase 4 convergence/reconnect work: the `Op.Hello` handshake (`Messages.cs`,
`NodeServer.Handle`), the reconnect-forever supervisor loop in `ReplicationSender`, and the
accompanying integration tests. The design is well-documented and the happy-path reconnect
scenario (`ReplicationReconnectTests`) is sound and exercised by a real socket severance.

Two BLOCKER-level defects were found by tracing exception flow and routing-condition logic
rather than reading the happy path alone:

1. `ReplicationSender.RunConnectionLoopAsync`'s fault-classification `catch` chain omits
   `ProtocolException` (`MessageFraming`'s own malformed/oversized-frame exception type), which
   means a single malformed or oversized frame on a replication socket kills the "retry forever"
   supervisor permanently and silently — the opposite of this phase's core D-28 promise.
2. `NodeServer.HandleConnectionAsync`'s inline fast-path routing condition for replicated writes
   (`!_isPrimary && Op != Get && Seq > 0`) also matches an `Op.Hello` request with a nonzero
   `Seq`, and that branch unconditionally discards whatever `Handle` returns on the assumption
   it is always `null`. For Hello, `Handle` actually produces a real response — so a Hello with
   `Seq > 0` is silently black-holed and the caller hangs forever. Reachable by any raw-socket
   peer given this project's documented no-authentication threat model (T-03-04).

Three WARNING-level robustness/consistency gaps were also found (a leaked `TcpClient` on a
failed connect/handshake attempt, a silent broad `catch (Exception)` in the inline replicated-
apply path, and a thread-visibility inconsistency between `_isConnectionFaulted` and
`_tcpClient`/`_stream`).

## Critical Issues

### CR-01: ReplicationSender's reconnect-forever loop dies permanently on a malformed/oversized frame

**File:** `src/DistributedCache/Networking/ReplicationSender.cs:284-411` (catch chain at 336-357)

**Issue:**
`RunConnectionLoopAsync`'s per-attempt `try` wraps the connect/handshake (`ConnectAndHandshakeAsync`,
which calls `SendHelloAsync` → `MessageFraming.ReadMessageAsync<CacheResponse>`) and the
producer/sender tasks (which call `MessageFraming.WriteMessageAsync`). `MessageFraming` throws
`ProtocolException` (see `src/DistributedCache/Protocol/MessageFraming.cs:65-69,103-107,112-125`)
for three concrete, reachable conditions: an oversized outgoing payload (>`MaxFrameBytes`,
4 MiB), a corrupt/out-of-range incoming length prefix, and a JSON payload that fails to
deserialize.

The catch chain in `RunConnectionLoopAsync` only catches `OperationCanceledException`,
`EndOfStreamException`, `IOException`, `SocketException`, and `ObjectDisposedException`
(lines 336-357). `ProtocolException` is not a subtype of any of these (it derives directly from
`Exception`), so it is not caught anywhere in this method. The method's own doc comment confirms
this is an oversight, not an intentional design decision — it explicitly enumerates
"`IOException`/`SocketException`/`ObjectDisposedException`/`EndOfStreamException`" as the
complete set of "this attempt is over, retry" triggers (lines 278-282), with no mention of
`ProtocolException`.

Consequences:
- If a replica ever answers the `Hello` handshake with a malformed/corrupt frame (bad length
  prefix, truncated-but-still-length-valid JSON, etc.), `SendHelloAsync`'s
  `ReadMessageAsync<CacheResponse>` throws `ProtocolException`, which propagates straight out of
  `RunConnectionLoopAsync` and terminates `_supervisorTask` for good. No further reconnect
  attempts are ever made for that replica, `IsConnectionFaulted` is never set (the `finally`
  block's fault bookkeeping is never reached because the exception escapes the `try`/`catch`
  entirely... actually — more precisely, it escapes because none of the five `catch` clauses
  match, so the `finally` block still runs, but after `finally` completes the exception
  continues to propagate out of the method), and nobody observes the fault because
  `_supervisorTask` is never awaited except in `DisposeAsync`'s best-effort bounded
  `Task.WhenAny`, which swallows any exception in its own `catch (Exception)` (lines 519-522)
  without logging it.
- The same gap applies to a legitimate (non-malicious) large value: a client `SET` whose value
  sits just under the 4 MiB client→primary frame limit can, once wrapped in a `CacheRequest`
  with the extra `Op`/`Key`/`Seq`/`RequestId` overhead for replication, push the serialized
  frame slightly over `MaxFrameBytes` when `RunSenderAsync` replicates it — `WriteMessageAsync`
  throws `ProtocolException` there too, with the same permanent-death consequence.

This directly contradicts this phase's stated guarantee (D-28, the class-level doc comment, and
every test in `ReplicationReconnectTests`/`ReplicationDisconnectedReplicaTests`) that a faulted
replica connection is retried forever with "no terminal permanently-down state."

**Fix:** Add `ProtocolException` to the fault-classification catch chain so a malformed/oversized
frame is treated the same as any other connection fault (retry after `ReconnectDelay`), e.g.:

```csharp
catch (ObjectDisposedException)
{
    attemptFailed = true;
}
catch (ProtocolException)
{
    // Malformed/oversized frame on this attempt's connection -- treat exactly like any other
    // connection-level fault: this attempt is over, retry after ReconnectDelay.
    attemptFailed = true;
}
```

### CR-02: A Hello request with a nonzero Seq is silently black-holed on a Replica, hanging the caller forever

**File:** `src/DistributedCache/Networking/NodeServer.cs:203-237` (routing condition), `323-364` (`Handle`)

**Issue:**
`HandleConnectionAsync` decides whether to process a request inline-and-discard versus dispatch
it through the normal pipelined-response path using this condition (line 203):

```csharp
if (!_isPrimary && request.Op != Op.Get && request.Seq > 0)
```

The comment at the inline branch justifies discarding `Handle`'s return value with: *"There is
no response to pipeline on this path anyway (`Handle` always returns null for Seq > 0)"*
(line 227: `Handle(request); // Always null here -- nothing to enqueue.`). That assumption is
false for `Op.Hello`: `request.Op != Op.Get` is `true` for `Op.Hello` (Hello is not Get), and if
`request.Seq > 0` happens to be true for a Hello request, this branch's condition is satisfied
and the request is routed into the inline branch. But `Handle` (lines 332-342) answers `Hello`
*before* the role/Seq check that produces `null`, and *always* returns a real, non-null
`CacheResponse` carrying `_store.LastAppliedSeq` — exactly the opposite of "always null."

The inline branch calls `Handle(request)` and discards the result unconditionally. So any
`CacheRequest(Op.Hello, ..., Seq: n, ...)` with `n > 0` sent to a Replica's socket is fully
processed (the response is computed) but the response is never written to the per-connection
`responses` channel and therefore never sent back to the caller. The caller is left awaiting a
reply that will never arrive — a permanent hang on that connection, with no error, no timeout,
and no log line anywhere on the server side.

This is not merely a defensive-programming nitpick: the project explicitly has no connection
identity or authentication (T-03-04, documented elsewhere in this same file's doc comments), so
any raw-socket peer — exactly the kind of peer `ReplicationRedeliveryTests` itself constructs to
exercise other edge cases in this same codebase — can trivially send a Hello with a nonzero Seq
and hang that connection, violating `Handle`'s own documented contract: *"Unlike a replicated
Set/Del, [Hello] always produces a reply rather than null"* (line 340).

**Fix:** Exclude `Op.Hello` from the inline fast-path condition (Hello is never a replicated
write and must always flow through the normal response-channel path), e.g.:

```csharp
if (!_isPrimary && request.Op != Op.Get && request.Op != Op.Hello && request.Seq > 0)
```

Alternatively, make the inline branch Hello-safe by checking `Handle`'s result and enqueueing it
if non-null, rather than assuming `null` unconditionally.

## Warnings

### WR-01: `ConnectAndHandshakeAsync` leaks the `TcpClient`/socket on a failed connect or handshake

**File:** `src/DistributedCache/Networking/ReplicationSender.cs:256-268`

**Issue:** `ConnectAndHandshakeAsync` constructs `var tcpClient = new TcpClient();` and then
awaits `tcpClient.ConnectAsync(...)` and `SendHelloAsync(stream, ct)` before returning a
`Connection` wrapping that client. If either of those awaited calls throws (connection refused,
handshake I/O failure, malformed Hello response per CR-01), the method throws without ever
calling `Close()`/`Dispose()` on the `TcpClient` it just constructed — it is only assigned to the
`tcpClient` local in `RunConnectionLoopAsync` *after* `ConnectAndHandshakeAsync` returns
successfully (line 310: `tcpClient = connection.TcpClient;`), so on a failure path there is no
reference anywhere that closes it.

Under the exact scenario this phase's own tests induce — a replica that stays down for the
duration of a 15-30s test, retried every 250ms (`ReconnectDelay`) — this leaks roughly one
unclosed `TcpClient`/socket handle per failed attempt (tens of leaked sockets per test run, and
unboundedly many over a real long outage, which per D-28 is explicitly expected to last
indefinitely).

**Fix:** Wrap the connect/handshake in a try/catch (or use `await using`) that disposes the
client on failure:

```csharp
private async Task<Connection> ConnectAndHandshakeAsync(CancellationToken ct)
{
    var tcpClient = new TcpClient();
    try
    {
        await tcpClient.ConnectAsync(IPAddress.Loopback, _port, ct).ConfigureAwait(false);
        tcpClient.NoDelay = true;
        var stream = tcpClient.GetStream();

        var reported = await SendHelloAsync(stream, ct).ConfigureAwait(false);
        var cursor = Math.Clamp(reported, 0, _primaryStore.LastAppliedSeq);

        return new Connection(tcpClient, stream, cursor);
    }
    catch
    {
        tcpClient.Close();
        throw;
    }
}
```

### WR-02: Inline replicated-apply path swallows all exceptions with zero logging

**File:** `src/DistributedCache/Networking/NodeServer.cs:220-234`

**Issue:** The inline fast-path for replicated writes catches `Exception` broadly:

```csharp
catch (Exception)
{
    // No caller is waiting on this request (it has no response) --
    // swallow rather than tear down the connection over one bad op, ...
}
```

This is defensible for *not tearing down the connection*, but swallowing with no logging at all
means that if `KeyValueStore.ApplyReplicated` (or `BeforeHandle`) ever throws for any reason —
a real bug, an unexpected null, an out-of-range value — the failure is completely invisible:
no console output, no metric, nothing. Depending on exactly where inside `ApplyReplicated` the
exception originates, this could leave that one op's effect un-applied while
`LastAppliedSeq`/subsequent ops continue to advance normally, producing exactly the kind of
silent, permanent per-key replication gap that CONV-03 is designed to rule out — except this
failure mode would be undetectable by any test or operator, since nothing is ever written to
stdout/stderr.

**Fix:** At minimum, log the swallowed exception so an operator/test can observe it:

```csharp
catch (Exception ex)
{
    Console.Error.WriteLine(
        $"[{DateTime.UtcNow:O}] NodeServer: replicated apply failed for seq {request.Seq}, " +
        $"key '{request.Key}': {ex}");
}
```

### WR-03: `_tcpClient`/`_stream` are plain fields written by the supervisor task and read cross-thread without synchronization

**File:** `src/DistributedCache/Networking/ReplicationSender.cs:101-102, 310-312, 507, 524`

**Issue:** `_tcpClient` and `_stream` are declared as plain fields (lines 101-102) and written
from the supervisor task on every (re)connect (lines 310-312: `_tcpClient = tcpClient; _stream =
connection.Stream;`). They are read from `DisposeAsync` (lines 507, 524), which can run on an
arbitrary caller thread (e.g., the `Program.cs` main-flow thread calling
`await senderToB.DisposeAsync()`).

This is the exact cross-thread-visibility scenario the author explicitly reasoned about for
`_isConnectionFaulted` just a few lines away — its doc comment (lines 180-183) states it is
"Backed by `Interlocked`, not a plain bool, because it is now written by the supervisor task and
read from arbitrary caller threads" — but the same reasoning was not applied to `_tcpClient`/
`_stream`, which have an identical write/read pattern. In practice this is unlikely to surface a
visible bug on x86/x64 (strong memory model, and `Task.Run`/await transitions provide incidental
happens-before edges in most cases), but it is an inconsistent application of the project's own
stated thread-safety discipline, and a more aggressive JIT/CPU or a port to ARM could expose a
stale read during `DisposeAsync`'s socket-close teardown step.

**Fix:** Either document explicitly why this specific pair is safe despite the cross-thread
write/read (e.g., "only ever read during teardown after `_cts.Cancel()` has already been
observed"), or mark the fields `volatile`, or route reads/writes through `Interlocked.Exchange`/
`Volatile.Read` the same way `_isConnectionFaulted` and `_lastSentSeq` already do.

## Info

### IN-01: Repeated `TimeSpan.FromSeconds(2)` teardown-drain magic number, inconsistent with the file's own named-constant convention

**File:** `src/DistributedCache/Networking/ReplicationSender.cs:390, 516`

**Issue:** The bounded teardown-drain timeout `TimeSpan.FromSeconds(2)` is duplicated verbatim in
both `RunConnectionLoopAsync`'s per-attempt cleanup (line 390) and `DisposeAsync` (line 516).
This file otherwise follows a deliberate named-constant convention for exactly this kind of
value (`ChannelCapacity`, `ReconnectDelay`, `ReconnectLogInterval`), explicitly justified in
their doc comments as "so tests and DESIGN.md can both reference it."

**Fix:** Extract a named constant, e.g. `private static readonly TimeSpan TeardownDrainTimeout =
TimeSpan.FromSeconds(2);`, and reference it at both call sites.

---

_Reviewed: 2026-12-14T00:00:00Z_
_Reviewer: Claude (gsd-code-reviewer)_
_Depth: standard_
