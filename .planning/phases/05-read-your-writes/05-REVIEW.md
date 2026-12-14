---
phase: 05-read-your-writes
reviewed: 2026-12-14T00:00:00Z
depth: standard
files_reviewed: 7
files_reviewed_list:
  - src/DistributedCache/Networking/CacheClient.cs
  - src/DistributedCache/Networking/NodeServer.cs
  - src/DistributedCache/Storage/KeyValueStore.cs
  - src/DistributedCache/Protocol/Messages.cs
  - tests/DistributedCache.Tests/ReadYourWritesTests.cs
  - tests/DistributedCache.Tests/ReadYourWritesSeveredReplicaTests.cs
  - tests/DistributedCache.Tests/ReadYourWritesStoppedReplicaTests.cs
findings:
  critical: 0
  warning: 2
  info: 2
  total: 4
status: issues_found
---

# Phase 5: Code Review Report

**Reviewed:** 2026-12-14T00:00:00Z
**Depth:** standard
**Files Reviewed:** 7
**Status:** issues_found

## Summary

Reviewed the Phase 5 read-your-writes implementation: `CacheClient`'s automatic read-token
tracking (`LastWrittenSeq`/`RecordWrittenSeq`), `NodeServer`'s bounded read-your-writes wait
(`HandleAsync`/`ReadYourWritesTimeout`), the shared `KeyValueStore` apply/wait primitives it
depends on, the wire protocol, and the three test files that exercise RYW-01 through RYW-03
(normal case, severed replica, stopped replica).

The core correctness properties hold up under close tracing: the forward-only seq ratchets
(`CacheClient.RecordWrittenSeq`, `KeyValueStore.Apply`'s `LastAppliedSeq` advance) are correct
compare-exchange loops; the "entry published before `LastAppliedSeq` advances" ordering invariant
that `WaitForAppliedSeqAsync`/`HandleAsync` depend on is honored everywhere it's touched;
the lost-wakeup-guard "check → snapshot signal → re-check → await" pattern is applied consistently
in both `FollowFromAsync` and `WaitForAppliedSeqAsync`; the inline replicated-apply fast path
correctly excludes `Op.Get` and `Op.Hello`, which is the specific invariant Phase 5's wait logic
needs to actually run for replica GETs; and `MessageFraming` (checked as a called dependency, not
itself in scope) already wraps `JsonException` into `ProtocolException`, which `NodeServer`'s read
loop does catch — so malformed frames are handled, not a crash vector.

Two gaps worth fixing were found in connection/response lifecycle handling (both pre-existing
patterns this phase's code paths run through, not strictly new RYW logic, but both are reachable
from the RYW code added in this phase): an unhandled `OperationCanceledException` on the
per-connection response channel write during node shutdown, and a theoretical permanent-hang race
between `CacheClient.DisposeAsync` and a concurrent `SendAsync` call. Two lower-severity
observability/hygiene items round out the findings.

## Warnings

### WR-01: Response channel write during shutdown can throw an unhandled OperationCanceledException

**File:** `src/DistributedCache/Networking/NodeServer.cs:291-299`
**Issue:** Inside the per-request dispatched task, the write to the per-connection response
channel is guarded only against `ChannelClosedException`:

```csharp
try
{
    await responses.Writer.WriteAsync(response, ct).ConfigureAwait(false);
}
catch (ChannelClosedException)
{
    // Connection already tearing down -- nothing to deliver to.
}
```

`ct` here is the same token passed all the way down from `AcceptLoopAsync`/`NodeServer.StopAsync`'s
`_cts`. When `StopAsync` calls `_cts.Cancel()` while a request is mid-flight (e.g. still inside the
read-your-writes wait in `HandleAsync`, which is bounded by up to `ReadYourWritesTimeout` = 1s),
the `OperationCanceledException` from that wait is caught by the outer `catch (Exception)` at line
277 and converted into an `Error` response — but by the time that response reaches the
`WriteAsync(response, ct)` call a few lines later, `ct` is already cancelled. `Channel<T>.Writer.
WriteAsync(T, CancellationToken)` with an already-cancelled token throws `OperationCanceledException`
immediately, which is not caught here. Since this all happens inside a fire-and-forget
`_ = Task.Run(..., ct)` (line 265) that nothing ever awaits or observes, the exception becomes an
unobserved task exception with zero logging — silently dropping the diagnostic trail during
shutdown races.

**Fix:** Catch `OperationCanceledException` alongside `ChannelClosedException` (or check
`ct.IsCancellationRequested` before attempting the write):

```csharp
try
{
    await responses.Writer.WriteAsync(response, ct).ConfigureAwait(false);
}
catch (ChannelClosedException)
{
    // Connection already tearing down -- nothing to deliver to.
}
catch (OperationCanceledException)
{
    // Connection is shutting down concurrently -- nothing to deliver to.
}
```

### WR-02: CacheClient.DisposeAsync races with a concurrent SendAsync, risking a permanent hang

**File:** `src/DistributedCache/Networking/CacheClient.cs:144-175, 213-253`
**Issue:** `SendAsync` registers its `TaskCompletionSource` into `_pending` (line 153) before
sending the frame, and only `ReaderLoopAsync`'s `FaultAllPending` (called once inside the reader
loop on EOF/exception, and once more unconditionally at the end of `DisposeAsync`, line 247) ever
faults entries left in `_pending`. If a caller invokes `SetAsync`/`DelAsync`/`GetAsync` on a
`CacheClient` concurrently with another thread/task calling `DisposeAsync` on the same instance,
there is a window in which `SendAsync` adds its entry to `_pending` *after* both `FaultAllPending`
calls in `DisposeAsync` have already run (the reader loop's socket-close-triggered fault, and the
final unconditional fault at line 247). Nothing will ever complete or fault that entry afterward —
with the default `ct = default` on `SetAsync`/`DelAsync`/`GetAsync`, the caller's `await
tcs.Task.WaitAsync(ct)` hangs forever. This directly contradicts the type's own stated purpose
("the one mechanism that makes concurrent in-flight calls ... safe", doc comment at the top of the
file) — concurrent *use* is documented as safe, but concurrent use-during-dispose is not guarded.
**Fix:** Either document "never call Dispose concurrently with an in-flight send" as an explicit
contract, or close the race by having `SendAsync` check a disposed flag under the same
registration step and fault immediately, e.g.:

```csharp
private int _disposed; // 0 = live, 1 = disposed

// in SendAsync, right after creating tcs:
if (Volatile.Read(ref _disposed) != 0)
{
    tcs.TrySetException(new ObjectDisposedException(nameof(CacheClient)));
}
_pending[requestId] = tcs;
if (Volatile.Read(ref _disposed) != 0)
{
    // Dispose may have already run FaultAllPending before this registration landed.
    tcs.TrySetException(new ObjectDisposedException(nameof(CacheClient)));
}
```

(Set `_disposed = 1` at the top of `DisposeAsync`, before the final `FaultAllPending` call.)

## Info

### IN-01: NodeServer's CancellationTokenSource is never disposed

**File:** `src/DistributedCache/Networking/NodeServer.cs:41, 461-494`
**Issue:** `_cts` is created at field-initialization time and cancelled in `StopAsync`, but never
disposed anywhere in the class. `CacheClient` in the same codebase disposes its own
`_readerCts` explicitly (`CacheClient.cs:252`), so this is an inconsistency with an established
local pattern rather than a novel idea. Impact is minimal in practice (this `CancellationTokenSource`
never allocates a timer or a kernel wait handle), but it is a loose end in `StopAsync`'s otherwise
careful teardown sequence.
**Fix:** Dispose `_cts` at the end of `StopAsync`, after the bounded drain:
```csharp
await Task.WhenAny(Task.WhenAll(tasksSnapshot), Task.Delay(timeout)).ConfigureAwait(false);
_cts.Dispose();
```

### IN-02: Replicated-apply failures on a Replica are swallowed with zero diagnostic output

**File:** `src/DistributedCache/Networking/NodeServer.cs:241-258`
**Issue:** The inline fast path that applies a replicated `Set`/`Del` synchronously (added to
preserve per-connection apply ordering) swallows every exception from `BeforeHandle`/`Handle`
with a bare `catch (Exception) { /* comment only */ }` and no logging whatsoever. Elsewhere in
this codebase (`ReplicationSender.cs`), comparable failure paths do log via `Console.WriteLine`.
A genuine bug in `KeyValueStore.ApplyReplicated` (or a future change that reintroduces one) would
be completely invisible on a Replica — no console output, no thrown exception anywhere, no test
failure unless a test specifically asserts on the resulting store state.
**Fix:** Add a one-line `Console.Error.WriteLine` (consistent with `ReplicationSender`'s existing
logging convention) before the `continue;`, e.g.:
```csharp
catch (Exception ex)
{
    Console.Error.WriteLine($"[NodeServer] Replicated apply failed for seq {request.Seq}: {ex.Message}");
}
```

---

_Reviewed: 2026-12-14T00:00:00Z_
_Reviewer: Claude (gsd-code-reviewer)_
_Depth: standard_
