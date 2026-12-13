---
phase: 02-node-listeners-primary-writes-local-reads
reviewed: 2026-12-13T00:00:00Z
depth: standard
files_reviewed: 13
files_reviewed_list:
  - src/DistributedCache/Networking/CacheClient.cs
  - src/DistributedCache/Networking/NodePorts.cs
  - src/DistributedCache/Networking/NodeServer.cs
  - src/DistributedCache/Program.cs
  - src/DistributedCache/Protocol/Messages.cs
  - tests/DistributedCache.Tests/LocalReadTests.cs
  - tests/DistributedCache.Tests/NodeClusterCollection.cs
  - tests/DistributedCache.Tests/NodeClusterFixture.cs
  - tests/DistributedCache.Tests/NodeServerTests.cs
  - tests/DistributedCache.Tests/PipeliningTests.cs
  - tests/DistributedCache.Tests/PrimaryWriteTests.cs
  - tests/DistributedCache.Tests/ReplicaLocalReadTests.cs
  - tests/DistributedCache.Tests/ReplicaRejectsWritesTests.cs
findings:
  critical: 0
  warning: 5
  info: 3
  total: 8
status: issues_found
---

# Phase 02: Code Review Report

**Reviewed:** 2026-12-13T00:00:00Z
**Depth:** standard
**Files Reviewed:** 13
**Status:** issues_found

## Summary

Reviewed the Phase 2 networking/protocol surface (`CacheClient`, `NodeServer`, `NodePorts`, `Program`, `Messages`) and its integration test suite. The core request/response correlation, pipelining, and role-based routing logic (D-15/D-16/D-19) is sound and the happy-path tests genuinely exercise the stated guarantees (out-of-order responses, replica rejection, local-read isolation) without timing-based synchronization.

No Critical/security findings — this matches the assignment's explicit no-auth/no-TLS/loopback-only scope, and no injection, secrets, or unsafe-deserialization patterns were found. However, several exception-handling gaps exist around cancellation during shutdown, and one correctness-relevant resource-leak/robustness gap exists on the client connect path and the per-call cancellation path. These are classified as Warnings because none of them are exercised by the current test suite (all current callers use generous timeouts or no cancellation), but they are real latent bugs that a reviewer should not wave through, since this codebase's own documentation holds itself to a high bar on exactly this class of issue (NetworkStream cancellation safety, "every request gets exactly one response").

## Warnings

### WR-01: `CacheClient.ConnectAsync` leaks the socket on connect failure

**File:** `src/DistributedCache/Networking/CacheClient.cs:40-46`
**Issue:** `ConnectAsync` constructs a `TcpClient` (which allocates an underlying `Socket` immediately) and then awaits `tcpClient.ConnectAsync(...)`. If the connect fails or is cancelled (e.g., node not yet listening, port refused, `ct` fires), the exception propagates straight out of the method without disposing `tcpClient`. The partially-constructed socket is never closed and is left for the finalizer.
```csharp
public static async Task<CacheClient> ConnectAsync(int port, CancellationToken ct = default)
{
    var tcpClient = new TcpClient();
    await tcpClient.ConnectAsync(IPAddress.Loopback, port, ct).ConfigureAwait(false); // throws here -> tcpClient leaked
    tcpClient.NoDelay = true;
    return new CacheClient(tcpClient);
}
```
**Fix:**
```csharp
public static async Task<CacheClient> ConnectAsync(int port, CancellationToken ct = default)
{
    var tcpClient = new TcpClient();
    try
    {
        await tcpClient.ConnectAsync(IPAddress.Loopback, port, ct).ConfigureAwait(false);
        tcpClient.NoDelay = true;
        return new CacheClient(tcpClient);
    }
    catch
    {
        tcpClient.Dispose();
        throw;
    }
}
```

### WR-02: Caller-supplied cancellation mid-write can corrupt framing for every in-flight call on the connection

**File:** `src/DistributedCache/Networking/CacheClient.cs:85-116`
**Issue:** `SendAsync` passes the caller's own `ct` into `MessageFraming.WriteMessageAsync(_stream, request, ct)` (line 103) while holding `_sendLock`. `_sendLock` correctly prevents two *concurrent* writers, but it does nothing to protect against a *torn* write: if this particular caller's `ct` is cancelled while `stream.WriteAsync(frame, ct)` is in flight, the underlying `NetworkStream` can have written a partial frame before unwinding with `OperationCanceledException`. Because every `SendAsync` caller on this `CacheClient` shares the single physical `NetworkStream`, a partial write desynchronizes the length-prefix framing for *every other in-flight request on the same connection*, not just the cancelled one — directly undermining D-19 ("the one mechanism that makes concurrent in-flight calls on a single connection safe"). The class already documents this exact NetworkStream-cancellation hazard for the reader path (see `DisposeAsync`'s comment) but does not apply the same reasoning to the writer path.
**Fix:** Do not forward a per-call `ct` into the framing write itself; only use it to bound `tcs.Task.WaitAsync(ct)`. Use a connection-lifetime token (or no token) for the write, and let a cancelled caller simply stop waiting for its response rather than risk tearing the wire write:
```csharp
await _sendLock.WaitAsync(ct).ConfigureAwait(false);
try
{
    await MessageFraming.WriteMessageAsync(_stream, request, CancellationToken.None).ConfigureAwait(false);
}
finally { _sendLock.Release(); }

return await tcs.Task.WaitAsync(ct).ConfigureAwait(false);
```

### WR-03: Response write-back only catches `ChannelClosedException`, but shutdown actually throws `OperationCanceledException`

**File:** `src/DistributedCache/Networking/NodeServer.cs:192-199`
**Issue:** Each dispatched request-handler task writes its response with:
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
The comment's intent is to swallow teardown-related failures, but the `ct` passed to `WriteAsync` is the server's shutdown token (`_cts.Token`, flowed down from `AcceptLoopAsync`/`HandleConnectionAsync`). When `StopAsync` calls `_cts.Cancel()`, a handler task still mid-flight at this `WriteAsync` call gets `OperationCanceledException`, not `ChannelClosedException` (the channel is only marked complete later, in the `finally` block of `HandleConnectionAsync`). `OperationCanceledException` is not caught here, so it escapes the fire-and-forget `Task.Run` during exactly the shutdown scenario the comment describes.
**Fix:**
```csharp
catch (Exception ex) when (ex is ChannelClosedException or OperationCanceledException)
{
    // Connection already tearing down -- nothing to deliver to.
}
```

### WR-04: `OperationCanceledException` from shutdown is not caught in the request-read loop or the writer-flush await, producing a faulted/unobserved connection task

**File:** `src/DistributedCache/Networking/NodeServer.cs:141-163` and `203-218`
**Issue:** The request-read loop's catch list (`EndOfStreamException`, `IOException`, `ObjectDisposedException`, `ProtocolException`) omits `OperationCanceledException`. `StopAsync` cancels `_cts` *before* closing tracked client sockets (step 1 vs. step 3), so there is a real window where a blocked `MessageFraming.ReadMessageAsync<CacheRequest>(stream, ct)` unblocks via token cancellation rather than socket closure, throwing `OperationCanceledException` uncaught by this list. The same gap exists for `await writerTask` in the `finally` block (only `IOException`/`ObjectDisposedException` are caught), since the writer's `responses.Reader.ReadAllAsync(ct)` also observes the same cancelled token. Either path causes the exception to propagate out of `HandleConnectionAsync`, faulting the tracked connection `Task`. `StopAsync` awaits these tasks only via `Task.WhenAny(Task.WhenAll(tasksSnapshot), Task.Delay(timeout))` and never observes the result/exception of the `WhenAll`, so the fault is silently swallowed rather than handled — inconsistent with the file's otherwise careful "every exit path is accounted for" handling.
**Fix:** Add `catch (OperationCanceledException) { break; }` to both catch lists, consistent with the other "normal shutdown" paths already in this file (e.g. `AcceptLoopAsync`'s own `catch (OperationCanceledException) { break; }`).

### WR-05: Request-handler exceptions are swallowed with no diagnostics

**File:** `src/DistributedCache/Networking/NodeServer.cs:172-200`
**Issue:**
```csharp
catch (Exception)
{
    response = new CacheResponse(ResponseStatus.Error, null, 0, request.RequestId);
}
```
Any unexpected server-side bug (null key from a malformed frame — see IN-03 below, a future replication bug in Phase 3+, etc.) is converted to a generic `ResponseStatus.Error` with no logging whatsoever. There is no way to distinguish "client sent something legitimately odd" from "the server has a real defect" from the console/logs. `Program.cs` already uses `Console.WriteLine` for startup banners, so adding a diagnostic line here is consistent with the project's own stated bar for observability (CLAUDE.md: "plain Console.WriteLine/Console.Error.WriteLine with timestamps is defensible").
**Fix:**
```csharp
catch (Exception ex)
{
    Console.Error.WriteLine($"[{DateTimeOffset.UtcNow:O}] Handler error for RequestId={request.RequestId}: {ex}");
    response = new CacheResponse(ResponseStatus.Error, null, 0, request.RequestId);
}
```

## Info

### IN-01: `_activeClients`/`_connectionTasks` grow unboundedly and `_cts` is never disposed

**File:** `src/DistributedCache/Networking/NodeServer.cs:34-36, 97-107, 260-293`
**Issue:** Every accepted connection adds a `TcpClient` and a `Task` to `_activeClients`/`_connectionTasks` (guarded by `_trackingLock`), but nothing ever removes an entry once that connection finishes — the lists accumulate references to closed/disposed `TcpClient`s and completed `Task`s for the lifetime of the server. Separately, the `CancellationTokenSource _cts` field is created in the constructor but never disposed anywhere in the class, including in `StopAsync`.
**Fix:** Prune completed entries (e.g., have `HandleConnectionAsync`'s outer `finally` remove itself from both lists under `_trackingLock`), and dispose `_cts` at the end of `StopAsync` once no further cancellation is needed.

### IN-02: `CacheClient.DisposeAsync` cancels the reader token before closing the socket, contradicting its own documented rationale

**File:** `src/DistributedCache/Networking/CacheClient.cs:173-194`
**Issue:** `DisposeAsync` calls `_readerCts.Cancel()` and then `_tcpClient.Close()`. The method's own XML doc, and the parallel logic in `NodeServer.StopAsync`, state that socket closure — not token cancellation — is what should unblock a pending `NetworkStream` read, because cancelling the token on an in-flight read is documented to leave the socket "unreliable" on .NET 8. `_readerCts.Token` is exactly the token passed into the blocked `ReadMessageAsync` call in `ReaderLoopAsync`, so calling `Cancel()` here invokes the very mechanism the class says it avoids, immediately before (not instead of) the safe `Close()` call.
**Fix:** Drop the `_readerCts.Cancel()` call (or stop passing `_readerCts.Token` into `ReadMessageAsync` at all) and rely solely on `_tcpClient.Close()` to unblock the reader loop, matching `NodeServer.StopAsync`'s approach exactly.

### IN-03: `CacheRequest.Key` is non-nullable by type but not validated at the deserialization boundary

**File:** `src/DistributedCache/Protocol/Messages.cs:60`; consumed at `src/DistributedCache/Networking/NodeServer.cs:234-248`
**Issue:** `CacheRequest(Op Op, string Key, string? Value, long Seq, long RequestId)` declares `Key` as non-nullable, but `System.Text.Json` deserialization does not enforce nullable-reference-type constraints by default — a crafted/corrupt frame with `"Key": null` deserializes successfully into a `CacheRequest` with `Key == null`. That then flows into `KeyValueStore.TryGetEntry`/`ApplyLocal`, which calls `ConcurrentDictionary<string, CacheEntry>.TryGetValue`/`AddOrUpdate` with a `null` key, throwing `ArgumentNullException`. This is currently caught by the generic handler `catch (Exception)` (see WR-05) and surfaces only as an opaque `ResponseStatus.Error`, not a clear protocol-level rejection.
**Fix:** Either enable `JsonSerializerOptions.RespectNullableAnnotations` (requires a recent STJ version) or add an explicit null-check on `request.Key` in `NodeServer.Handle` that returns a clear `ResponseStatus.Error` (or a new status) rather than relying on the exception path.

---

_Reviewed: 2026-12-13T00:00:00Z_
_Reviewer: Claude (gsd-code-reviewer)_
_Depth: standard_
