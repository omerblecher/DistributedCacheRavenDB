using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using DistributedCache.Protocol;

namespace DistributedCache.Networking;

/// <summary>
/// The test-facing TCP client every phase from here on uses (D-18) -- a <see cref="TcpClient"/>
/// wrapper with a background reader loop that correlates every <see cref="CacheResponse"/> to
/// its in-flight call by <see cref="CacheResponse.RequestId"/> (D-04), never by socket arrival
/// order (D-16): a node's responses can legitimately complete out of order (see
/// <see cref="NodeServer"/>'s fan-in channel), so this is the one mechanism that makes
/// concurrent in-flight calls on a single connection safe (D-19).
/// </summary>
public sealed class CacheClient : IAsyncDisposable
{
    private readonly TcpClient _tcpClient;
    private readonly NetworkStream _stream;
    private readonly ConcurrentDictionary<long, TaskCompletionSource<CacheResponse>> _pending = new();
    private readonly SemaphoreSlim _sendLock = new(1, 1);
    private readonly CancellationTokenSource _readerCts = new();
    private readonly Task _readerTask;
    private long _nextRequestId;

    private CacheClient(TcpClient tcpClient)
    {
        _tcpClient = tcpClient;
        _stream = tcpClient.GetStream();
        _readerTask = Task.Run(() => ReaderLoopAsync(_readerCts.Token));
    }

    /// <summary>
    /// Connects to a node on loopback and starts the background reader loop before returning,
    /// so every subsequent <see cref="SetAsync"/>/<see cref="DelAsync"/>/<see cref="GetAsync"/>
    /// call has somewhere to deliver its response. <see cref="TcpClient.NoDelay"/> is set
    /// because on loopback request/response traffic, Nagle's algorithm's default buffering
    /// would otherwise delay small frames for no benefit.
    /// </summary>
    public static async Task<CacheClient> ConnectAsync(int port, CancellationToken ct = default)
    {
        var tcpClient = new TcpClient();
        await tcpClient.ConnectAsync(IPAddress.Loopback, port, ct).ConfigureAwait(false);
        tcpClient.NoDelay = true;
        return new CacheClient(tcpClient);
    }

    /// <summary>
    /// Sends a <see cref="Op.Set"/> request and awaits its correlated response.
    /// <c>Seq</c> is always <c>0</c> here -- it is this phase's documented forward reference,
    /// not a stub: Phase 5 (RYW-01) makes <see cref="SetAsync"/> record the acked seq into a
    /// <c>LastWrittenSeq</c> field so a later <see cref="GetAsync"/> can pass it as the
    /// read-your-writes token. Not implemented now because this phase's requirements are
    /// PRIM-01/PRIM-02 only.
    /// </summary>
    public Task<CacheResponse> SetAsync(string key, string value, CancellationToken ct = default)
        => SendAsync(Op.Set, key, value, 0, ct);

    /// <summary>
    /// Sends a <see cref="Op.Del"/> request and awaits its correlated response. See
    /// <see cref="SetAsync"/>'s doc for why <c>Seq</c> is <c>0</c> here until Phase 5.
    /// </summary>
    public Task<CacheResponse> DelAsync(string key, CancellationToken ct = default)
        => SendAsync(Op.Del, key, null, 0, ct);

    /// <summary>
    /// Sends a <see cref="Op.Get"/> request and awaits its correlated response. See
    /// <see cref="SetAsync"/>'s doc for why <c>Seq</c> is <c>0</c> here until Phase 5, where it
    /// becomes the read-your-writes token rather than being ignored.
    /// </summary>
    public Task<CacheResponse> GetAsync(string key, CancellationToken ct = default)
        => SendAsync(Op.Get, key, null, 0, ct);

    /// <summary>
    /// Shared send path for all three ops (D-04/D-19). Registers the pending call **before**
    /// writing the request frame -- on loopback the response can land before a post-send
    /// registration would complete, leaving the caller hung forever with nothing in
    /// <see cref="_pending"/> for the reader loop to find (RESEARCH.md Anti-Patterns). The
    /// framing write itself is guarded by <see cref="_sendLock"/> because this client has one
    /// physical <see cref="NetworkStream"/> and potentially many concurrent
    /// <see cref="SendAsync"/> callers; two concurrent writes on one stream would interleave
    /// bytes and corrupt framing (CLAUDE.md "What NOT to Use"). The lock is held only across
    /// the write, never across the awaited response.
    /// </summary>
    private async Task<CacheResponse> SendAsync(Op op, string key, string? value, long seq, CancellationToken ct)
    {
        var requestId = Interlocked.Increment(ref _nextRequestId);

        // RunContinuationsAsynchronously matters: the reader loop completes this TCS, and
        // without the flag an awaiting caller's continuation would run synchronously on the
        // reader-loop thread and could stall the loop behind arbitrary caller code.
        var tcs = new TaskCompletionSource<CacheResponse>(TaskCreationOptions.RunContinuationsAsynchronously);

        _pending[requestId] = tcs;

        try
        {
            var request = new CacheRequest(op, key, value, seq, requestId);

            await _sendLock.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                await MessageFraming.WriteMessageAsync(_stream, request, ct).ConfigureAwait(false);
            }
            finally
            {
                _sendLock.Release();
            }

            return await tcs.Task.WaitAsync(ct).ConfigureAwait(false);
        }
        finally
        {
            _pending.TryRemove(requestId, out _);
        }
    }

    /// <summary>
    /// The sole reader of this connection's <see cref="NetworkStream"/>: loops on
    /// <see cref="MessageFraming.ReadMessageAsync{T}"/>, correlates each response by
    /// <see cref="CacheResponse.RequestId"/>, and completes that call's <see cref="TaskCompletionSource{TResult}"/>.
    /// A response whose <c>RequestId</c> has no registered waiter (already cancelled/timed out)
    /// is dropped silently, never thrown over. On clean EOF or any exception, every entry still
    /// in <see cref="_pending"/> is faulted instead of left hanging -- a dead connection must
    /// fail its pending callers, not hang them.
    /// </summary>
    private async Task ReaderLoopAsync(CancellationToken ct)
    {
        try
        {
            while (true)
            {
                var response = await MessageFraming.ReadMessageAsync<CacheResponse>(_stream, ct).ConfigureAwait(false);
                if (response is null)
                {
                    break; // Clean server close between messages.
                }

                if (_pending.TryRemove(response.RequestId, out var tcs))
                {
                    tcs.TrySetResult(response);
                }
                // else: response for a RequestId nobody is waiting on -- drop it, never throw.
            }

            FaultAllPending(new IOException("Connection closed by the server."));
        }
        catch (Exception ex)
        {
            FaultAllPending(ex);
        }
    }

    private void FaultAllPending(Exception ex)
    {
        foreach (var requestId in _pending.Keys)
        {
            if (_pending.TryRemove(requestId, out var tcs))
            {
                tcs.TrySetException(ex);
            }
        }
    }

    /// <summary>
    /// Closes the connection and fails rather than hangs any still-pending callers. Socket
    /// closure (not token cancellation) is what unblocks the reader loop's in-flight
    /// <see cref="MessageFraming.ReadMessageAsync{T}"/> call -- cancelling a
    /// <see cref="NetworkStream"/> read via its <see cref="CancellationToken"/> is documented to
    /// leave the socket unreliable on .NET 8 (RESEARCH.md Pitfall 2), the same reasoning
    /// <see cref="NodeServer.StopAsync"/> already applies on the server side.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        _readerCts.Cancel();
        _tcpClient.Close(); // Unblocks the pending read via socket closure, not token cancellation.

        try
        {
            await _readerTask.WaitAsync(TimeSpan.FromSeconds(2)).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // Best-effort: swallow timeout/cancellation/socket exceptions during teardown --
            // FaultAllPending inside the reader loop has already unblocked any waiting callers.
        }

        FaultAllPending(new ObjectDisposedException(nameof(CacheClient)));

        _stream.Dispose();
        _tcpClient.Dispose();
        _sendLock.Dispose();
        _readerCts.Dispose();
    }
}
