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
    private long _lastWrittenSeq;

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
    /// This client's read-your-writes token (D-34): the highest seq this <see cref="CacheClient"/>
    /// has ever been acked for by <see cref="SetAsync"/>/<see cref="DelAsync"/>/
    /// <see cref="RecordWrittenSeq"/>, attached automatically to every <see cref="GetAsync"/>
    /// frame. Uses <see cref="Interlocked.Read"/> rather than a plain field read for the same
    /// atomic-64-bit-read reasoning as <see cref="DistributedCache.Storage.KeyValueStore.LastAppliedSeq"/> and
    /// <see cref="ReplicationSender.LastSentSeq"/>: the value can be written from the reader
    /// loop's completion of a pending <see cref="SetAsync"/>/<see cref="DelAsync"/> call while
    /// read concurrently from another caller's in-flight <see cref="GetAsync"/>.
    /// </summary>
    public long LastWrittenSeq => Interlocked.Read(ref _lastWrittenSeq);

    /// <summary>
    /// Forward-only ratchet (D-34): advances <see cref="LastWrittenSeq"/> to <c>seq</c> only if
    /// <c>seq</c> is higher than the current value -- a late-arriving ack for an earlier write
    /// must never lower the token. Copies the compare-exchange-to-max loop shape from
    /// <c>DistributedCache.Storage.KeyValueStore.Apply</c>'s <c>LastAppliedSeq</c>-advance loop.
    ///
    /// <para>
    /// Public, not private: a <see cref="CacheClient"/> is one TCP connection to one node, so a
    /// logical client session that writes to the Primary and then reads from a Replica spans two
    /// <see cref="CacheClient"/> instances. This method is how such a session carries its token
    /// from the connection that was acked to the connection it reads from -- the caller passes
    /// the write connection's <see cref="LastWrittenSeq"/> (or the raw acked <c>Seq</c>) into the
    /// read connection's <see cref="RecordWrittenSeq"/> before calling <see cref="GetAsync"/> on
    /// it. The single-connection case needs no such call: <see cref="SetAsync"/>/
    /// <see cref="DelAsync"/> record their own acks automatically. A per-connection token rather
    /// than a shared session object is a deliberate v1 simplification, to be stated in DESIGN.md
    /// in Phase 6 (GUAR-01).
    /// </para>
    /// </summary>
    public void RecordWrittenSeq(long seq)
    {
        long current;
        do
        {
            current = Interlocked.Read(ref _lastWrittenSeq);
            if (seq <= current)
            {
                break;
            }
        } while (Interlocked.CompareExchange(ref _lastWrittenSeq, seq, current) != current);
    }

    /// <summary>
    /// Sends a <see cref="Op.Set"/> request, awaits its correlated response, and records the
    /// acked <c>Seq</c> into <see cref="LastWrittenSeq"/> (RYW-01/D-34). Always passes <c>0</c>
    /// as its own seq argument to <see cref="SendAsync"/> -- a client write request never
    /// carries a read token; the Primary assigns the seq and returns it in the ack.
    /// <see cref="RecordWrittenSeq"/> is called unconditionally on the returned response: every
    /// non-<see cref="ResponseStatus.Ok"/> outcome in this protocol carries <c>Seq == 0</c>,
    /// which the ratchet treats as a no-op, so no <c>Status</c> branch is needed here.
    /// </summary>
    public async Task<CacheResponse> SetAsync(string key, string value, CancellationToken ct = default)
    {
        var response = await SendAsync(Op.Set, key, value, 0, ct).ConfigureAwait(false);
        RecordWrittenSeq(response.Seq);
        return response;
    }

    /// <summary>
    /// Sends a <see cref="Op.Del"/> request and awaits its correlated response. See
    /// <see cref="SetAsync"/>'s doc for the seq/recording discipline -- DEL is a write for
    /// read-your-writes purposes, exactly like SET (D-35): a client that deletes a key and
    /// immediately <see cref="GetAsync"/>s it must see its own tombstone, not a stale
    /// pre-delete value it happened to still be caught up on.
    /// </summary>
    public async Task<CacheResponse> DelAsync(string key, CancellationToken ct = default)
    {
        var response = await SendAsync(Op.Del, key, null, 0, ct).ConfigureAwait(false);
        RecordWrittenSeq(response.Seq);
        return response;
    }

    /// <summary>
    /// Sends a <see cref="Op.Get"/> request and awaits its correlated response, automatically
    /// attaching this client's tracked <see cref="LastWrittenSeq"/> as the read-your-writes token
    /// (RYW-01/D-36) -- the caller never passes a seq explicitly. The serving node's
    /// <c>NodeServer</c> bounds how long it will wait for its own applied state to catch up to
    /// this token before answering (RYW-02).
    /// </summary>
    public Task<CacheResponse> GetAsync(string key, CancellationToken ct = default)
        => SendAsync(Op.Get, key, null, LastWrittenSeq, ct);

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
