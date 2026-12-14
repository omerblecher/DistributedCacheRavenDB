using System.Net;
using System.Net.Sockets;
using System.Threading.Channels;
using DistributedCache.Protocol;
using DistributedCache.Storage;

namespace DistributedCache.Networking;

/// <summary>
/// The Primary's per-replica outgoing replication unit: one bounded <see cref="Channel{T}"/>,
/// one producer task that walks the op log's follow loop (see <see cref="KeyValueStore"/>) from
/// this replica's own independent cursor, and one sender task that is the sole writer on this
/// replica's persistent outgoing <see cref="TcpClient"/> connection.
///
/// <para>
/// This is where D-22 through D-27 land. D-22: dial once at <see cref="StartAsync"/>, no
/// reconnect loop -- a dropped connection stays dropped in this phase; Phase 4's Hello
/// handshake (CONV-01) is the real reconnect mechanism and anything built now would be thrown
/// away. D-23: the sender task exits permanently on a socket error and nothing resumes
/// draining. D-24: the channel has a fixed, named capacity (<see cref="ChannelCapacity"/>) with
/// blocking-<c>Wait</c> full-mode backpressure. D-25: <c>SingleWriter = true</c> is
/// the compile-time expression of "exactly one producer task per replica" -- the alternative,
/// one task per write, would merely relocate REPL-03's unbounded growth from "channel contents"
/// to "task count." D-26: the producer's cursor is this replica's own independent walk of the
/// shared op log, sharing nothing with any other replica's cursor. D-27:
/// <see cref="Lag"/>/<see cref="ChannelCount"/>/<see cref="IsChannelFull"/>/
/// <see cref="IsConnectionFaulted"/> make this replica's state observable without memory
/// profiling or timing.
/// </para>
/// <para>
/// Nothing on the Primary's client-facing apply/ack path (<see cref="KeyValueStore.ApplyLocal"/>,
/// <see cref="NodeServer.Handle"/>) ever touches this type, its channel, or its socket -- that
/// decoupling is REPL-02's whole mechanism. The producer task below is the only code path that
/// ever experiences the channel's <c>Wait</c>-blocking, and no client request awaits it.
/// </para>
/// </summary>
public sealed class ReplicationSender : IAsyncDisposable
{
    /// <summary>
    /// Fixed, named per-replica channel capacity (D-24). Named rather than a repeated magic
    /// number so tests and DESIGN.md can both reference it, consistent with this repo's
    /// <see cref="MessageFraming"/> named-constants convention.
    /// </summary>
    public const int ChannelCapacity = 256;

    private readonly KeyValueStore _primaryStore;
    private readonly string _replicaName;

    // FullMode.Wait (D-24) + SingleWriter=true (D-25, exactly one producer task per replica) +
    // SingleReader=true (exactly one sender task drains this replica's socket).
    private readonly Channel<ReplicatedOp> _channel = Channel.CreateBounded<ReplicatedOp>(
        new BoundedChannelOptions(ChannelCapacity)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = true,
            SingleWriter = true
        });

    private CancellationTokenSource? _cts;
    private TcpClient? _tcpClient;
    private NetworkStream? _stream;
    private Task? _producerTask;
    private Task? _senderTask;

    private long _lastSentSeq;
    private int _isConnectionFaulted;

    public ReplicationSender(KeyValueStore primaryStore, string replicaName)
    {
        _primaryStore = primaryStore;
        _replicaName = replicaName;
    }

    public string ReplicaName => _replicaName;

    /// <summary>
    /// Highest seq this replica's sender task has actually written to the socket (D-27). Mirrors
    /// <see cref="KeyValueStore.LastAppliedSeq"/>'s no-plain-field-read discipline -- the 64-bit
    /// read must be atomic and not reordered relative to the write it describes.
    /// </summary>
    public long LastSentSeq => Interlocked.Read(ref _lastSentSeq);

    /// <summary>
    /// How far this replica is behind the Primary's own applied state (D-27) -- the Primary's
    /// highest applied seq minus the highest seq this replica's sender has actually sent.
    /// </summary>
    public long Lag => _primaryStore.LastAppliedSeq - LastSentSeq;

    /// <summary>
    /// Live count of buffered-but-undelivered ops in this replica's channel (D-27). <c>-1</c> is
    /// the sentinel returned if the channel implementation does not support counting --
    /// <see cref="ChannelReader{T}.CanCount"/> must always be checked first. Deliberately reads
    /// the channel's own tracked depth rather than maintaining a parallel hand-rolled counter,
    /// which would drift out of sync under concurrent producer/sender activity.
    /// </summary>
    public int ChannelCount => _channel.Reader.CanCount ? _channel.Reader.Count : -1;

    /// <summary>
    /// Whether this replica's channel is currently at its fixed capacity (D-27/REPL-03).
    /// </summary>
    public bool IsChannelFull => ChannelCount >= ChannelCapacity;

    /// <summary>
    /// Set once the sender task exits on a socket error (D-23) and never cleared -- a faulted
    /// connection stays faulted for the rest of this process's lifetime in this phase; there is
    /// no reconnect loop (D-22) to clear it. Backed by <see cref="Interlocked"/>, not a plain
    /// bool, since it is read from arbitrary caller threads while the sender task may still be
    /// writing it.
    /// </summary>
    public bool IsConnectionFaulted => Interlocked.CompareExchange(ref _isConnectionFaulted, 0, 0) != 0;

    /// <summary>
    /// Test-only deterministic seam (mirrors <see cref="NodeServer.BeforeHandle"/>'s shape and
    /// reasoning): awaited at the top of each sender-loop iteration, after an item has already
    /// been dequeued but before the socket write. Lets a test pause a replica's sender
    /// deterministically on a <see cref="TaskCompletionSource"/> it controls -- CLAUDE.md bans
    /// <c>Task.Delay</c>/<c>Thread.Sleep</c> as test synchronization. Default <c>null</c> --
    /// production/bootstrap paths never set this. Because this hook runs after the item is
    /// already dequeued, a paused sender absorbs <see cref="ChannelCapacity"/> + 1 ops before the
    /// producer task itself parks on the full channel.
    /// </summary>
    public Func<CancellationToken, Task>? BeforeSend { get; set; }

    /// <summary>
    /// Dials this replica's fixed port once (D-22 -- no reconnect/retry loop; a dropped
    /// connection stays dropped in this phase) and starts the producer and sender tasks. Returns
    /// only after the TCP connect completes, so a caller never needs a sleep to know the
    /// connection is live. If the initial connect throws, it propagates -- a Primary that cannot
    /// reach a replica at bootstrap is a bootstrap failure, not a runtime condition this phase
    /// handles.
    /// </summary>
    public async Task StartAsync(int port, CancellationToken ct)
    {
        _cts = CancellationTokenSource.CreateLinkedTokenSource(ct);

        _tcpClient = new TcpClient();
        await _tcpClient.ConnectAsync(IPAddress.Loopback, port, _cts.Token).ConfigureAwait(false);
        _tcpClient.NoDelay = true; // Same reasoning as CacheClient.ConnectAsync -- Nagle buffering
                                   // would delay small frames on loopback for no benefit.
        _stream = _tcpClient.GetStream();

        _producerTask = Task.Run(() => RunProducerAsync(_cts.Token));
        _senderTask = Task.Run(() => RunSenderAsync(_stream, _cts.Token));
    }

    /// <summary>
    /// The only call site in this type that ever experiences the channel's blocking-<c>Wait</c>
    /// full mode (D-25) -- this single dedicated task per replica is the entire mitigation for
    /// REPL-03's unbounded-growth threat. Do not spawn a task per op here: that would relocate
    /// the same unbounded growth from "channel contents" to "task count," one permanently-blocked
    /// task plus its captured op accumulating per write issued against a stuck replica.
    /// </summary>
    private async Task RunProducerAsync(CancellationToken ct)
    {
        try
        {
            await foreach (var op in _primaryStore.FollowFromAsync(0, ct).ConfigureAwait(false))
            {
                await _channel.Writer.WriteAsync(op, ct).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
            // Normal teardown.
        }
        catch (ChannelClosedException)
        {
            // Writer side completed/torn down during teardown.
        }
    }

    /// <summary>
    /// The sole writer on this replica's socket (D-22/T-03-09) -- exactly one message-framing
    /// write call site exists in this type, inside this task, which is the only reader of a
    /// <c>SingleReader = true</c> channel. On any socket
    /// error this task sets <see cref="IsConnectionFaulted"/> and returns permanently (D-23): per
    /// that decision, nothing resumes draining, so the channel fills and the producer task parks
    /// on its own <c>WriteAsync</c> -- "disconnected" and "fully backpressured" become the same
    /// observable state by construction, with no separate detection branch anywhere.
    /// </summary>
    private async Task RunSenderAsync(Stream stream, CancellationToken ct)
    {
        try
        {
            await foreach (var op in _channel.Reader.ReadAllAsync(ct).ConfigureAwait(false))
            {
                if (BeforeSend is not null)
                {
                    await BeforeSend(ct).ConfigureAwait(false);
                }

                // RequestId: 0 -- Phase 3 sends no acks and needs no correlation (A2 /
                // 03-RESEARCH.md Summary point 2); ack-based tracking is REPL-V2-01, deferred.
                var request = new CacheRequest(op.Op, op.Key, op.Value, op.Seq, RequestId: 0);
                await MessageFraming.WriteMessageAsync(stream, request, ct).ConfigureAwait(false);
                Interlocked.Exchange(ref _lastSentSeq, op.Seq);
            }
        }
        catch (IOException)
        {
            Interlocked.Exchange(ref _isConnectionFaulted, 1);
        }
        catch (ObjectDisposedException)
        {
            Interlocked.Exchange(ref _isConnectionFaulted, 1);
        }
        catch (SocketException)
        {
            Interlocked.Exchange(ref _isConnectionFaulted, 1);
        }
        catch (OperationCanceledException)
        {
            // Normal teardown -- not a fault.
        }
    }

    /// <summary>
    /// Socket-closure-not-cancellation teardown discipline (mirrors <see cref="CacheClient.DisposeAsync"/>
    /// and <see cref="NodeServer.StopAsync"/>): closing the <see cref="TcpClient"/>, not
    /// cancelling the token, is what unblocks an in-flight <see cref="NetworkStream"/> write --
    /// cancelling a <see cref="NetworkStream"/> op via its token is documented to leave the
    /// socket unreliable on .NET 8. The drain below is bounded, not lazy: a sender parked inside
    /// a test's never-completing <see cref="BeforeSend"/> gate would otherwise hang teardown
    /// forever. Safe to call when <see cref="StartAsync"/> was never called.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        _cts?.Cancel();
        _channel.Writer.TryComplete();
        _tcpClient?.Close(); // Closure, not token cancellation, unblocks an in-flight socket write.

        try
        {
            var tasks = new List<Task>();
            if (_producerTask is not null) tasks.Add(_producerTask);
            if (_senderTask is not null) tasks.Add(_senderTask);

            if (tasks.Count > 0)
            {
                await Task.WhenAny(Task.WhenAll(tasks), Task.Delay(TimeSpan.FromSeconds(2))).ConfigureAwait(false);
            }
        }
        catch (Exception)
        {
            // Best-effort teardown -- swallow any exception from the drained tasks here.
        }

        _stream?.Dispose();
        _tcpClient?.Dispose();
        _cts?.Dispose();
    }
}
