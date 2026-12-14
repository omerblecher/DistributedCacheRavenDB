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

    /// <summary>
    /// Fixed delay between reconnect attempts (D-28). Named rather than a repeated magic
    /// number so tests and DESIGN.md can both reference it, same reasoning as
    /// <see cref="ChannelCapacity"/>. Deliberately a flat fixed delay with no exponential
    /// backoff: for a fixed 3-node loopback topology there is no thundering-herd or
    /// remote-service-abuse problem for backoff to solve, and a flat delay is one fewer
    /// parameter to justify in the follow-up conversation.
    /// </summary>
    public static readonly TimeSpan ReconnectDelay = TimeSpan.FromMilliseconds(250);

    /// <summary>
    /// D-29: a replica that stays down produces one throttled log line per this many
    /// consecutive failed reconnect attempts, instead of one line per attempt at the
    /// <see cref="ReconnectDelay"/> cadence, so a long outage does not spam stdout.
    /// </summary>
    private const int ReconnectLogInterval = 20;

    private readonly KeyValueStore _primaryStore;
    private readonly string _replicaName;

    // FullMode.Wait (D-24) + SingleWriter=true (D-25, exactly one producer task per replica) +
    // SingleReader=true (exactly one sender task drains this replica's socket). Extracted into
    // a helper (rather than inlined once in a field initializer) because Task 2's reconnect
    // supervisor must build a brand-new instance on every attempt -- see the field comment below
    // for why reusing one across attempts is unsafe, not merely "less simple."
    private static Channel<ReplicatedOp> CreateChannel() => Channel.CreateBounded<ReplicatedOp>(
        new BoundedChannelOptions(ChannelCapacity)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = true,
            SingleWriter = true
        });

    // Mutable, and rebuilt via CreateChannel() on every (re)connect attempt -- NOT reused across
    // attempts. This is the single most important correctness argument in this file: a
    // reconnect's replay cursor always comes from the replica's freshly-reported
    // LastAppliedSeq (the Hello handshake, Task 2), so any ops still sitting in a previous
    // attempt's channel are at arbitrary positions relative to the new replay. Draining a stale
    // channel ahead of the new replay would deliver higher seqs before lower ones, and
    // KeyValueStore.ApplyReplicated's `seq <= LastAppliedSeq` idempotency gate would then
    // silently drop the lower ones -- a permanent gap, the one failure mode replication must
    // never have. A fresh channel per attempt makes that unreachable by construction rather
    // than by ordering luck. Initialized here so the field is never null before the first
    // StartAsync call.
    private Channel<ReplicatedOp> _channel = CreateChannel();

    private CancellationTokenSource? _cts;
    private TcpClient? _tcpClient;
    private NetworkStream? _stream;
    private Task? _producerTask;
    private Task? _senderTask;

    private long _lastSentSeq;
    private int _isConnectionFaulted;

    // D-32: counts connect attempts made AFTER the first. The initial eager dial in StartAsync
    // does NOT increment this -- 0 means "dialled once at startup and reused ever since," and
    // any value > 0 means the retry loop genuinely re-dialled. Counts attempts, not successes:
    // a replica that is down for a long time increments this once per ReconnectDelay.
    private long _reconnectAttempts;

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
    ///
    /// <para>
    /// Not monotonic across a reconnect: after a reconnect, replay resumes from the replica's
    /// Hello-reported cursor (Task 2), so this value (and therefore <see cref="Lag"/>) can
    /// legitimately move backwards at the start of a replay before climbing again.
    /// </para>
    /// </summary>
    public long LastSentSeq => Interlocked.Read(ref _lastSentSeq);

    /// <summary>
    /// Number of reconnect attempts made after the initial eager dial in <see cref="StartAsync"/>
    /// (D-32). <c>0</c> means this replica has been connected since startup with no fault; any
    /// value <c>&gt; 0</c> means the retry loop has genuinely re-dialled at least once. Counts
    /// attempts, not successes -- it keeps climbing at the <see cref="ReconnectDelay"/> cadence
    /// for as long as a replica stays down. Backed by <see cref="Interlocked"/> for the same
    /// atomic-64-bit-read reasoning as <see cref="LastSentSeq"/>.
    /// </summary>
    public long ReconnectAttempts => Interlocked.Read(ref _reconnectAttempts);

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
    public int ChannelCount
    {
        get
        {
            // Read the field into a local once so a concurrent reassignment (a new reconnect
            // attempt publishing a fresh channel) cannot null-deref or read two different
            // instances across the CanCount/Count pair below.
            var channel = _channel;
            return channel.Reader.CanCount ? channel.Reader.Count : -1;
        }
    }

    /// <summary>
    /// Whether this replica's channel is currently at its fixed capacity (D-27/REPL-03).
    /// </summary>
    public bool IsChannelFull => ChannelCount >= ChannelCapacity;

    /// <summary>
    /// True while this replica's connection is down or being retried; cleared back to
    /// <c>false</c> once a reconnect has connected and completed its Hello handshake (D-33).
    /// This explicitly supersedes D-23's sticky "has ever faulted" meaning, which existed only
    /// because D-22 deferred the reconnect loop to this phase. Backed by <see cref="Interlocked"/>,
    /// not a plain bool, because it is now written by the supervisor task (Task 2) and read
    /// from arbitrary caller threads.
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

        _producerTask = Task.Run(() => RunProducerAsync(0, _channel, _cts.Token));
        _senderTask = Task.Run(() => RunSenderAsync(_stream, _channel, _cts.Token));
    }

    /// <summary>
    /// The only call site in this type that ever experiences the channel's blocking-<c>Wait</c>
    /// full mode (D-25) -- this single dedicated task per replica is the entire mitigation for
    /// REPL-03's unbounded-growth threat. Do not spawn a task per op here: that would relocate
    /// the same unbounded growth from "channel contents" to "task count," one permanently-blocked
    /// task plus its captured op accumulating per write issued against a stuck replica.
    /// </summary>
    /// <param name="fromSeqExclusive">
    /// The last seq already consumed on this attempt -- the replica's Hello-reported cursor
    /// (Task 2), not always <c>0</c>.
    /// </param>
    /// <param name="channel">
    /// This attempt's channel, passed explicitly rather than read from the <c>_channel</c>
    /// field, so a lingering task from a previous attempt can never write into the current
    /// attempt's channel and violate <c>SingleWriter = true</c>.
    /// </param>
    private async Task RunProducerAsync(long fromSeqExclusive, Channel<ReplicatedOp> channel, CancellationToken ct)
    {
        try
        {
            await foreach (var op in _primaryStore.FollowFromAsync(fromSeqExclusive, ct).ConfigureAwait(false))
            {
                await channel.Writer.WriteAsync(op, ct).ConfigureAwait(false);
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
    private async Task RunSenderAsync(Stream stream, Channel<ReplicatedOp> channel, CancellationToken ct)
    {
        try
        {
            await foreach (var op in channel.Reader.ReadAllAsync(ct).ConfigureAwait(false))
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
