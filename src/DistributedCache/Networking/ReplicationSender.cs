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
/// replica's persistent outgoing <see cref="TcpClient"/> connection -- plus a supervisor loop
/// (<see cref="RunConnectionLoopAsync"/>) that owns the connect/handshake/run/teardown/retry
/// cycle across the lifetime of this instance.
///
/// <para>
/// This is where D-22 through D-33 land. D-22/D-23 (dial once, the sender task ends for good on
/// a socket error, with no mechanism to recover a faulted connection) are superseded by this
/// phase: D-28 retries a faulted replica forever on a fixed <see cref="ReconnectDelay"/>, with no bounded attempt
/// count and no terminal permanently-down state; D-29 throttles retry-failure logging so a long
/// outage does not spam stdout; D-32 exposes <see cref="ReconnectAttempts"/> so tests and
/// DESIGN.md can describe the retry loop concretely; D-33 makes <see cref="IsConnectionFaulted"/>
/// a live, clearable signal instead of Phase 3's sticky "has ever faulted" meaning. D-24: the
/// channel has a fixed, named capacity (<see cref="ChannelCapacity"/>) with blocking-<c>Wait</c>
/// full-mode backpressure -- unchanged, and rebuilt with identical options on every reconnect
/// attempt (see the <c>_channel</c> field comment for why a stale channel from a previous
/// attempt can never be reused safely). D-25: <c>SingleWriter = true</c> is the compile-time
/// expression of "exactly one producer task per replica" -- the alternative, one task per write,
/// would merely relocate REPL-03's unbounded growth from "channel contents" to "task count."
/// D-26: the producer's cursor is this replica's own independent walk of the shared op log,
/// sharing nothing with any other replica's cursor -- now seeded from the Hello-reported cursor
/// on every (re)connect instead of always <c>0</c>. D-27:
/// <see cref="Lag"/>/<see cref="ChannelCount"/>/<see cref="IsChannelFull"/>/
/// <see cref="IsConnectionFaulted"/> make this replica's state observable without memory
/// profiling or timing, extended (not replaced) by D-32/D-33.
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
    private Task? _supervisorTask;
    private int _port;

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
    /// One attempt's live connection (D-28/CONV-01): the <see cref="TcpClient"/>, its
    /// <see cref="NetworkStream"/>, and the replay cursor the Hello handshake returned for this
    /// attempt. Lets <see cref="StartAsync"/> hand its already-established first connection to
    /// the supervisor loop instead of the loop re-dialling a connection that is already live.
    /// </summary>
    private readonly record struct Connection(TcpClient TcpClient, NetworkStream Stream, long Cursor);

    /// <summary>
    /// Dials this replica's fixed port and starts the supervisor loop that owns the
    /// connect/handshake/run/teardown/retry cycle forever (D-28, superseding D-22). The first
    /// connect (and its Hello handshake) is eager and awaited here -- callers still get "returns
    /// only after the connection is live," now also meaning "after the first Hello handshake
    /// completed" -- so a caller never needs a sleep to know the connection is live. If the
    /// initial connect throws, it propagates unchanged: a Primary that cannot reach a replica at
    /// bootstrap is a bootstrap failure, not a runtime condition this phase retries.
    /// <see cref="ReconnectAttempts"/> stays <c>0</c> until the first real re-dial.
    /// </summary>
    public async Task StartAsync(int port, CancellationToken ct)
    {
        _cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        _port = port;

        var firstConnection = await ConnectAndHandshakeAsync(_cts.Token).ConfigureAwait(false);

        _supervisorTask = Task.Run(() => RunConnectionLoopAsync(firstConnection, _cts.Token));
    }

    /// <summary>
    /// CONV-01's one-shot Hello round-trip: writes an <see cref="Op.Hello"/> request and returns
    /// the answering node's own <c>LastAppliedSeq</c>, carried in D-02's dual-purpose
    /// <c>CacheResponse.Seq</c> field. A <c>null</c> response (clean EOF) means the replica hung
    /// up mid-handshake, so <c>0</c> is the correct conservative answer: a full replay from the
    /// beginning, which <see cref="KeyValueStore.ApplyReplicated"/>'s idempotency gate makes
    /// safe. This is the only read this type ever performs on its outgoing replication socket
    /// (Phase 3's A2 made it write-only) -- a single one-shot round-trip completed before the
    /// sender task starts, which is precisely why the single-writer-per-socket rule is not
    /// violated: there is never a concurrent reader and writer on this stream.
    /// </summary>
    private static async Task<long> SendHelloAsync(Stream stream, CancellationToken ct)
    {
        var hello = new CacheRequest(Op.Hello, Key: "", Value: null, Seq: 0, RequestId: 0);
        await MessageFraming.WriteMessageAsync(stream, hello, ct).ConfigureAwait(false);
        var response = await MessageFraming.ReadMessageAsync<CacheResponse>(stream, ct).ConfigureAwait(false);
        return response?.Seq ?? 0;
    }

    /// <summary>
    /// Connects (or reconnects) to this replica's fixed port and completes the Hello handshake
    /// before returning. The reported cursor is clamped into the range <c>[0,
    /// _primaryStore.LastAppliedSeq]</c> before use. This is a real mitigation (T-04-04), not
    /// defensive noise -- a peer that answered Hello with a seq above the Primary's own
    /// <c>LastAppliedSeq</c> (forged, or a replica fed poisoned traffic per the accepted T-03-04
    /// limitation) would otherwise push the replay cursor past the end of the op log and cause
    /// the Primary to skip replay entirely, producing silent permanent divergence with no error
    /// anywhere. Clamping low (to <c>0</c>) degrades to a full, idempotent replay; clamping high
    /// degrades to "resume from the Primary's own tip" -- both are safe.
    /// </summary>
    private async Task<Connection> ConnectAndHandshakeAsync(CancellationToken ct)
    {
        var tcpClient = new TcpClient();
        await tcpClient.ConnectAsync(IPAddress.Loopback, _port, ct).ConfigureAwait(false);
        tcpClient.NoDelay = true; // Same reasoning as CacheClient.ConnectAsync -- Nagle buffering
                                  // would delay small frames on loopback for no benefit.
        var stream = tcpClient.GetStream();

        var reported = await SendHelloAsync(stream, ct).ConfigureAwait(false);
        var cursor = Math.Clamp(reported, 0, _primaryStore.LastAppliedSeq);

        return new Connection(tcpClient, stream, cursor);
    }

    /// <summary>
    /// The supervisor (D-28/D-29/D-33, CONV-01): owns connect -&gt; handshake -&gt; run -&gt;
    /// teardown -&gt; retry, forever, superseding D-22's dial-once lifecycle and D-23's
    /// exit-permanently sender. <paramref name="first"/> is the already-established connection
    /// <see cref="StartAsync"/> dialled eagerly, so the first iteration never re-dials. Every
    /// attempt after the first increments <see cref="ReconnectAttempts"/> before dialling
    /// (D-32) and rebuilds the channel/producer/sender triple from scratch (see the <c>_channel</c>
    /// field comment for why reuse across attempts is unsafe). A connection-fault exception
    /// (<see cref="IOException"/>/<see cref="SocketException"/>/<see cref="ObjectDisposedException"/>/
    /// <see cref="EndOfStreamException"/>/<see cref="ProtocolException"/>), whether thrown during the connect/handshake or
    /// surfaced from a failed producer/sender task, means "this attempt is over, retry after
    /// <see cref="ReconnectDelay"/>" -- never "give up." <see cref="OperationCanceledException"/>
    /// means normal teardown and returns immediately, without scheduling a retry.
    /// </summary>
    private async Task RunConnectionLoopAsync(Connection? first, CancellationToken ct)
    {
        var current = first;

        while (!ct.IsCancellationRequested)
        {
            TcpClient? tcpClient = null;
            Channel<ReplicatedOp>? channel = null;
            Task? producerTask = null;
            Task? senderTask = null;
            CancellationTokenSource? attemptCts = null;
            var attemptFailed = false;

            try
            {
                Connection connection;
                if (current is { } existing)
                {
                    connection = existing;
                }
                else
                {
                    Interlocked.Increment(ref _reconnectAttempts); // D-32: counts re-dials only.
                    connection = await ConnectAndHandshakeAsync(ct).ConfigureAwait(false);
                }

                tcpClient = connection.TcpClient;
                _tcpClient = tcpClient; // Published so DisposeAsync's close-the-socket step still
                _stream = connection.Stream; // reaches the current socket.

                channel = CreateChannel();
                _channel = channel;

                // D-33: clear the fault signal and, only on a genuine transition out of a
                // faulted state, log the reconnect with the replica name and replay cursor.
                var wasFaulted = Interlocked.Exchange(ref _isConnectionFaulted, 0) != 0;
                if (wasFaulted)
                {
                    Console.WriteLine(
                        $"[{DateTime.UtcNow:O}] ReplicationSender({_replicaName}): reconnected, " +
                        $"resuming replay from seq {connection.Cursor}.");
                }

                attemptCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                producerTask = Task.Run(() => RunProducerAsync(connection.Cursor, channel, attemptCts.Token));
                senderTask = Task.Run(() => RunSenderAsync(connection.Stream, channel, attemptCts.Token));

                // Task.WhenAny alone never throws -- re-awaiting the completed task is what lets
                // a fault surface here instead of being silently swallowed.
                var finished = await Task.WhenAny(producerTask, senderTask).ConfigureAwait(false);
                await finished.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                return; // Normal teardown -- not a fault, do not retry.
            }
            catch (Exception ex) when (ex is EndOfStreamException or IOException or SocketException or ObjectDisposedException)
            {
                // Plain connection faults -- this attempt is over, retry.
                attemptFailed = true;
            }
            catch (ProtocolException)
            {
                // MessageFraming raises this for a corrupt/out-of-range length prefix, an
                // undeserializable JSON payload, or an outgoing payload over
                // MessageFraming.MaxFrameBytes. The reachable call sites in this type are
                // SendHelloAsync's ReadMessageAsync<CacheResponse> on the handshake read
                // (ConnectAndHandshakeAsync) and RunSenderAsync's WriteMessageAsync on the
                // replicated write. ProtocolException derives directly from Exception, not from
                // IOException, so it would otherwise escape every clause above -- CR-01. Treated
                // exactly like any other connection-level fault: this attempt is over, retry
                // after ReconnectDelay, never "give up."
                //
                // Accepted consequence (deliberate, not an oversight): an op that is
                // *permanently* unsendable -- a value whose serialized CacheRequest frame exceeds
                // MaxFrameBytes -- will now be retried indefinitely at the ReconnectDelay cadence
                // rather than skipped, because this type has no per-op dead-letter or skip
                // mechanism, and adding one would be a design change well past D-28's scope. The
                // alternative -- letting the supervisor die -- is strictly worse, since it takes
                // down replication for every *other* op too.
                attemptFailed = true;
            }
            finally
            {
                await TeardownAttemptAsync(attemptFailed, tcpClient, channel, producerTask, senderTask, attemptCts).ConfigureAwait(false);
                current = null;
            }

            try
            {
                await Task.Delay(ReconnectDelay, ct).ConfigureAwait(false); // D-28: fixed delay, no backoff.
            }
            catch (OperationCanceledException)
            {
                return;
            }
        }
    }

    /// <summary>
    /// Per-attempt teardown (D-29): records the fault flag and throttled log, cancels this
    /// attempt's token, completes its channel, closes its socket to unblock an in-flight write,
    /// bounded-drains the producer/sender tasks so a test's parked <see cref="BeforeSend"/> gate
    /// cannot wedge the supervisor forever, and disposes the attempt's <see cref="CancellationTokenSource"/>.
    /// Order is load-bearing -- cancel -&gt; complete -&gt; close -&gt; drain -&gt; dispose -- closing the
    /// socket before draining is what unblocks the sender.
    /// </summary>
    private async Task TeardownAttemptAsync(
        bool attemptFailed,
        TcpClient? tcpClient,
        Channel<ReplicatedOp>? channel,
        Task? producerTask,
        Task? senderTask,
        CancellationTokenSource? attemptCts)
    {
        if (attemptFailed)
        {
            Interlocked.Exchange(ref _isConnectionFaulted, 1);

            // D-29: throttled -- only the first failure of an outage and then every
            // ReconnectLogInterval-th attempt, so a long outage does not spam stdout.
            var attempt = Interlocked.Read(ref _reconnectAttempts);
            if (attempt > 0 && attempt % ReconnectLogInterval == 1)
            {
                Console.WriteLine(
                    $"[{DateTime.UtcNow:O}] ReplicationSender({_replicaName}): " +
                    $"reconnect attempt {attempt} failed, retrying in {ReconnectDelay}.");
            }
        }

        attemptCts?.Cancel();
        channel?.Writer.TryComplete();
        tcpClient?.Close(); // Closure, not token cancellation, unblocks an in-flight write
                            // (dotnet/runtime#107209).

        try
        {
            var tasks = new List<Task>();
            if (producerTask is not null) tasks.Add(producerTask);
            if (senderTask is not null) tasks.Add(senderTask);

            if (tasks.Count > 0)
            {
                // Bounded, not lazy: a sender parked inside a test's never-completing
                // BeforeSend gate must not wedge the supervisor forever.
                await Task.WhenAny(Task.WhenAll(tasks), Task.Delay(TimeSpan.FromSeconds(2))).ConfigureAwait(false);
            }
        }
        catch (Exception)
        {
            // Best-effort teardown -- swallow any exception from the drained tasks here.
        }

        attemptCts?.Dispose();
    }

    /// <summary>
    /// The only call site in this type that ever experiences the channel's blocking-<c>Wait</c>
    /// full mode (D-25) -- this single dedicated task per replica is the entire mitigation for
    /// REPL-03's unbounded-growth threat. Do not spawn a task per op here: that would relocate
    /// the same unbounded growth from "channel contents" to "task count," one permanently-blocked
    /// task plus its captured op accumulating per write issued against a stuck replica.
    ///
    /// <para>
    /// Normal per-attempt teardown (<see cref="OperationCanceledException"/>/
    /// <see cref="ChannelClosedException"/>) is swallowed here and reached on every retry now,
    /// not only at process shutdown (D-28). Anything else propagates out of this task so the
    /// supervisor loop (<see cref="RunConnectionLoopAsync"/>) is the single place that decides
    /// "this attempt is over, retry."
    /// </para>
    /// </summary>
    /// <param name="fromSeqExclusive">
    /// The last seq already consumed on this attempt -- the replica's Hello-reported cursor
    /// (<see cref="ConnectAndHandshakeAsync"/>), not always <c>0</c>.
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
            // Normal per-attempt teardown.
        }
        catch (ChannelClosedException)
        {
            // Writer side completed/torn down during per-attempt teardown.
        }
    }

    /// <summary>
    /// The sole writer on this replica's socket for this attempt (D-25/T-03-09) -- exactly one
    /// message-framing write call site exists in this type, inside this task, which is the only
    /// reader of a <c>SingleReader = true</c> channel. A socket error now ends *this attempt*
    /// rather than this sender's life (D-28 supersedes D-23): nothing is swallowed here --
    /// <see cref="IOException"/>/<see cref="ObjectDisposedException"/>/<see cref="SocketException"/>/
    /// <see cref="ProtocolException"/> (reached here via an oversized frame rather than a corrupt
    /// one -- <see cref="MessageFraming.WriteMessageAsync{T}"/> throws when the serialized
    /// payload exceeds <see cref="MessageFraming.MaxFrameBytes"/>)
    /// propagate out of this task so the supervisor loop's own try/catch
    /// (<see cref="RunConnectionLoopAsync"/>) is the single place that decides "this attempt is
    /// over, retry." Only <see cref="OperationCanceledException"/> (normal per-attempt teardown)
    /// is caught here.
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
        catch (OperationCanceledException)
        {
            // Normal per-attempt teardown -- not a fault.
        }
    }

    /// <summary>
    /// Socket-closure-not-cancellation teardown discipline (mirrors <see cref="CacheClient.DisposeAsync"/>
    /// and <see cref="NodeServer.StopAsync"/>): closing the <see cref="TcpClient"/>, not
    /// cancelling the token, is what unblocks an in-flight <see cref="NetworkStream"/> write --
    /// cancelling a <see cref="NetworkStream"/> op via its token is documented to leave the
    /// socket unreliable on .NET 8. The drain below is bounded, not lazy: a sender parked inside
    /// a test's never-completing <see cref="BeforeSend"/> gate would otherwise hang teardown
    /// forever. Safe to call when <see cref="StartAsync"/> was never called. Cancelling
    /// <see cref="_cts"/> is what makes the supervisor's <c>while (!ct.IsCancellationRequested)</c>
    /// exit at its next delay or connect boundary, so a reconnect-in-progress is torn down
    /// cleanly rather than racing teardown.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        _cts?.Cancel();
        _channel.Writer.TryComplete();
        _tcpClient?.Close(); // Closure, not token cancellation, unblocks an in-flight socket write.

        try
        {
            var tasks = new List<Task>();
            if (_supervisorTask is not null) tasks.Add(_supervisorTask);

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
