using System.Net;
using System.Net.Sockets;
using System.Threading.Channels;
using DistributedCache.Protocol;
using DistributedCache.Storage;

namespace DistributedCache.Networking;

/// <summary>
/// A single node's TCP listener: one accept loop, one <see cref="KeyValueStore"/>, parameterized
/// by role (<see cref="IsPrimary"/>) rather than split into separate Primary/Replica types -- the
/// only behavioral difference in this phase is the one-line <c>Set</c>/<c>Del</c> &#8594;
/// <see cref="ResponseStatus.NotPrimary"/> branch in <see cref="Handle"/>, so duplicating
/// accept/reader/writer plumbing across two types would burn this project's line budget for no
/// benefit (RESEARCH.md Pitfall 4). All three nodes in <see cref="Program"/> are three instances
/// of this one type.
///
/// <para>
/// Per connection: one reader task dispatches every request to its own task immediately (D-15 --
/// never awaited before the next <c>ReadMessageAsync</c>, so requests pipeline), and exactly one
/// writer task per connection drains a fan-in <see cref="Channel{CacheResponse}"/> to write
/// responses back, possibly out of order (D-16). The channel is the only mechanism that makes
/// this safe: a <see cref="NetworkStream"/> tolerates exactly one concurrent writer, and funneling
/// every handler task's response through one channel with one dedicated reader enforces that
/// (CLAUDE.md "What NOT to Use" -- concurrent writes to the same stream corrupt framing).
/// </para>
/// <para>
/// Every *client* request gets exactly one response; a replicated write gets none, by design
/// (REPL-03 / 03-RESEARCH.md Pitfall 4) -- see <see cref="Handle"/>'s <c>null</c>-return
/// contract. The per-connection response channel above is <c>Channel.CreateUnbounded</c>, so it
/// must never receive a message whose reader (the Primary's replication sender, which never
/// reads this socket) will never read it; an unread ack there is unbounded memory growth, not
/// merely wasted bytes.
/// </para>
/// </summary>
public sealed class NodeServer
{
    private readonly TcpListener _listener;
    private readonly KeyValueStore _store;
    private readonly bool _isPrimary;
    private readonly CancellationTokenSource _cts = new();
    private readonly List<TcpClient> _activeClients = new();
    private readonly List<Task> _connectionTasks = new();
    private readonly object _trackingLock = new();
    private Task? _acceptLoopTask;

    public NodeServer(bool isPrimary, KeyValueStore store, int port)
    {
        _isPrimary = isPrimary;
        _store = store;
        Port = port;
        _listener = new TcpListener(IPAddress.Loopback, port);
    }

    public int Port { get; }

    public bool IsPrimary => _isPrimary;

    /// <summary>
    /// Fixed, named bounded-wait timeout for a read-your-writes <see cref="Op.Get"/> (D-37/D-38,
    /// RYW-02) -- <c>static readonly</c>, not <c>const</c>, for the same reason
    /// <see cref="ReplicationSender.ReconnectDelay"/> is: <see cref="TimeSpan"/> has no
    /// <c>const</c> form. 1000 ms implements D-38's "about a second": far above loopback
    /// replication latency, so correct operation never trips it, yet low enough that a test
    /// deliberately proving the timeout path costs the suite roughly one second. Fixed rather
    /// than a per-call parameter because a configurable per-request consistency level is
    /// CACHE-V2-02, deferred to v2 -- mirrors <see cref="ReplicationSender.ChannelCapacity"/>'s
    /// named-constant convention (D-24).
    /// </summary>
    public static readonly TimeSpan ReadYourWritesTimeout = TimeSpan.FromMilliseconds(1000);

    /// <summary>
    /// Exposes this node's own store so tests can pre-seed a Replica directly (proving a Replica
    /// GET reads its own store rather than a Primary-proxied value) and so Phase 3's replication
    /// sender can reach it.
    /// </summary>
    public KeyValueStore Store => _store;

    /// <summary>
    /// Test-only deterministic seam (RESEARCH.md Pitfall 5 / Assumption A1): when set, awaited at
    /// the top of each dispatched request's handler task, before routing. Lets a test gate one
    /// in-flight request on a <see cref="TaskCompletionSource"/> it controls and prove out-of-order
    /// responses without any <c>Task.Delay</c>/<c>Thread.Sleep</c>, which CLAUDE.md bans as test
    /// synchronization. Default <c>null</c> -- production/bootstrap paths never set this.
    /// </summary>
    public Func<CacheRequest, CancellationToken, Task>? BeforeHandle { get; set; }

    /// <summary>
    /// Test-only seam for D-31: a point-in-time snapshot of this node's currently-tracked
    /// accepted connections, so a reconnect test can close exactly one accepted connection (the
    /// Primary's <c>ReplicationSender</c> socket) without calling <see cref="StopAsync"/> --
    /// D-30 requires this node's listener and <see cref="KeyValueStore"/> to keep running so
    /// <c>LastAppliedSeq</c> survives the outage. Mirrors <see cref="StopAsync"/>'s existing
    /// snapshot-under-<c>_trackingLock</c>-then-close precedent, narrowed from "close them all"
    /// to "hand them to the caller and let it pick one." Public, not internal: this assembly has
    /// no <c>InternalsVisibleTo</c> for the test project, and <see cref="BeforeHandle"/> and
    /// <see cref="Store"/> are the existing precedent for public test-only seams on this type.
    /// The list is a point-in-time snapshot and the tracking list is never pruned, so entries for
    /// connections that have already closed can still appear -- a caller that wants "the one
    /// current replication connection" should capture the snapshot before inducing the fault.
    /// </summary>
    public IReadOnlyList<TcpClient> ActiveClientsSnapshot
    {
        get
        {
            lock (_trackingLock)
            {
                return new List<TcpClient>(_activeClients);
            }
        }
    }

    public void Start()
    {
        _listener.Start();
        _acceptLoopTask = Task.Run(() => AcceptLoopAsync(_cts.Token));
    }

    private async Task AcceptLoopAsync(CancellationToken ct)
    {
        try
        {
            while (!ct.IsCancellationRequested)
            {
                TcpClient client;
                try
                {
                    client = await _listener.AcceptTcpClientAsync(ct).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (ObjectDisposedException)
                {
                    break;
                }
                catch (SocketException)
                {
                    break;
                }

                lock (_trackingLock)
                {
                    _activeClients.Add(client);
                }

                var connectionTask = Task.Run(() => HandleConnectionAsync(client, ct), ct);

                lock (_trackingLock)
                {
                    _connectionTasks.Add(connectionTask);
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Normal shutdown.
        }
    }

    private async Task HandleConnectionAsync(TcpClient client, CancellationToken ct)
    {
        using (client)
        {
            var stream = client.GetStream();

            // Fan-in: many request-handler tasks (producers) write responses into this channel;
            // exactly one writer task (below) reads from it and is the only code path that calls
            // WriteMessageAsync on this connection's stream. SingleReader=true because only that
            // one writer task ever reads; SingleWriter=false because every concurrently-dispatched
            // request-handler task is itself a producer (RESEARCH.md Pitfall 3 -- the channel's
            // "writer" and the socket's "writer" are not the same thing).
            var responses = Channel.CreateUnbounded<CacheResponse>(
                new UnboundedChannelOptions { SingleReader = true, SingleWriter = false });

            var writerTask = Task.Run(async () =>
            {
                await foreach (var response in responses.Reader.ReadAllAsync(ct).ConfigureAwait(false))
                {
                    await MessageFraming.WriteMessageAsync(stream, response, ct).ConfigureAwait(false);
                }
            }, ct);

            try
            {
                while (true)
                {
                    CacheRequest? request;
                    try
                    {
                        request = await MessageFraming.ReadMessageAsync<CacheRequest>(stream, ct).ConfigureAwait(false);
                    }
                    catch (EndOfStreamException)
                    {
                        break;
                    }
                    catch (IOException)
                    {
                        break;
                    }
                    catch (ObjectDisposedException)
                    {
                        break;
                    }
                    catch (ProtocolException)
                    {
                        break;
                    }

                    if (request is null)
                    {
                        break; // Clean EOF between messages -- peer closed, not an error.
                    }

                    if (!_isPrimary && request.Op != Op.Get && request.Op != Op.Hello && request.Seq > 0)
                    {
                        // Ordering fix (found during 03-05's backpressure fact, Rule 1 auto-fix):
                        // a replicated write must be applied in the exact order the Primary's
                        // single sender task wrote it to this socket -- KeyValueStore.ApplyReplicated's
                        // idempotency gate is documented as safe "only because the architecture
                        // guarantees exactly one replication consumer applies in seq order per
                        // node." Dispatching it to its own concurrent Task.Run like a pipelined
                        // client request (D-15, below) breaks that guarantee: under a sustained
                        // burst, the ThreadPool can run a later-dequeued op's handler before an
                        // earlier one's, letting LastAppliedSeq race ahead to a higher watermark
                        // before a lower-seq entry has actually published -- observed directly as
                        // a flaky "TryGetEntry returns false for an earlier key even though
                        // LastAppliedSeq already passed its seq" failure. Op.Get and Op.Hello are
                        // both excluded above, so this branch is reached only for a replicated
                        // Set/Del, for which Handle returns null (CR-02 / VERIFICATION gap 1):
                        // Op.Hello must never land here, because unlike a replicated Set/Del,
                        // Handle always produces a real CacheResponse for a Hello (CONV-01) --
                        // this inline branch has no path to deliver a response, so a Hello routed
                        // here would have its reply computed and silently discarded, leaving its
                        // caller waiting forever with no error and no log line. There is no
                        // response to pipeline on this path (Handle returns null for a replicated
                        // Set/Del specifically), so applying inline, synchronously, before reading
                        // the next frame costs nothing and restores the guaranteed per-connection
                        // ordering.
                        try
                        {
                            if (BeforeHandle is not null)
                            {
                                await BeforeHandle(request, ct).ConfigureAwait(false);
                            }

                            // The condition above has already narrowed this path to a replicated
                            // Set/Del (Op.Get and Op.Hello are both excluded), for which Handle
                            // returns null -- nothing to enqueue.
                            Handle(request);
                        }
                        catch (Exception)
                        {
                            // No caller is waiting on this request (it has no response) --
                            // swallow rather than tear down the connection over one bad op,
                            // mirroring the fire-and-forget branch's own exception handling below.
                        }

                        continue;
                    }

                    // D-15: dispatch to its own task and immediately loop back to read the next
                    // frame -- never await the handler here, or pipelining is lost.
                    _ = Task.Run(async () =>
                    {
                        CacheResponse? response;
                        try
                        {
                            if (BeforeHandle is not null)
                            {
                                await BeforeHandle(request, ct).ConfigureAwait(false);
                            }

                            response = await HandleAsync(request, ct).ConfigureAwait(false);
                        }
                        catch (Exception)
                        {
                            // An unexpected exception in a fire-and-forget handler task must not
                            // silently hang the caller awaiting this RequestId (D-16) -- every
                            // request gets exactly one response.
                            response = new CacheResponse(ResponseStatus.Error, null, 0, request.RequestId);
                        }

                        // A null response means Handle intentionally produced no reply (a
                        // replicated apply -- see Handle's doc comment). Skip the enqueue
                        // entirely: this channel is Channel.CreateUnbounded, and nobody will ever
                        // read a reply nobody is waiting for.
                        if (response is not null)
                        {
                            try
                            {
                                await responses.Writer.WriteAsync(response, ct).ConfigureAwait(false);
                            }
                            catch (ChannelClosedException)
                            {
                                // Connection already tearing down -- nothing to deliver to.
                            }
                        }
                    }, ct);
                }
            }
            finally
            {
                responses.Writer.TryComplete();
                try
                {
                    await writerTask.ConfigureAwait(false); // Flush already-queued responses.
                }
                catch (IOException)
                {
                    // Peer gone -- nothing more to do.
                }
                catch (ObjectDisposedException)
                {
                    // Stream already closed -- nothing more to do.
                }
            }
        }
    }

    /// <summary>
    /// Read-your-writes gate (RYW-02): the single awaitable wrapper around <see cref="Handle"/>.
    /// A <see cref="Op.Get"/> carrying a nonzero read token (D-02's dual-purpose <c>Seq</c>
    /// convention) waits, bounded by <see cref="ReadYourWritesTimeout"/>, for this node's
    /// <see cref="KeyValueStore.LastAppliedSeq"/> to reach that token before <see cref="Handle"/>
    /// runs -- so the subsequent synchronous read can never observe state older than the
    /// client's own last-acked write. Every other request (including a <c>Seq == 0</c> Get)
    /// falls straight through to <see cref="Handle"/> with no wait and no allocation -- guarding
    /// on <c>request.Seq &gt; 0</c> here is deliberate even though
    /// <see cref="KeyValueStore.WaitForAppliedSeqAsync"/> would return immediately for
    /// <c>seq == 0</c>, because it makes the "a Seq == 0 Get never waits" invariant explicit in
    /// code rather than implicit in the store's contract.
    ///
    /// <para>
    /// A wait that times out answers <see cref="ResponseStatus.NotCaughtUp"/> (D-40: status,
    /// never a thrown exception) -- the same inline-construction shape <see cref="Handle"/>
    /// already uses for its <see cref="ResponseStatus.NotFound"/>/<see cref="ResponseStatus.NotPrimary"/>
    /// branches. The <c>when (!ct.IsCancellationRequested)</c> exception filter is load-bearing:
    /// a cancellation that came from the connection's own token is teardown, not a
    /// read-your-writes timeout, and must keep propagating unchanged rather than being mapped to
    /// <see cref="ResponseStatus.NotCaughtUp"/>.
    /// </para>
    /// <para>
    /// Called from inside <see cref="HandleConnectionAsync"/>'s already-dispatched per-request
    /// task (D-15), never from the frame-reading loop itself -- so this wait can never block
    /// pipelining or the ordering of the inline replicated-apply fast path, which excludes
    /// <see cref="Op.Get"/> and therefore never reaches this method.
    /// </para>
    /// </summary>
    private async Task<CacheResponse?> HandleAsync(CacheRequest request, CancellationToken ct)
    {
        if (request.Op == Op.Get && request.Seq > 0)
        {
            using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            linkedCts.CancelAfter(ReadYourWritesTimeout);

            try
            {
                await _store.WaitForAppliedSeqAsync(request.Seq, linkedCts.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested)
            {
                return new CacheResponse(ResponseStatus.NotCaughtUp, null, 0, request.RequestId);
            }
        }

        return Handle(request);
    }

    /// <summary>
    /// Op/role routing (RESEARCH.md Pattern 2). Two op-level checks -- <see cref="Op.Get"/>, then
    /// <see cref="Op.Hello"/> -- are both evaluated first, before the role check, and each is
    /// routed straight to its own handling rather than <see cref="KeyValueStore.ApplyLocal"/>/
    /// <c>ApplyReplicated</c>, both of which throw <see cref="ArgumentOutOfRangeException"/> for
    /// non-write ops by design (Phase 1 D-09). Only after both of those branches return does a
    /// Replica get rejected or routed to a replicated apply (D-13/D-14, A1); only after all three
    /// branches return does a Primary's Set/Del reach <see cref="KeyValueStore.ApplyLocal"/>.
    ///
    /// <para>
    /// Its <see cref="Op.Get"/> branch is now reached only after <see cref="HandleAsync"/>'s
    /// bounded read-your-writes wait has either confirmed
    /// <see cref="KeyValueStore.LastAppliedSeq"/> <c>&gt;=</c> <c>request.Seq</c> or the request
    /// has already been answered <see cref="ResponseStatus.NotCaughtUp"/> (RYW-02) -- this method
    /// itself remains synchronous and unaware of the wait. Pipelining (D-15) is unaffected: the
    /// wait happens inside the already-dispatched per-request task, never in the frame-reading
    /// loop, so a slow read-your-writes wait on one request never delays reading the next frame.
    /// </para>
    /// <para>
    /// A <c>null</c> return means "this request intentionally gets no reply." The only producer
    /// of <c>null</c> is a replicated write (<c>Seq &gt; 0</c>, D-02's dual-purpose field) landing
    /// on a Replica connection -- the Primary's replication sender never reads that socket, so
    /// enqueueing an ack there would queue bytes nobody drains (A2 / REPL-03 / 03-RESEARCH.md
    /// Pitfall 4). <see cref="HandleConnectionAsync"/>'s inline fast-path routing condition
    /// excludes both <see cref="Op.Get"/> and <see cref="Op.Hello"/> from the inline-and-discard
    /// path, so every op whose result here is non-null reaches the per-connection response
    /// channel -- this is the invariant that makes "always produces a reply" true end-to-end for
    /// <see cref="Op.Hello"/>, not merely inside this method (CR-02 / VERIFICATION gap 1).
    /// </para>
    /// <para>
    /// Accepted v1 limitation (T-03-04): a caller that hand-crafts a <see cref="CacheRequest"/>
    /// with a nonzero <c>Seq</c> straight to a Replica's port is indistinguishable from the
    /// Primary's own replication traffic, because no connection-identity or authentication
    /// mechanism exists anywhere in this project (explicitly out of scope per
    /// CLAUDE.md/PROJECT.md). This is a stated v1 simplification to be carried into DESIGN.md in
    /// Phase 6 (GUAR-01/DOC-02), not a gap to fix here.
    /// </para>
    /// </summary>
    private CacheResponse? Handle(CacheRequest request)
    {
        if (request.Op == Op.Get)
        {
            return _store.TryGetEntry(request.Key, out var entry)
                ? new CacheResponse(ResponseStatus.Ok, entry.Value, entry.Seq, request.RequestId)
                : new CacheResponse(ResponseStatus.NotFound, null, 0, request.RequestId);
        }

        if (request.Op == Op.Hello)
        {
            // CONV-01: the Primary's ReplicationSender sends this on every (re)connect attempt.
            // Answerable regardless of _isPrimary -- in practice only a Replica ever receives it,
            // since only the Primary dials out (D-20/D-22) -- so this branch must sit ahead of the
            // role check below: a Replica must answer Hello rather than fall into that check and
            // get ResponseStatus.NotPrimary. Hello must also never reach ApplyLocal/ApplyReplicated,
            // both of which throw ArgumentOutOfRangeException for non-write ops. Unlike a
            // replicated Set/Del, this always produces a reply rather than null.
            return new CacheResponse(ResponseStatus.Ok, null, _store.LastAppliedSeq, request.RequestId);
        }

        if (!_isPrimary)
        {
            if (request.Seq > 0)
            {
                // A1: a nonzero Seq on a Replica connection is a replicated write carrying the
                // Primary's already-assigned seq -- apply it and reply with nothing. The bool
                // return (false == "already applied, idempotent no-op", CONV-02) is a correct
                // outcome, not an error, so it is deliberately discarded here.
                _store.ApplyReplicated(request.Op, request.Key, request.Value, request.Seq);
                return null;
            }

            // D-13/D-14: a real client write (Seq == 0) is rejected, connection stays open.
            return new CacheResponse(ResponseStatus.NotPrimary, null, 0, request.RequestId);
        }

        // PRIM-01: apply locally and ack with the assigned seq immediately, regardless of
        // whatever Seq the caller sent -- the Primary always owns its own seq allocation.
        var seq = _store.ApplyLocal(request.Op, request.Key, request.Value);
        return new CacheResponse(ResponseStatus.Ok, request.Value, seq, request.RequestId);
    }

    /// <summary>
    /// Stops accepting new connections and closes tracked sockets so in-flight reads unblock.
    /// Socket closure -- not token cancellation -- is what unblocks a pending
    /// <c>ReadExactlyAsync</c>: cancelling a <see cref="NetworkStream"/> read via its
    /// <see cref="CancellationToken"/> is documented to leave the socket in an unreliable state on
    /// .NET 8 (RESEARCH.md Pitfall 2, <c>dotnet/runtime#107209</c>). This must genuinely release
    /// the port: D-21's fixed-port test strategy would otherwise intermittently fail with
    /// <c>AddressInUse</c> between sequential test classes.
    /// </summary>
    public async Task StopAsync(TimeSpan timeout)
    {
        _cts.Cancel();   // 1. Signal: stop accepting, let handler loops notice where they can.
        _listener.Stop(); // 2. Unblocks the pending AcceptTcpClientAsync cleanly.

        List<TcpClient> clientsSnapshot;
        List<Task> tasksSnapshot;
        lock (_trackingLock)
        {
            clientsSnapshot = new List<TcpClient>(_activeClients);
            tasksSnapshot = new List<Task>(_connectionTasks);
        }

        foreach (var client in clientsSnapshot)
        {
            try
            {
                client.Close(); // 3. Force-unblocks each connection's pending read.
            }
            catch (ObjectDisposedException)
            {
                // Already closed -- fine.
            }
        }

        if (_acceptLoopTask is not null)
        {
            tasksSnapshot.Add(_acceptLoopTask);
        }

        // 4. Best-effort bounded drain -- a take-home, not production; "do something reasonable
        // and move on" per CONTEXT.md's explicit discretion on teardown ordering.
        await Task.WhenAny(Task.WhenAll(tasksSnapshot), Task.Delay(timeout)).ConfigureAwait(false);
    }
}
