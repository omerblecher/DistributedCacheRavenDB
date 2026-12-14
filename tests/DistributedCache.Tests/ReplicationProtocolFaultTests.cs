using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using DistributedCache.Networking;
using DistributedCache.Protocol;
using DistributedCache.Storage;
using Xunit;

namespace DistributedCache.Tests;

/// <summary>
/// Regresses VERIFICATION gap 2 / review finding CR-01: a malformed Hello response on a
/// reconnect attempt must not permanently kill <see cref="ReplicationSender"/>'s retry-forever
/// supervisor (D-28, CONV-01/CONV-03's lifeline). A real <see cref="NodeServer"/> can never
/// answer Hello with a malformed frame -- its <c>Handle</c> method only ever produces a
/// well-formed <see cref="CacheResponse"/> -- so proving this fact requires a fake replica
/// listener that deliberately hand-writes a corrupt frame onto the wire. That fake replica is
/// the minimum new test harness this fact requires; no existing <see cref="NodeServer"/>-based
/// fixture can reach this path.
///
/// <para>
/// The fake replica binds an ephemeral port (<see cref="IPAddress.Loopback"/>, port <c>0</c>)
/// rather than one of the project's fixed per-node ports: those (D-21) belong to the
/// <see cref="NodeClusterFixture"/>-based test classes, and binding one here would collide with
/// a real replica listener. <c>[Collection("NodeCluster")]</c> is still applied so this
/// socket-heavy fact stays serialized with the rest of them, even though this class does not use
/// <see cref="NodeClusterFixture"/> itself.
/// </para>
///
/// <para>
/// No-sleep contract: every wait below is either an awaited round-trip or
/// <see cref="ReplicationTestWaits.UntilAsync"/> on a state predicate -- never a fixed-duration
/// sleep-based wait (CLAUDE.md "What NOT to Use"). <c>Task.Yield()</c> inside a predicate-driven
/// loop is the sanctioned substitute, the same mechanism <see cref="ReplicationTestWaits"/>
/// itself already uses.
/// </para>
/// </summary>
[Collection("NodeCluster")]
[Trait("Category", "Integration")]
public class ReplicationProtocolFaultTests
{
    [Fact]
    public async Task MalformedHelloResponseOnReconnect_DoesNotKillTheRetryForeverSupervisor()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30)); // Deadlock guard only.

        var fake = new FakeFaultingReplica();
        var fakePort = fake.Start();

        var store = new KeyValueStore();
        var sender = new ReplicationSender(store, "FakeReplica");

        try
        {
            // Seed one op before StartAsync so the producer has something to write the instant
            // the first attempt comes up.
            store.ApplyLocal(Op.Set, "pre-fault", "v0");

            await sender.StartAsync(fakePort, cts.Token);

            // Connection 1 handshakes successfully, so the eager first connect does not throw.
            // The eager dial must not have counted as a re-dial, which is what makes every later
            // assertion about re-dialling meaningful.
            Assert.Equal(0, sender.ReconnectAttempts);

            // Drive the first fault: connection 1 replies to Hello then closes immediately, so
            // the Primary's next replicated write eventually surfaces an ordinary IOException and
            // drives the sender into its first genuine re-dial (connection 2). A loop rather than
            // a single write because a closed loopback peer can still absorb a write or two before
            // the error surfaces on the wire -- the same wire behavior
            // ReplicationReconnectTests's class summary already documents.
            var i = 0;
            while (sender.ReconnectAttempts < 1)
            {
                cts.Token.ThrowIfCancellationRequested();
                i++;
                store.ApplyLocal(Op.Set, $"fault-driver-{i}", "v");
                await Task.Yield();
            }

            // The core assertion: connection 2 is the one that receives the malformed frame; a
            // third accepted connection can only exist if the supervisor survived it. With CR-01
            // unfixed, this wait never completes and the fact fails on the deadlock guard above --
            // that is the intended red-state behavior for this fact.
            await ReplicationTestWaits.UntilAsync(
                () => fake.AcceptedConnections >= 3, cts.Token);
            Assert.True(
                fake.AcceptedConnections >= 3,
                "Supervisor did not survive the malformed Hello frame on reconnect -- CR-01 " +
                "regression (ProtocolException escaped RunConnectionLoopAsync's catch chain and " +
                "permanently killed _supervisorTask).");

            // Attempt 1 is the re-dial that hit the malformed frame; attempt 2 is the one after it.
            await ReplicationTestWaits.UntilAsync(
                () => sender.ReconnectAttempts >= 2, cts.Token);

            // Prove real recovery, not just liveness: an op applied after the malformed frame must
            // actually reach the fake replica over the new (third) connection.
            var recoverySeq = store.ApplyLocal(Op.Set, "post-recovery", "v1");
            await ReplicationTestWaits.UntilAsync(
                () => fake.HighestSeqReceived >= recoverySeq, cts.Token);

            // D-33: cleared again after a successful handshake.
            Assert.False(sender.IsConnectionFaulted);
        }
        finally
        {
            // Senders before listeners -- same dependency order NodeClusterFixture.DisposeAsync
            // uses and for the same reason.
            await sender.DisposeAsync();
            fake.Stop();
        }
    }

    /// <summary>
    /// Purpose-built fake replica listener (deliberately not a real <see cref="NodeServer"/>)
    /// whose accept loop behaves differently per accepted connection, indexed 1-based via
    /// <see cref="Interlocked.Increment(ref int)"/> on <see cref="AcceptedConnections"/> itself:
    /// connection 1 handshakes well, then closes (induces the first ordinary
    /// <see cref="IOException"/> fault on the Primary's next write); connection 2 handshakes,
    /// then writes a deliberately malformed frame -- a bare 4-byte big-endian <see cref="int"/>
    /// length prefix of <c>0</c> and nothing else -- which fails
    /// <see cref="MessageFraming.ReadMessageAsync{T}"/>'s <c>length &lt;= 0 || length &gt;
    /// MaxFrameBytes</c> guard and raises <see cref="ProtocolException"/> inside the Primary's
    /// <c>SendHelloAsync</c>; connection 3 and later handshake well and then keep reading
    /// <see cref="CacheRequest"/> frames, recording the highest <c>Seq</c> observed into
    /// <see cref="HighestSeqReceived"/> as the recovery evidence that replication genuinely
    /// resumed, not merely that a counter moved.
    /// </summary>
    private sealed class FakeFaultingReplica
    {
        private readonly CancellationTokenSource _cts = new();
        private readonly List<TcpClient> _acceptedClients = new();
        private readonly object _clientsLock = new();
        private TcpListener? _listener;
        private int _acceptedConnections;
        private long _highestSeqReceived;

        /// <summary>
        /// 1-based count of accepted connections, incremented atomically as each connection is
        /// accepted -- also the per-connection index that decides this fake's per-connection
        /// behavior (see class summary).
        /// </summary>
        public int AcceptedConnections => Volatile.Read(ref _acceptedConnections);

        /// <summary>
        /// Highest <see cref="CacheRequest.Seq"/> observed on any connection 3-and-later -- the
        /// recovery evidence that ops reaching this fake prove replication genuinely resumed.
        /// </summary>
        public long HighestSeqReceived => Interlocked.Read(ref _highestSeqReceived);

        public int Start()
        {
            _listener = new TcpListener(IPAddress.Loopback, 0);
            _listener.Start();
            var port = ((IPEndPoint)_listener.LocalEndpoint).Port;

            _ = RunAcceptLoopAsync(_cts.Token);

            return port;
        }

        public void Stop()
        {
            _cts.Cancel();
            _listener?.Stop();

            lock (_clientsLock)
            {
                foreach (var client in _acceptedClients)
                {
                    try { client.Close(); } catch (ObjectDisposedException) { }
                }
            }
        }

        private async Task RunAcceptLoopAsync(CancellationToken ct)
        {
            try
            {
                while (!ct.IsCancellationRequested)
                {
                    var client = await _listener!.AcceptTcpClientAsync(ct).ConfigureAwait(false);
                    lock (_clientsLock)
                    {
                        _acceptedClients.Add(client);
                    }

                    var index = Interlocked.Increment(ref _acceptedConnections);
                    _ = HandleConnectionAsync(client, index, ct);
                }
            }
            catch (IOException) { }
            catch (ObjectDisposedException) { }
            catch (SocketException) { }
            catch (OperationCanceledException) { }
        }

        private async Task HandleConnectionAsync(TcpClient client, int index, CancellationToken ct)
        {
            try
            {
                client.NoDelay = true;
                var stream = client.GetStream();

                if (index == 1)
                {
                    var hello = await MessageFraming.ReadMessageAsync<CacheRequest>(stream, ct).ConfigureAwait(false);
                    if (hello is null) return;

                    await MessageFraming.WriteMessageAsync(
                        stream, new CacheResponse(ResponseStatus.Ok, null, 0, hello.RequestId), ct)
                        .ConfigureAwait(false);
                    client.Close();
                }
                else if (index == 2)
                {
                    var hello = await MessageFraming.ReadMessageAsync<CacheRequest>(stream, ct).ConfigureAwait(false);
                    if (hello is null) return;

                    // Deliberately malformed frame: a bare 4-byte big-endian Int32 length prefix
                    // of 0 and nothing else. A length of 0 fails
                    // MessageFraming.ReadMessageAsync's `length <= 0 || length > MaxFrameBytes`
                    // guard, so the Primary's SendHelloAsync raises ProtocolException -- the
                    // entire point of this fact.
                    var malformed = new byte[4];
                    BinaryPrimitives.WriteInt32BigEndian(malformed, 0);
                    await stream.WriteAsync(malformed, ct).ConfigureAwait(false);
                    client.Close();
                }
                else
                {
                    var hello = await MessageFraming.ReadMessageAsync<CacheRequest>(stream, ct).ConfigureAwait(false);
                    if (hello is null) return;

                    await MessageFraming.WriteMessageAsync(
                        stream, new CacheResponse(ResponseStatus.Ok, null, 0, hello.RequestId), ct)
                        .ConfigureAwait(false);

                    while (true)
                    {
                        var request = await MessageFraming.ReadMessageAsync<CacheRequest>(stream, ct).ConfigureAwait(false);
                        if (request is null) return;

                        long current, updated;
                        do
                        {
                            current = Interlocked.Read(ref _highestSeqReceived);
                            updated = Math.Max(current, request.Seq);
                        } while (Interlocked.CompareExchange(ref _highestSeqReceived, updated, current) != current);
                    }
                }
            }
            catch (EndOfStreamException) { }
            catch (IOException) { }
            catch (ObjectDisposedException) { }
            catch (SocketException) { }
            catch (ProtocolException) { }
            catch (OperationCanceledException) { }
        }
    }
}
