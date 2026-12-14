using System.Net;
using System.Net.Sockets;
using DistributedCache.Networking;
using DistributedCache.Protocol;
using DistributedCache.Storage;
using Xunit;

namespace DistributedCache.Tests;

/// <summary>
/// Raw-socket proof that the Primary listener acks a SET with the sequence number its own store
/// assigned (PRIM-01), and -- since plan 03-02 -- that a Replica connection routes a
/// Primary-assigned (<c>Seq &gt; 0</c>) Set/Del to <c>ApplyReplicated</c> with no response frame
/// (A1/A2), while still rejecting a real client write (<c>Seq == 0</c>) with
/// <see cref="ResponseStatus.NotPrimary"/>, and that the Primary itself still allocates its own
/// seq regardless of what <c>Seq</c> a caller sends. Since plan 04-01, also proves CONV-01's
/// answerer half: a Replica reports its own <c>LastAppliedSeq</c> in a Hello response's
/// <c>Seq</c> field, without being rejected as <see cref="ResponseStatus.NotPrimary"/>. Since
/// the 04-05 gap closure, the class also proves a Hello is answered regardless of the <c>Seq</c>
/// it carries, because <c>HandleConnectionAsync</c> excludes <see cref="Op.Hello"/> from the
/// inline-and-discard replicated-write path.
/// Deliberately uses a raw <see cref="TcpClient"/> rather than a <c>CacheClient</c> -- these are
/// white-box protocol facts that must send a nonzero <c>Seq</c> on a write (or a Hello, which no
/// sanctioned <see cref="CacheClient"/> call can ever send). No <c>Task.Delay</c>/<c>Thread.Sleep</c>
/// anywhere -- all synchronization is the awaited framing calls themselves or
/// <see cref="KeyValueStore.WaitForAppliedSeqAsync"/>; <see cref="CancellationTokenSource"/>
/// timeouts here are only deadlock guards, not the primary synchronization mechanism.
/// </summary>
[Collection("NodeCluster")]
[Trait("Category", "Integration")]
public class NodeServerTests
{
    [Fact]
    public async Task Set_OnPrimaryOverRawSocket_AcksOkWithAssignedSeq()
    {
        var server = new NodeServer(isPrimary: true, new KeyValueStore(), NodePorts.Primary);
        server.Start();

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        try
        {
            using var client = new TcpClient();
            await client.ConnectAsync(IPAddress.Loopback, NodePorts.Primary, cts.Token);
            var stream = client.GetStream();

            var request = new CacheRequest(Op.Set, "alpha", "one", 0, 1);
            await MessageFraming.WriteMessageAsync(stream, request, cts.Token);
            var response = await MessageFraming.ReadMessageAsync<CacheResponse>(stream, cts.Token);

            Assert.NotNull(response);
            Assert.Equal(ResponseStatus.Ok, response!.Status);
            Assert.Equal(1, response.Seq);
            Assert.Equal(1, response.RequestId);

            Assert.True(server.Store.TryGetEntry("alpha", out var entry));
            Assert.Equal("one", entry.Value);
            Assert.Equal(1, entry.Seq);
        }
        finally
        {
            await server.StopAsync(TimeSpan.FromSeconds(2));
        }
    }

    [Fact]
    public async Task Set_WithPrimaryAssignedSeqOnReplicaOverRawSocket_AppliesToReplicaStore()
    {
        var server = new NodeServer(isPrimary: false, new KeyValueStore(), NodePorts.ReplicaB);
        server.Start();

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        try
        {
            using var client = new TcpClient();
            await client.ConnectAsync(IPAddress.Loopback, NodePorts.ReplicaB, cts.Token);
            var stream = client.GetStream();

            var request = new CacheRequest(Op.Set, "repl-key", "repl-value", Seq: 7, RequestId: 100);
            await MessageFraming.WriteMessageAsync(stream, request, cts.Token);

            await server.Store.WaitForAppliedSeqAsync(7, cts.Token);

            Assert.True(server.Store.TryGetEntry("repl-key", out var entry));
            Assert.Equal("repl-value", entry.Value);
            Assert.Equal(7, entry.Seq);
            Assert.Equal(7, server.Store.LastAppliedSeq);
        }
        finally
        {
            await server.StopAsync(TimeSpan.FromSeconds(2));
        }
    }

    [Fact]
    public async Task Set_WithPrimaryAssignedSeqOnReplica_SendsNoResponseFrameAtAll()
    {
        var server = new NodeServer(isPrimary: false, new KeyValueStore(), NodePorts.ReplicaC);
        server.Start();

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        try
        {
            using var client = new TcpClient();
            await client.ConnectAsync(IPAddress.Loopback, NodePorts.ReplicaC, cts.Token);
            var stream = client.GetStream();

            // Replicated write first -- establish it was fully handled by waiting on the store's
            // own applied-seq signal rather than a "nothing arrived" timeout.
            var replicatedRequest = new CacheRequest(Op.Set, "silent", "v", Seq: 9, RequestId: 100);
            await MessageFraming.WriteMessageAsync(stream, replicatedRequest, cts.Token);
            await server.Store.WaitForAppliedSeqAsync(9, cts.Token);

            // A real client write next, on the SAME connection. Exactly one response frame is
            // ever produced by this test: if the replicated write above had wrongly enqueued an
            // ack, THIS read would return that ack (RequestId == 100) instead of the client
            // write's NotPrimary (RequestId == 101) -- D-16's fan-in channel delivers responses
            // out of order, so this single-read assertion holds regardless of delivery order.
            // The per-connection response channel is Channel.CreateUnbounded; an unread ack
            // there is unbounded memory growth, not merely wasted bytes (REPL-03 / Pitfall 4).
            var clientRequest = new CacheRequest(Op.Set, "client-write", "v2", Seq: 0, RequestId: 101);
            await MessageFraming.WriteMessageAsync(stream, clientRequest, cts.Token);
            var response = await MessageFraming.ReadMessageAsync<CacheResponse>(stream, cts.Token);

            Assert.NotNull(response);
            Assert.Equal(101, response!.RequestId);
            Assert.Equal(ResponseStatus.NotPrimary, response.Status);
        }
        finally
        {
            await server.StopAsync(TimeSpan.FromSeconds(2));
        }
    }

    [Fact]
    public async Task Set_WithNonZeroSeqOnPrimaryOverRawSocket_StillAssignsThePrimarysOwnSeq()
    {
        var server = new NodeServer(isPrimary: true, new KeyValueStore(), NodePorts.Primary);
        server.Start();

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        try
        {
            using var client = new TcpClient();
            await client.ConnectAsync(IPAddress.Loopback, NodePorts.Primary, cts.Token);
            var stream = client.GetStream();

            var request = new CacheRequest(Op.Set, "alpha", "one", Seq: 99, RequestId: 1);
            await MessageFraming.WriteMessageAsync(stream, request, cts.Token);
            var response = await MessageFraming.ReadMessageAsync<CacheResponse>(stream, cts.Token);

            Assert.NotNull(response);
            Assert.Equal(ResponseStatus.Ok, response!.Status);
            Assert.Equal(1, response.Seq);

            Assert.True(server.Store.TryGetEntry("alpha", out var entry));
            Assert.Equal(1, entry.Seq);
        }
        finally
        {
            await server.StopAsync(TimeSpan.FromSeconds(2));
        }
    }

    /// <summary>
    /// Proves CONV-01's answerer half over a real socket: a Replica reports its own
    /// <c>LastAppliedSeq</c> in the Hello response's <c>Seq</c> field (D-02's dual-purpose
    /// field), and does so without being rejected as <see cref="ResponseStatus.NotPrimary"/> --
    /// Hello is answered ahead of the role check in <c>Handle</c>. Also proves the D-31 test
    /// seam: <see cref="NodeServer.ActiveClientsSnapshot"/> surfaces the accepted connection.
    /// </summary>
    [Fact]
    public async Task Hello_OnReplicaOverRawSocket_RepliesWithThatNodesLastAppliedSeq()
    {
        var server = new NodeServer(isPrimary: false, new KeyValueStore(), NodePorts.ReplicaB);
        server.Start();

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        try
        {
            server.Store.ApplyReplicated(Op.Set, "seeded", "v", seq: 7);

            using var client = new TcpClient();
            await client.ConnectAsync(IPAddress.Loopback, NodePorts.ReplicaB, cts.Token);
            var stream = client.GetStream();

            var request = new CacheRequest(Op.Hello, "", null, 0, 42);
            await MessageFraming.WriteMessageAsync(stream, request, cts.Token);
            var response = await MessageFraming.ReadMessageAsync<CacheResponse>(stream, cts.Token);

            Assert.NotNull(response);
            Assert.Equal(ResponseStatus.Ok, response!.Status);
            Assert.Equal(7, response.Seq);
            Assert.Equal(42, response.RequestId);

            var activeClients = server.ActiveClientsSnapshot;
            Assert.Single(activeClients);
            Assert.True(activeClients[0].Connected);
        }
        finally
        {
            await server.StopAsync(TimeSpan.FromSeconds(2));
        }
    }

    /// <summary>
    /// Regresses VERIFICATION gap 1 / CR-02: before 04-05's fix, <c>HandleConnectionAsync</c>'s
    /// inline fast-path routing condition matched a <see cref="Op.Hello"/> carrying a nonzero
    /// <c>Seq</c>, computed <c>Handle</c>'s real (non-null) reply, and discarded it -- hanging
    /// this fact's awaited read forever. Any raw-socket peer can send a Hello with a nonzero
    /// <c>Seq</c> under this project's accepted no-authentication limitation (T-03-04); this fact
    /// exploits that accepted limitation under test, it does not report it as a new gap. The
    /// 5-second <see cref="CancellationTokenSource"/> below is a deadlock guard, not
    /// synchronization -- the failure mode being regressed is a hang, so the guard is what makes
    /// the red state observable at all rather than stalling the test run indefinitely.
    /// </summary>
    [Fact]
    public async Task Hello_WithNonzeroSeqOnReplicaOverRawSocket_StillRepliesInsteadOfHanging()
    {
        var server = new NodeServer(isPrimary: false, new KeyValueStore(), NodePorts.ReplicaB);
        server.Start();

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        try
        {
            server.Store.ApplyReplicated(Op.Set, "seeded", "v", seq: 7);

            using var client = new TcpClient();
            await client.ConnectAsync(IPAddress.Loopback, NodePorts.ReplicaB, cts.Token);
            client.NoDelay = true;
            var stream = client.GetStream();

            // Seq: 5 is deliberately below the seeded watermark of 7 -- if the routing
            // regression ever returns, this request would also be silently swallowed by
            // ApplyReplicated's idempotency gate rather than erroring, the exact invisible
            // failure mode this fact exists to prevent.
            var request = new CacheRequest(Op.Hello, "", null, 5, 99);
            await MessageFraming.WriteMessageAsync(stream, request, cts.Token);
            var response = await MessageFraming.ReadMessageAsync<CacheResponse>(stream, cts.Token);

            Assert.NotNull(response);
            Assert.Equal(ResponseStatus.Ok, response!.Status);
            Assert.Equal(7, response.Seq);
            Assert.Equal(99, response.RequestId);

            // The Hello must not have been mistaken for a replicated write.
            Assert.Equal(7, server.Store.LastAppliedSeq);
            Assert.False(server.Store.TryGetEntry("", out _));

            Assert.True(client.Connected);
        }
        finally
        {
            await server.StopAsync(TimeSpan.FromSeconds(2));
        }
    }
}
