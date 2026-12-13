using System.Net;
using System.Net.Sockets;
using DistributedCache.Networking;
using DistributedCache.Protocol;
using DistributedCache.Storage;
using Xunit;

namespace DistributedCache.Tests;

/// <summary>
/// Raw-socket proof that the Primary listener acks a SET with the sequence number its own store
/// assigned (PRIM-01). Deliberately uses a raw <see cref="TcpClient"/> rather than a
/// <c>CacheClient</c> (which does not exist yet) -- this isolates the server from any future
/// client bug, and it is the one test in this phase that does so. No
/// <c>Task.Delay</c>/<c>Thread.Sleep</c> anywhere -- all synchronization is the awaited framing
/// calls themselves; <see cref="CancellationTokenSource"/> timeouts here are only deadlock
/// guards, not the primary synchronization mechanism.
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
}
