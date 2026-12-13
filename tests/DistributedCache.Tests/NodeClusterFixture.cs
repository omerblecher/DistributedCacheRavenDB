using DistributedCache.Networking;
using DistributedCache.Storage;
using Xunit;

namespace DistributedCache.Tests;

/// <summary>
/// Per-test-class lifecycle for the full 3-node cluster, used via
/// <c>IClassFixture&lt;NodeClusterFixture&gt;</c> combined with <c>[Collection("NodeCluster")]</c>
/// on each consuming test class -- deliberately **not** a collection fixture. Each test class
/// gets a fresh cluster with empty stores (so sequence numbers start from a known state within
/// that class), while the <c>NodeCluster</c> collection's <c>DisableParallelization</c> (D-21)
/// guarantees two test classes never hold the fixed ports
/// (<see cref="NodePorts.Primary"/>/<see cref="NodePorts.ReplicaB"/>/<see cref="NodePorts.ReplicaC"/>)
/// at the same time.
///
/// <para>
/// No-sleep contract: this fixture exposes only real completion signals --
/// <see cref="NodeServer.Start"/> returns after its listener is bound, and
/// <see cref="ConnectAsync"/> returns only after the TCP connect completes -- so no consuming
/// test ever needs <c>Task.Delay</c>/<c>Thread.Sleep</c> to "wait for the server to come up"
/// (CLAUDE.md's ban on timing-based test synchronization).
/// </para>
/// </summary>
public sealed class NodeClusterFixture : IAsyncLifetime
{
    private readonly List<CacheClient> _clients = new();

    public NodeServer Primary { get; } = new(isPrimary: true, new KeyValueStore(), NodePorts.Primary);

    public NodeServer ReplicaB { get; } = new(isPrimary: false, new KeyValueStore(), NodePorts.ReplicaB);

    public NodeServer ReplicaC { get; } = new(isPrimary: false, new KeyValueStore(), NodePorts.ReplicaC);

    public Task InitializeAsync()
    {
        Primary.Start();
        ReplicaB.Start();
        ReplicaC.Start();
        return Task.CompletedTask;
    }

    /// <summary>
    /// Connects a <see cref="CacheClient"/> to the given fixed port and tracks it so
    /// <see cref="DisposeAsync"/> closes every client a test opened through this fixture --
    /// tests should not have to remember to dispose clients individually.
    /// </summary>
    public async Task<CacheClient> ConnectAsync(int port)
    {
        var client = await CacheClient.ConnectAsync(port).ConfigureAwait(false);
        _clients.Add(client);
        return client;
    }

    /// <summary>
    /// Disposes every tracked client first (closing connections from the client side), then
    /// stops all three nodes. Ordering matters: stopping listeners while clients are still
    /// connected is harmless but noisier, and the ports must actually be released before the
    /// next test class in the <c>NodeCluster</c> collection binds them -- otherwise sequential
    /// test classes intermittently fail with <c>AddressInUse</c> (RESEARCH.md Open Question 1).
    /// </summary>
    public async Task DisposeAsync()
    {
        foreach (var client in _clients)
        {
            await client.DisposeAsync().ConfigureAwait(false);
        }

        await Task.WhenAll(
            Primary.StopAsync(TimeSpan.FromSeconds(2)),
            ReplicaB.StopAsync(TimeSpan.FromSeconds(2)),
            ReplicaC.StopAsync(TimeSpan.FromSeconds(2))).ConfigureAwait(false);
    }
}
