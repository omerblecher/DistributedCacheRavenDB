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
/// The Primary's two <see cref="ReplicationSender"/>s (<see cref="SenderToB"/>/
/// <see cref="SenderToC"/>) are wired here identically to <see cref="Program"/>'s bootstrap
/// (03-03), so every consuming test class runs against a genuinely replicating cluster -- this
/// is the only place that wiring should live (03-VALIDATION.md's Wave 0 note); duplicating it by
/// hand in each test file would let the tested wiring drift from the shipped wiring.
/// </para>
///
/// <para>
/// No-sleep contract: this fixture exposes only real completion signals --
/// <see cref="NodeServer.Start"/> returns after its listener is bound,
/// <see cref="ConnectAsync"/> returns only after the TCP connect completes, and
/// <see cref="ReplicationSender.StartAsync"/> returns only after its outgoing replication
/// connect completes -- so no consuming test ever needs <c>Task.Delay</c>/<c>Thread.Sleep</c> to
/// "wait for the server to come up" or "wait for replication to connect"
/// (CLAUDE.md's ban on timing-based test synchronization).
/// </para>
/// </summary>
public sealed class NodeClusterFixture : IAsyncLifetime
{
    private readonly List<CacheClient> _clients = new();
    private readonly CancellationTokenSource _cts = new();

    public NodeServer Primary { get; } = new(isPrimary: true, new KeyValueStore(), NodePorts.Primary);

    public NodeServer ReplicaB { get; } = new(isPrimary: false, new KeyValueStore(), NodePorts.ReplicaB);

    public NodeServer ReplicaC { get; } = new(isPrimary: false, new KeyValueStore(), NodePorts.ReplicaC);

    // Only the Primary creates ReplicationSenders (D-22: no replica-initiated connection in this
    // phase) -- both follow the Primary's own store's op log, never a replica's, mirroring
    // Program.cs exactly.
    public ReplicationSender SenderToB { get; }

    public ReplicationSender SenderToC { get; }

    public NodeClusterFixture()
    {
        SenderToB = new ReplicationSender(Primary.Store, "ReplicaB");
        SenderToC = new ReplicationSender(Primary.Store, "ReplicaC");
    }

    public async Task InitializeAsync()
    {
        Primary.Start();
        ReplicaB.Start();
        ReplicaC.Start();

        // Replica listeners must be bound before the Primary dials them.
        await SenderToB.StartAsync(NodePorts.ReplicaB, _cts.Token).ConfigureAwait(false);
        await SenderToC.StartAsync(NodePorts.ReplicaC, _cts.Token).ConfigureAwait(false);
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
    /// Tears down in dependency order: cancel the senders' shared token, dispose both senders
    /// (closing their outgoing sockets), dispose every tracked client (closing connections from
    /// the client side), then stop all three listeners. The senders are outgoing client-side
    /// connections to the replica listeners, so they belong in the same "close client
    /// connections before stopping listeners" bucket as the tracked <see cref="CacheClient"/>s --
    /// if a sender's socket were still open when a replica's <c>StopAsync</c> ran, the fixed port
    /// could linger and the next test class in the <c>NodeCluster</c> collection would hit
    /// <c>AddressInUse</c> (RESEARCH.md Open Question 1).
    /// </summary>
    public async Task DisposeAsync()
    {
        _cts.Cancel();

        await SenderToB.DisposeAsync().ConfigureAwait(false);
        await SenderToC.DisposeAsync().ConfigureAwait(false);

        foreach (var client in _clients)
        {
            await client.DisposeAsync().ConfigureAwait(false);
        }

        await Task.WhenAll(
            Primary.StopAsync(TimeSpan.FromSeconds(2)),
            ReplicaB.StopAsync(TimeSpan.FromSeconds(2)),
            ReplicaC.StopAsync(TimeSpan.FromSeconds(2))).ConfigureAwait(false);

        _cts.Dispose();
    }
}
