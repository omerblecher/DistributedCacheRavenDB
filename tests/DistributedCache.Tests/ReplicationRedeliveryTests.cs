using System.Net;
using System.Net.Sockets;
using DistributedCache.Networking;
using DistributedCache.Protocol;
using Xunit;

namespace DistributedCache.Tests;

/// <summary>
/// Proves CONV-02 (ROADMAP Phase 4 success criterion 2) at the socket level: re-delivering an
/// already-applied seq to a running replica is a no-op for <see cref="Op.Set"/> and
/// <see cref="Op.Del"/> alike, over a real socket, with the replica's value, stamp, watermark,
/// and connection all left intact. This complements -- not duplicates -- the existing unit
/// coverage of the same <c>seq &lt;= LastAppliedSeq</c> gate in <c>KeyValueStoreTests</c>; this
/// fact's distinct contribution is proving the same gate through a running
/// <see cref="NodeServer"/> over a real socket, which the unit facts cannot reach.
///
/// <para>
/// A raw <see cref="TcpClient"/>, not a <see cref="CacheClient"/>, is used to inject the stale
/// frames: no sanctioned <see cref="CacheClient"/> call can ever send a nonzero <c>Seq</c> on a
/// write, and a replicated write deliberately gets no response frame, so a correlating client
/// would simply hang waiting for a reply that will never arrive -- the same reasoning
/// <see cref="NodeServerTests"/> already documents for its own raw-socket facts.
/// </para>
///
/// <para>
/// This fact deliberately injects a forged seq (<c>latestSeq + 1</c>) directly into ReplicaB's
/// store as its deterministic completion signal, which permanently desynchronizes that replica's
/// watermark from the Primary's for the rest of this fixture's life. That is precisely why this
/// fact lives in its own test class with its own <see cref="NodeClusterFixture"/> instance,
/// mirroring <see cref="ReplicationDisconnectedReplicaTests"/>'s stated isolation rationale,
/// since xUnit does not guarantee fact ordering within a class. The ability to inject such a
/// frame at all is the already-documented accepted v1 limitation T-03-04 (no connection identity
/// or authentication anywhere in this project) -- this fact exploits that accepted limitation
/// under test, it does not report it as a new gap.
/// </para>
///
/// <para>
/// No-sleep contract: this fact never uses a fixed-duration sleep-based wait for synchronization.
/// </para>
/// </summary>
[Collection("NodeCluster")]
[Trait("Category", "Integration")]
public class ReplicationRedeliveryTests : IClassFixture<NodeClusterFixture>
{
    private readonly NodeClusterFixture _fixture;

    public ReplicationRedeliveryTests(NodeClusterFixture fixture)
    {
        _fixture = fixture;
    }

    [Fact]
    public async Task RedeliveredAlreadyAppliedSeq_ForSetAndDelAlike_IsNoOpOnTheReplica()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15)); // Deadlock guard only.

        var client = await _fixture.ConnectAsync(NodePorts.Primary);

        var firstResponse = await client.SetAsync("redelivery-k", "v1", cts.Token);
        var firstSeq = firstResponse.Seq;

        var latestResponse = await client.SetAsync("redelivery-k", "v2", cts.Token);
        var latestSeq = latestResponse.Seq;

        Assert.True(latestSeq > firstSeq);

        await _fixture.ReplicaB.Store.WaitForAppliedSeqAsync(latestSeq, cts.Token);
        Assert.True(_fixture.ReplicaB.Store.TryGetEntry("redelivery-k", out var converged));
        Assert.Equal("v2", converged.Value);

        // Raw socket injection -- see class summary for why CacheClient cannot be used here.
        using var injector = new TcpClient();
        await injector.ConnectAsync(IPAddress.Loopback, NodePorts.ReplicaB, cts.Token);
        injector.NoDelay = true;
        var stream = injector.GetStream();

        // Both ops below hit the identical seq <= LastAppliedSeq comparison in
        // KeyValueStore.ApplyReplicated -- there is no per-operation-type dedup branch anywhere,
        // exactly CONV-02's wording and the thing these two frames prove.
        var staleSet = new CacheRequest(Op.Set, "redelivery-k", "stale-v1", firstSeq, 0);
        await MessageFraming.WriteMessageAsync(stream, staleSet, cts.Token);

        var staleDel = new CacheRequest(Op.Del, "redelivery-k", null, firstSeq, 0);
        await MessageFraming.WriteMessageAsync(stream, staleDel, cts.Token);

        // A fresh op one past the replica's current watermark -- the deterministic completion
        // signal. NodeServer applies Seq > 0 frames inline and in order before reading the next
        // frame on that connection (the ordering fix at NodeServer.HandleConnectionAsync), so the
        // marker having landed proves both stale frames above were already fully processed. This
        // replaces the fixed-duration sleep a naive version of this fact would reach for.
        var marker = new CacheRequest(Op.Set, "redelivery-marker", "m", latestSeq + 1, 0);
        await MessageFraming.WriteMessageAsync(stream, marker, cts.Token);

        await _fixture.ReplicaB.Store.WaitForAppliedSeqAsync(latestSeq + 1, cts.Token);

        // The stale frames changed nothing.
        Assert.True(_fixture.ReplicaB.Store.TryGetEntry("redelivery-k", out var entry));
        Assert.Equal("v2", entry.Value); // The stale SET did not overwrite with stale-v1.
        Assert.Equal(latestSeq, entry.Seq); // The stale DEL did not tombstone or restamp it --
        // a null Value here would be a CONV-02 failure specific to DEL, the per-op-type
        // asymmetry the requirement forbids.

        // The watermark advanced by exactly the marker and nothing else.
        Assert.Equal(latestSeq + 1, _fixture.ReplicaB.Store.LastAppliedSeq);

        // The connection was not torn down by the stale frames -- the replica treats an
        // already-applied redelivery as a correct outcome, not an error.
        Assert.True(injector.Connected);
    }
}
