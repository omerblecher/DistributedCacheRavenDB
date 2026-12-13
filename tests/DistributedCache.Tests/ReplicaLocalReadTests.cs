using DistributedCache.Networking;
using DistributedCache.Protocol;
using Xunit;

namespace DistributedCache.Tests;

/// <summary>
/// Proves PRIM-02 on a Replica (ROADMAP.md Phase 2 success criterion 3): a `Get` sent directly to
/// a Replica's listener is served from that Replica's own in-memory store, never proxied to the
/// Primary or shared with another Replica. Each fact seeds a key directly on one replica's
/// `Store` (bypassing the network entirely) so the only way the value could come back over a
/// different node's connection is if that node were incorrectly forwarding/sharing state.
/// </summary>
[Collection("NodeCluster")]
[Trait("Category", "Integration")]
public class ReplicaLocalReadTests : IClassFixture<NodeClusterFixture>
{
    private readonly NodeClusterFixture _fixture;

    public ReplicaLocalReadTests(NodeClusterFixture fixture)
    {
        _fixture = fixture;
    }

    [Fact]
    public async Task Get_OnReplicaWithPreSeededStore_ReturnsFromOwnStoreNotProxied()
    {
        // Seed directly on Replica B's own store, bypassing the network. ApplyLocal is used
        // (rather than ApplyReplicated with an explicit seq) because this fixture's ReplicaB.Store
        // is shared across every fact in this class (IClassFixture), and ApplyReplicated's
        // idempotent-apply gate compares against the store's single LastAppliedSeq counter --
        // two facts both seeding with seq=1 would race depending on xUnit's fact execution order,
        // with whichever runs second silently no-op'ing. ApplyLocal self-allocates its own seq
        // and has no such gate, so it is safe to call from multiple facts sharing one store.
        _fixture.ReplicaB.Store.ApplyLocal(Op.Set, "replica-only", "b-value");

        var client = await _fixture.ConnectAsync(NodePorts.ReplicaB);
        var getResponse = await client.GetAsync("replica-only");

        Assert.Equal(ResponseStatus.Ok, getResponse.Status);
        Assert.Equal("b-value", getResponse.Value);

        // The whole point of this test: the key was never written through the Primary, so a
        // value coming back over Replica B's listener is proof the read was served from Replica
        // B's own local store and was not proxied to the Primary (ROADMAP success criterion 3).
        Assert.False(_fixture.Primary.Store.TryGetEntry("replica-only", out _));
    }

    [Fact]
    public async Task Get_OnReplicaCForKeySeededOnlyOnReplicaB_ReturnsNotFound()
    {
        // Seeded only on Replica B, under a key distinct from the other fact's to avoid
        // cross-fact interference. ApplyLocal (see the other fact's comment for why, not
        // ApplyReplicated) self-allocates its seq, so it is safe regardless of fact execution
        // order even though both facts mutate the same shared ReplicaB.Store instance.
        _fixture.ReplicaB.Store.ApplyLocal(Op.Set, "b-only", "b-value-2");

        var client = await _fixture.ConnectAsync(NodePorts.ReplicaC);
        var getResponse = await client.GetAsync("b-only");

        // Two replicas with independent stores returning different answers for the same key is
        // the sharpest available proof that each node reads its own store and nothing is shared
        // or forwarded between replicas.
        Assert.Equal(ResponseStatus.NotFound, getResponse.Status);
        Assert.Null(getResponse.Value);
    }
}
