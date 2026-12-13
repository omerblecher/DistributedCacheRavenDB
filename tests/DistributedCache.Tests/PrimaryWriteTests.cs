using DistributedCache.Networking;
using DistributedCache.Protocol;
using Xunit;

namespace DistributedCache.Tests;

/// <summary>
/// Proves PRIM-01 end to end over real loopback sockets: the Primary acknowledges a client
/// with the sequence number its own local apply assigned, immediately after local apply --
/// it does not wait for replica acknowledgement, and no replica holds the write when the ack
/// returns (REQUIREMENTS.md PRIM-01).
/// </summary>
[Collection("NodeCluster")]
[Trait("Category", "Integration")]
public class PrimaryWriteTests : IClassFixture<NodeClusterFixture>
{
    private readonly NodeClusterFixture _fixture;

    public PrimaryWriteTests(NodeClusterFixture fixture)
    {
        _fixture = fixture;
    }

    [Fact]
    public async Task SetThenDel_OnPrimary_AckWithConsecutiveAssignedSeqs()
    {
        var client = await _fixture.ConnectAsync(NodePorts.Primary);

        var setResponse = await client.SetAsync("alpha", "one");
        var delResponse = await client.DelAsync("alpha");

        Assert.Equal(ResponseStatus.Ok, setResponse.Status);
        Assert.Equal(ResponseStatus.Ok, delResponse.Status);
        Assert.True(setResponse.Seq > 0);
        Assert.Equal(setResponse.Seq + 1, delResponse.Seq);

        // The actual PRIM-01 proof: the seq handed back to the client is the one the local
        // apply assigned, not a number the response path invented. DEL writes a tombstone
        // (D-11) -- the key is never removed from the store.
        Assert.True(_fixture.Primary.Store.TryGetEntry("alpha", out var entry));
        Assert.Null(entry.Value);
        Assert.Equal(delResponse.Seq, entry.Seq);
    }

    [Fact]
    public async Task Set_OnPrimary_AcksWithoutAnyReplicaInvolvement()
    {
        var client = await _fixture.ConnectAsync(NodePorts.Primary);

        var setResponse = await client.SetAsync("beta", "two");

        Assert.Equal(ResponseStatus.Ok, setResponse.Status);
        Assert.True(setResponse.Seq > 0);
        Assert.Equal(setResponse.Seq, _fixture.Primary.Store.LastAppliedSeq);

        // The "before any replica is contacted" half of PRIM-01 made observable: the ack
        // returns with the write present only on the Primary. Replication arrives in Phase 3
        // -- this assertion will be *replaced* there (replicas will then converge), not
        // deleted silently; it asserts the Phase 2 boundary deliberately.
        Assert.False(_fixture.ReplicaB.Store.TryGetEntry("beta", out _));
        Assert.False(_fixture.ReplicaC.Store.TryGetEntry("beta", out _));
    }
}
