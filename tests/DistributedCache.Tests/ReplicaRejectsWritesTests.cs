using DistributedCache.Networking;
using DistributedCache.Protocol;
using Xunit;

namespace DistributedCache.Tests;

/// <summary>
/// Proves D-13/D-14: a Replica answers a Set/Del request with
/// <see cref="ResponseStatus.NotPrimary"/> (not generic <see cref="ResponseStatus.Error"/> --
/// that distinct enum value is what lets a caller assert "wrong node" specifically, D-14's
/// stated reason for the additive member), applies nothing to its store, and the connection
/// stays open and usable for a following request (D-13) -- a rejection is not a fatal error
/// for the connection.
/// </summary>
[Collection("NodeCluster")]
[Trait("Category", "Integration")]
public class ReplicaRejectsWritesTests : IClassFixture<NodeClusterFixture>
{
    private readonly NodeClusterFixture _fixture;

    public ReplicaRejectsWritesTests(NodeClusterFixture fixture)
    {
        _fixture = fixture;
    }

    [Fact]
    public async Task SetThenGet_OnReplicaOverOneConnection_ReturnsNotPrimaryThenStillServesTheGet()
    {
        var client = await _fixture.ConnectAsync(NodePorts.ReplicaB);

        var setResponse = await client.SetAsync("rejected", "nope");

        Assert.Equal(ResponseStatus.NotPrimary, setResponse.Status);
        Assert.Null(setResponse.Value);
        Assert.False(_fixture.ReplicaB.Store.TryGetEntry("rejected", out _));

        // Pre-seed a different key directly (bypassing the network), then issue a GET on the
        // SAME client instance with no reconnect. That GET succeeding is the D-13 proof: the
        // NotPrimary rejection above did not close or poison the connection.
        _fixture.ReplicaB.Store.ApplyLocal(Op.Set, "still-usable", "yes");
        var getResponse = await client.GetAsync("still-usable");

        Assert.Equal(ResponseStatus.Ok, getResponse.Status);
        Assert.Equal("yes", getResponse.Value);
    }

    [Fact]
    public async Task Del_OnReplica_ReturnsNotPrimary()
    {
        var client = await _fixture.ConnectAsync(NodePorts.ReplicaC);

        // Del is covered separately from Set because the routing branch is shared in NodeServer
        // (`!_isPrimary` rejects both ops identically) -- a regression that special-cased only
        // one op would otherwise pass this plan's Set-only coverage undetected.
        var delResponse = await client.DelAsync("anything");

        Assert.Equal(ResponseStatus.NotPrimary, delResponse.Status);
    }
}
