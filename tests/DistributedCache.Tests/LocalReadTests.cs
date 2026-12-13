using DistributedCache.Networking;
using DistributedCache.Protocol;
using Xunit;

namespace DistributedCache.Tests;

/// <summary>
/// Proves PRIM-02 on the Primary (ROADMAP.md Phase 2 success criterion 2): a `Get` returns the
/// most recently locally-applied value for a key, carrying the seq that write was assigned, and
/// a `Get` for a key nobody ever wrote returns `NotFound` rather than reaching
/// `KeyValueStore.ApplyLocal` (which throws for `Op.Get` by design, RESEARCH.md Pitfall 1).
/// </summary>
[Collection("NodeCluster")]
[Trait("Category", "Integration")]
public class LocalReadTests : IClassFixture<NodeClusterFixture>
{
    private readonly NodeClusterFixture _fixture;

    public LocalReadTests(NodeClusterFixture fixture)
    {
        _fixture = fixture;
    }

    [Fact]
    public async Task Get_OnPrimaryAfterSet_ReturnsLatestLocalValueAndSeq()
    {
        var client = await _fixture.ConnectAsync(NodePorts.Primary);

        await client.SetAsync("gamma", "first");
        var secondSet = await client.SetAsync("gamma", "second");

        var getResponse = await client.GetAsync("gamma");

        // Proves the read reflects the most recent local apply, not the first write, and that
        // the seq returned by GET is the seq the SET that produced this value was assigned --
        // not merely that the value string happens to match.
        Assert.Equal(ResponseStatus.Ok, getResponse.Status);
        Assert.Equal("second", getResponse.Value);
        Assert.Equal(secondSet.Seq, getResponse.Seq);
    }

    [Fact]
    public async Task Get_OnPrimaryForUnwrittenKey_ReturnsNotFound()
    {
        var client = await _fixture.ConnectAsync(NodePorts.Primary);

        // Regression guard for RESEARCH.md Pitfall 1: if Op.Get ever reached ApplyLocal (which
        // throws ArgumentOutOfRangeException for Op.Get), this call would surface as an Error
        // status or hang rather than cleanly returning NotFound.
        var getResponse = await client.GetAsync("never-written-primary");

        Assert.Equal(ResponseStatus.NotFound, getResponse.Status);
        Assert.Null(getResponse.Value);
    }
}
