using DistributedCache.Networking;
using DistributedCache.Protocol;
using Xunit;

namespace DistributedCache.Tests;

/// <summary>
/// Proves D-23: a genuinely disconnected replica is handled by the exact same mechanism as a
/// fully backpressured one, with no disconnect-specific branch anywhere -- the sender task exits
/// permanently on a real socket error and nothing resumes draining, so the channel fills and the
/// producer task parks on its own full channel, which is mechanically indistinguishable from
/// <see cref="ReplicationBackpressureTests"/>'s deliberately-paused-sender facts (ROADMAP Phase 3
/// success criterion 3's "disconnected or fully backpressured" phrasing).
///
/// <para>
/// This fact lives in its own test class rather than as another fact on
/// <see cref="ReplicationBackpressureTests"/> because it permanently stops replica B's listener,
/// and xUnit gives each test class its own <c>IClassFixture</c> instance -- a separate class is
/// what prevents a dead replica from poisoning sibling facts whose execution order xUnit does
/// not guarantee.
/// </para>
///
/// <para>
/// No-sleep contract: this class and its fact must never use
/// <c>Thread.Sleep</c>/<c>Task.Delay</c>. The disconnect itself is real (a stopped listener, not
/// a simulated one), and the condition-wait helper from <see cref="ReplicationBackpressureTests"/>
/// (<see cref="ReplicationTestWaits.UntilAsync"/>) is reused rather than duplicated. A
/// <c>CancellationTokenSource</c> timeout is a deadlock guard only (CLAUDE.md "What NOT to Use").
/// </para>
/// </summary>
[Collection("NodeCluster")]
[Trait("Category", "Integration")]
public class ReplicationDisconnectedReplicaTests : IClassFixture<NodeClusterFixture>
{
    private readonly NodeClusterFixture _fixture;

    public ReplicationDisconnectedReplicaTests(NodeClusterFixture fixture)
    {
        _fixture = fixture;
    }

    [Fact]
    public async Task ReplicaListenerStopped_PrimaryKeepsServingAndHealthyReplicaKeepsConverging()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15)); // Deadlock guard only.

        // A real disconnect, not a simulated one: this closes replica B's listener and its
        // tracked connection sockets, so the Primary's next write on the replication socket fails
        // for real. No deterministic pause hook is set anywhere in this fact -- the whole point
        // is that no gate and no disconnect-specific code path is involved.
        await _fixture.ReplicaB.StopAsync(TimeSpan.FromSeconds(2));

        var client = await _fixture.ConnectAsync(NodePorts.Primary);

        const int writeCount = ReplicationSender.ChannelCapacity + 100; // Named constant only.
        var responses = new List<CacheResponse>();
        var maxObservedChannelCount = 0;

        for (var i = 1; i <= writeCount; i++)
        {
            var response = await client.SetAsync($"down-{i}", $"v-{i}", cts.Token);
            responses.Add(response);
            maxObservedChannelCount = Math.Max(maxObservedChannelCount, _fixture.SenderToB.ChannelCount);
        }

        var lastSeq = responses[^1].Seq;

        // 1. The Primary kept serving -- a dead replica never degrades the Primary's write path
        // (REPL-02's isolation clause, and the groundwork RYW-03 relies on).
        Assert.All(responses, r => Assert.Equal(ResponseStatus.Ok, r.Status));
        for (var i = 1; i < responses.Count; i++)
        {
            Assert.True(responses[i].Seq > responses[i - 1].Seq);
        }

        // 2. The healthy replica kept converging.
        await _fixture.ReplicaC.Store.WaitForAppliedSeqAsync(lastSeq, cts.Token);
        Assert.False(_fixture.SenderToC.IsConnectionFaulted);

        // 3. Local reads still work, on the Primary and on the healthy replica.
        var primaryGet = await client.GetAsync("down-1", cts.Token);
        Assert.Equal(ResponseStatus.Ok, primaryGet.Status);
        Assert.Equal("v-1", primaryGet.Value);

        var replicaCClient = await _fixture.ConnectAsync(NodePorts.ReplicaC);
        var replicaCGet = await replicaCClient.GetAsync("down-1", cts.Token);
        Assert.Equal(ResponseStatus.Ok, replicaCGet.Status);
        Assert.Equal("v-1", replicaCGet.Value);

        // 4. Disconnected and fully-backpressured are the same observable state (D-23). Asserted
        // as a deliberate disjunction rather than requiring IsConnectionFaulted specifically: D-23
        // says there is no disconnect-detection branch, so whether the socket write raised first
        // or the channel filled first is a timing artefact of the OS send buffer, not a
        // behavioural distinction the system makes or that any requirement depends on. Either
        // state satisfies REPL-03's "disconnected or fully backpressured" clause identically.
        await ReplicationTestWaits.UntilAsync(
            () => _fixture.SenderToB.IsConnectionFaulted || _fixture.SenderToB.IsChannelFull, cts.Token);

        // 5. Memory stayed bounded.
        Assert.True(maxObservedChannelCount <= ReplicationSender.ChannelCapacity);

        // 6. Replica B really is stale.
        Assert.True(_fixture.ReplicaB.Store.LastAppliedSeq < lastSeq);

        // No reconnect attempt is made for replica B here, and no convergence is asserted for
        // it: there is no reconnect path in this phase by design (D-22). Phase 4's CONV-01 Hello
        // handshake is where that behavior is added. The absence of a convergence assertion for
        // ReplicaB above is intentional, not an oversight.
    }
}
