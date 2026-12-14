using DistributedCache.Networking;
using DistributedCache.Protocol;
using Xunit;

namespace DistributedCache.Tests;

/// <summary>
/// Proves D-23: a genuinely disconnected replica is handled by the exact same mechanism as a
/// fully backpressured one, with no disconnect-specific branch anywhere -- one attempt's sender
/// task ends on a real socket error and the supervisor added in Phase 4 (D-28) retries forever,
/// but because this fact stops ReplicaB's entire listener every retry fails to connect, so
/// nothing resumes draining for the duration of this fact and the channel fills exactly as
/// before, with the producer task parking on its own full channel -- mechanically
/// indistinguishable from <see cref="ReplicationBackpressureTests"/>'s deliberately-paused-sender
/// facts (ROADMAP Phase 3 success criterion 3's "disconnected or fully backpressured" phrasing).
/// This equivalence survived Phase 4's reconnect work rather than being invalidated by it; see
/// <see cref="ReplicationReconnectTests"/> for the fact that proves the successful reconnect path
/// this one does not exercise.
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
        // for real. Stopping the WHOLE listener here is deliberate and is the opposite of
        // ReplicationReconnectTests's D-30/D-31 narrow severance (closing exactly one accepted
        // socket while the listener and store keep running) -- this fact wants a replica that
        // genuinely cannot come back, that one wants a replica that can. No deterministic pause
        // hook is set anywhere in this fact -- the whole point is that no gate and no
        // disconnect-specific code path is involved.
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

        // Reconnect attempts ARE now made for replica B here, continuously at the ReconnectDelay
        // cadence (D-28), and they all fail because the listener is gone -- which is why
        // assertion 6 above (ReplicaB.Store.LastAppliedSeq < lastSeq) still holds and why the
        // absence of a convergence assertion for ReplicaB above remains intentional, not an
        // oversight. See ReplicationReconnectTests for the fact that proves the successful path.
    }
}
