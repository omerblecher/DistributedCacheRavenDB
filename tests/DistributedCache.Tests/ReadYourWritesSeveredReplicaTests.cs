using DistributedCache.Networking;
using DistributedCache.Protocol;
using Xunit;

namespace DistributedCache.Tests;

/// <summary>
/// Proves RYW-03 (ROADMAP Phase 5 success criterion 4) for D-39's *severed-connection* shape: one
/// replica's accepted replication socket is closed while its listener and
/// <see cref="DistributedCache.Storage.KeyValueStore"/> keep running (D-30/D-31, the exact pattern
/// <see cref="ReplicationReconnectTests"/> already uses for CONV-01/CONV-03). With ReplicaB
/// unreachable, the Primary keeps accepting writes and serving its own read-your-writes reads, the
/// healthy ReplicaC keeps converging and serving read-your-writes correctly, and once ReplicaB's
/// sender reconnects on its own (D-28's retry-forever supervisor, unchanged by this phase),
/// ReplicaB serves read-your-writes correctly again too.
///
/// <para>
/// This class lives on its own, with its own <see cref="NodeClusterFixture"/> instance, for the
/// same reason <see cref="ReplicationReconnectTests"/> and
/// <see cref="ReplicationDisconnectedReplicaTests"/> already state: severing a real socket must
/// not be able to poison a sibling fact whose xUnit execution order is unspecified. It is also
/// deliberately distinct from <see cref="ReadYourWritesStoppedReplicaTests"/>, which exercises the
/// different "nothing is listening" code path (a fully stopped node, not merely a closed socket).
/// </para>
///
/// <para>
/// No-sleep contract: every wait below is either an awaited round-trip,
/// <see cref="DistributedCache.Storage.KeyValueStore.WaitForAppliedSeqAsync"/>, or
/// <see cref="ReplicationTestWaits.UntilAsync"/> on a state predicate -- never a fixed-duration
/// sleep-based wait (CLAUDE.md "What NOT to Use").
/// </para>
/// </summary>
[Collection("NodeCluster")]
[Trait("Category", "Integration")]
public class ReadYourWritesSeveredReplicaTests : IClassFixture<NodeClusterFixture>
{
    private readonly NodeClusterFixture _fixture;

    public ReadYourWritesSeveredReplicaTests(NodeClusterFixture fixture)
    {
        _fixture = fixture;
    }

    [Fact]
    public async Task ReplicaSocketSevered_PrimaryAndHealthyReplicaKeepServingReadYourWrites()
    {
        // 30s rather than the 15s deadlock-guard used by facts with no reconnect cycle: this fact
        // performs several awaited round-trips AND waits for ReplicaB to reconnect on its own.
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        var primaryClient = await _fixture.ConnectAsync(NodePorts.Primary);

        // Establish a nonzero pre-outage cursor on B so the severance below is not vacuous --
        // mirrors ReplicationReconnectTests's own reasoning for why this matters.
        var preSever = await primaryClient.SetAsync("sever-pre", "v0", cts.Token);
        Assert.Equal(ResponseStatus.Ok, preSever.Status);
        await _fixture.ReplicaB.Store.WaitForAppliedSeqAsync(preSever.Seq, cts.Token);

        // Capture and sever, in this order and BEFORE any CacheClient is opened against ReplicaB,
        // so the snapshot contains only the Primary's ReplicationSender socket.
        await ReplicationTestWaits.UntilAsync(
            () => _fixture.ReplicaB.ActiveClientsSnapshot.Count >= 1, cts.Token);
        var tracked = _fixture.ReplicaB.ActiveClientsSnapshot;
        Assert.Single(tracked);

        // D-31's organic trigger -- deliberately not a full node shutdown: D-30 requires B's
        // listener and store to keep running, which is what makes this the "unreachable, not
        // gone" shape of degradation rather than the fully-stopped one
        // ReadYourWritesStoppedReplicaTests covers.
        tracked[0].Close();

        const int severedWriteCount = 5;
        var responses = new List<CacheResponse>();

        for (var i = 1; i <= severedWriteCount; i++)
        {
            var response = await primaryClient.SetAsync($"sever-{i}", $"v-{i}", cts.Token);
            responses.Add(response);
        }

        Assert.All(responses, r => Assert.Equal(ResponseStatus.Ok, r.Status));
        for (var i = 1; i < responses.Count; i++)
        {
            Assert.True(responses[i].Seq > responses[i - 1].Seq);
        }

        var lastSeq = responses[^1].Seq;
        var lastKey = $"sever-{severedWriteCount}";

        // The Primary serves its own read-your-writes throughout, with no manual token carry --
        // primaryClient.LastWrittenSeq is already lastSeq here, so this is RYW-01's automatic
        // path, not the cross-connection one.
        var primaryGet = await primaryClient.GetAsync(lastKey, cts.Token);
        Assert.Equal(ResponseStatus.Ok, primaryGet.Status);
        Assert.Equal($"v-{severedWriteCount}", primaryGet.Value);
        Assert.Equal(lastSeq, primaryGet.Seq);

        // The healthy replica keeps converging and serves read-your-writes.
        await _fixture.ReplicaC.Store.WaitForAppliedSeqAsync(lastSeq, cts.Token);
        var replicaCClient = await _fixture.ConnectAsync(NodePorts.ReplicaC);
        replicaCClient.RecordWrittenSeq(lastSeq);
        var replicaCGet = await replicaCClient.GetAsync(lastKey, cts.Token);
        Assert.Equal(ResponseStatus.Ok, replicaCGet.Status);
        Assert.Equal($"v-{severedWriteCount}", replicaCGet.Value);
        Assert.Equal(lastSeq, replicaCGet.Seq);

        // The severed replica heals itself (D-28's retry-forever supervisor, which this phase
        // relies on but does not change) and then serves read-your-writes too. Convergence itself
        // is already ReplicationReconnectTests's proof -- what is new here is that read-your-writes
        // works again on the healed replica, which is the RYW-03 claim rather than the CONV-01 one.
        await _fixture.ReplicaB.Store.WaitForAppliedSeqAsync(lastSeq, cts.Token);
        var replicaBClient = await _fixture.ConnectAsync(NodePorts.ReplicaB);
        replicaBClient.RecordWrittenSeq(lastSeq);
        var replicaBGet = await replicaBClient.GetAsync(lastKey, cts.Token);
        Assert.Equal(ResponseStatus.Ok, replicaBGet.Status);
        Assert.Equal($"v-{severedWriteCount}", replicaBGet.Value);
        Assert.Equal(lastSeq, replicaBGet.Seq);
    }
}
