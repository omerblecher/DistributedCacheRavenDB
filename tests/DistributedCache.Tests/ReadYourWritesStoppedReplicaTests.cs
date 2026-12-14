using System.Net.Sockets;
using DistributedCache.Networking;
using DistributedCache.Protocol;
using Xunit;

namespace DistributedCache.Tests;

/// <summary>
/// Proves RYW-03 (ROADMAP Phase 5 success criterion 4) for D-39's *fully-stopped* shape -- a
/// meaningfully different code path from <see cref="ReadYourWritesSeveredReplicaTests"/>'s
/// severed-but-running replica, because every reconnect attempt now hits a refused connection
/// rather than a live listener.
///
/// <para>
/// This class necessarily owns its own <see cref="NodeClusterFixture"/> instance and treats it as
/// consumed: it stops a node permanently and deliberately does not restart a
/// <see cref="NodeServer"/> on the same fixed port (D-21), the same decision and rationale
/// <see cref="ReplicationDisconnectedReplicaTests"/> already records.
/// </para>
///
/// <para>
/// It does not duplicate <see cref="ReplicationDisconnectedReplicaTests"/>: that fact proves
/// REPL-03 bounded-channel behaviour under a <see cref="ReplicationSender.ChannelCapacity"/> + 100
/// burst; this one proves the read-your-writes guarantee still holds on the surviving nodes, with
/// a deliberately small write burst so the suite pays nothing extra.
/// </para>
///
/// <para>
/// No-sleep contract: every wait below is either an awaited round-trip or
/// <see cref="DistributedCache.Storage.KeyValueStore.WaitForAppliedSeqAsync"/> -- never a
/// fixed-duration sleep-based wait (CLAUDE.md "What NOT to Use").
/// </para>
/// </summary>
[Collection("NodeCluster")]
[Trait("Category", "Integration")]
public class ReadYourWritesStoppedReplicaTests : IClassFixture<NodeClusterFixture>
{
    private readonly NodeClusterFixture _fixture;

    public ReadYourWritesStoppedReplicaTests(NodeClusterFixture fixture)
    {
        _fixture = fixture;
    }

    [Fact]
    public async Task ReplicaListenerStopped_PrimaryAndHealthyReplicaKeepServingReadYourWrites()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15)); // Deadlock guard only.

        // The opposite of the severed-replica fact's narrow severance: the listener is gone, so
        // there is nothing to reconnect to for the rest of this fact.
        await _fixture.ReplicaB.StopAsync(TimeSpan.FromSeconds(2));

        var primaryClient = await _fixture.ConnectAsync(NodePorts.Primary);

        const int writeCount = 10;
        var responses = new List<CacheResponse>();

        for (var i = 1; i <= writeCount; i++)
        {
            var response = await primaryClient.SetAsync($"stopped-{i}", $"v-{i}", cts.Token);
            responses.Add(response);
        }

        // The awaits above completing at all -- with no exception escaping the Primary's write
        // path over a dead replica connection -- is D-39's "no exception escapes" invariant: the
        // Primary's apply/ack path never touches the replication socket (REPL-02's isolation), so
        // a dead replica is unobservable from the client's side.
        Assert.All(responses, r => Assert.Equal(ResponseStatus.Ok, r.Status));
        for (var i = 1; i < responses.Count; i++)
        {
            Assert.True(responses[i].Seq > responses[i - 1].Seq);
        }

        var lastSeq = responses[^1].Seq;
        var lastKey = $"stopped-{writeCount}";

        Assert.True(_fixture.Primary.Store.LastAppliedSeq >= lastSeq);

        // Primary read-your-writes (automatic token).
        var primaryGet = await primaryClient.GetAsync(lastKey, cts.Token);
        Assert.Equal(ResponseStatus.Ok, primaryGet.Status);
        Assert.Equal($"v-{writeCount}", primaryGet.Value);
        Assert.Equal(lastSeq, primaryGet.Seq);

        // Healthy replica converges and serves read-your-writes.
        await _fixture.ReplicaC.Store.WaitForAppliedSeqAsync(lastSeq, cts.Token);
        var replicaCClient = await _fixture.ConnectAsync(NodePorts.ReplicaC);
        replicaCClient.RecordWrittenSeq(lastSeq);
        var replicaCGet = await replicaCClient.GetAsync(lastKey, cts.Token);
        Assert.Equal(ResponseStatus.Ok, replicaCGet.Status);
        Assert.Equal($"v-{writeCount}", replicaCGet.Value);
        Assert.Equal(lastSeq, replicaCGet.Seq);

        // Prove ReplicaB really is gone, not merely slow -- the distinguishing assertion of this
        // fact. Calling the static CacheClient.ConnectAsync directly, not _fixture.ConnectAsync,
        // so a failed connect is not handed to the fixture's tracking list.
        await Assert.ThrowsAnyAsync<SocketException>(
            () => CacheClient.ConnectAsync(NodePorts.ReplicaB, cts.Token));
        Assert.True(_fixture.ReplicaB.Store.LastAppliedSeq < lastSeq);
    }
}
