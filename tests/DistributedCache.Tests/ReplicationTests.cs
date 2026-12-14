using DistributedCache.Networking;
using DistributedCache.Protocol;
using Xunit;

namespace DistributedCache.Tests;

/// <summary>
/// Proves REPL-01 end to end: a SET/DEL the Primary applies eventually converges onto both
/// Replicas over their own persistent Primary-to-Replica connection (ROADMAP Phase 3 success
/// criterion 1: "a write applied on the Primary is eventually observable, unmodified, on both
/// Replicas").
///
/// <para>
/// No-sleep contract: this class and every fact in it must never use
/// <c>Thread.Sleep</c>/<c>Task.Delay</c> to "wait for replication to catch up." A
/// <c>CancellationTokenSource</c> timeout is a deadlock guard only -- convergence is awaited via
/// <see cref="DistributedCache.Storage.KeyValueStore.WaitForAppliedSeqAsync"/>, a real completion
/// signal fired by the replica's own <c>ApplyReplicated</c> call, never a fixed sleep
/// (CLAUDE.md "What NOT to Use").
/// </para>
/// </summary>
[Collection("NodeCluster")]
[Trait("Category", "Integration")]
public class ReplicationTests : IClassFixture<NodeClusterFixture>
{
    private readonly NodeClusterFixture _fixture;

    public ReplicationTests(NodeClusterFixture fixture)
    {
        _fixture = fixture;
    }

    [Fact]
    public async Task SetThenDel_OnPrimary_EventuallyAppliesOnBothReplicas()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var client = await _fixture.ConnectAsync(NodePorts.Primary);

        var setResponse = await client.SetAsync("gamma", "three");
        Assert.Equal(ResponseStatus.Ok, setResponse.Status);

        await _fixture.ReplicaB.Store.WaitForAppliedSeqAsync(setResponse.Seq, cts.Token);
        await _fixture.ReplicaC.Store.WaitForAppliedSeqAsync(setResponse.Seq, cts.Token);

        // The replica adopted the Primary-assigned seq, it did not allocate its own.
        Assert.True(_fixture.ReplicaB.Store.TryGetEntry("gamma", out var entryB));
        Assert.Equal("three", entryB.Value);
        Assert.Equal(setResponse.Seq, entryB.Seq);

        Assert.True(_fixture.ReplicaC.Store.TryGetEntry("gamma", out var entryC));
        Assert.Equal("three", entryC.Value);
        Assert.Equal(setResponse.Seq, entryC.Seq);

        var delResponse = await client.DelAsync("gamma");
        Assert.Equal(ResponseStatus.Ok, delResponse.Status);
        Assert.True(delResponse.Seq > setResponse.Seq);

        await _fixture.ReplicaB.Store.WaitForAppliedSeqAsync(delResponse.Seq, cts.Token);
        await _fixture.ReplicaC.Store.WaitForAppliedSeqAsync(delResponse.Seq, cts.Token);

        // The DEL half is what proves the one idempotency gate in ApplyReplicated works for SET
        // and DEL alike with no per-op-type branching (CONV-02's groundwork), not just that
        // "delete works". The key is never hard-removed (D-11) -- TryGetEntry must still return
        // true, with a null Value, carrying the DEL's own seq.
        Assert.True(_fixture.ReplicaB.Store.TryGetEntry("gamma", out var tombstoneB));
        Assert.Null(tombstoneB.Value);
        Assert.Equal(delResponse.Seq, tombstoneB.Seq);

        Assert.True(_fixture.ReplicaC.Store.TryGetEntry("gamma", out var tombstoneC));
        Assert.Null(tombstoneC.Value);
        Assert.Equal(delResponse.Seq, tombstoneC.Seq);
    }

    [Fact]
    public async Task MultipleWritesOnPrimary_AreDeliveredOverOnePersistentConnectionPerReplica()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var client = await _fixture.ConnectAsync(NodePorts.Primary);

        var keys = new[] { "persist-1", "persist-2", "persist-3", "persist-4", "persist-5" };
        long lastSeq = 0;

        foreach (var key in keys)
        {
            var response = await client.SetAsync(key, key + "-value");
            Assert.Equal(ResponseStatus.Ok, response.Status);
            lastSeq = response.Seq;
        }

        await _fixture.ReplicaB.Store.WaitForAppliedSeqAsync(lastSeq, cts.Token);
        await _fixture.ReplicaC.Store.WaitForAppliedSeqAsync(lastSeq, cts.Token);

        foreach (var key in keys)
        {
            Assert.True(_fixture.ReplicaB.Store.TryGetEntry(key, out var entryB));
            Assert.Equal(key + "-value", entryB.Value);

            Assert.True(_fixture.ReplicaC.Store.TryGetEntry(key, out var entryC));
            Assert.Equal(key + "-value", entryC.Value);
        }

        // Five ops delivered with a never-faulted sender and a monotonically advanced
        // LastSentSeq is still the observable evidence that one connection was dialled once at
        // startup and reused, rather than one connection per write -- but the REASON this proves
        // reuse has changed: a silent re-dial IS possible in this phase (D-28's retry-forever
        // supervisor), so a never-faulted sender no longer rules one out by itself. The sharper
        // evidence is below, asserted at zero (D-32): per D-32's counting rule, the initial eager
        // dial in StartAsync does not increment that counter, so zero means the startup
        // connection was never re-dialled -- which is now the actual proof of reuse, with
        // IsConnectionFaulted == false as the corroborating live signal (D-33) rather than the
        // whole argument.
        Assert.False(_fixture.SenderToB.IsConnectionFaulted);
        Assert.False(_fixture.SenderToC.IsConnectionFaulted);
        Assert.Equal(0, _fixture.SenderToB.ReconnectAttempts);
        Assert.Equal(0, _fixture.SenderToC.ReconnectAttempts);

        // >= rather than == because this fixture is an IClassFixture shared across the facts in
        // this class, so writes from the other fact may already have advanced LastSentSeq
        // depending on xUnit's fact ordering.
        Assert.True(_fixture.SenderToB.LastSentSeq >= lastSeq);
        Assert.True(_fixture.SenderToC.LastSentSeq >= lastSeq);
    }
}
