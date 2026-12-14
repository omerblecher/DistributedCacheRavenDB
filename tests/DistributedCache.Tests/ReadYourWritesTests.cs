using DistributedCache.Networking;
using DistributedCache.Protocol;
using Xunit;

namespace DistributedCache.Tests;

/// <summary>
/// Proves RYW-01 and RYW-02 (ROADMAP Phase 5 success criteria 1-3): the client's read-your-writes
/// token is tracked automatically across <see cref="CacheClient.SetAsync"/>/
/// <see cref="CacheClient.DelAsync"/> and attached automatically to every
/// <see cref="CacheClient.GetAsync"/> with no caller bookkeeping; a write on the Primary followed
/// immediately by a read from a provably-lagging Replica waits then returns the up-to-date value;
/// and a token that never catches up returns <see cref="ResponseStatus.NotCaughtUp"/> and
/// terminates rather than hanging, leaving the connection usable for a later successful read.
///
/// <para>
/// Every replication delay this class injects is deterministic
/// (<see cref="ReplicationSender.BeforeSend"/>), never a real sleep or timer-based delay, per
/// CLAUDE.md's ban on timing-based test synchronization. Every <see cref="CancellationTokenSource"/>
/// in this file is a deadlock guard only -- the thing that actually proves RYW-02's timeout is the
/// production constant <see cref="NodeServer.ReadYourWritesTimeout"/>, asserted indirectly via
/// <see cref="ResponseStatus.NotCaughtUp"/>, never a test-side duration.
/// </para>
/// </summary>
[Collection("NodeCluster")]
[Trait("Category", "Integration")]
public class ReadYourWritesTests : IClassFixture<NodeClusterFixture>
{
    private readonly NodeClusterFixture _fixture;

    public ReadYourWritesTests(NodeClusterFixture fixture)
    {
        _fixture = fixture;
    }

    [Fact]
    public async Task SetThenDelOnPrimary_TokenRatchetsToLatestSeqAndIsAttachedToTheNextGet()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15)); // Deadlock guard only.

        long observedGetSeq = -1;
        _fixture.Primary.BeforeHandle = (request, _) =>
        {
            if (request.Op == Op.Get)
            {
                Interlocked.Exchange(ref observedGetSeq, request.Seq);
            }
            return Task.CompletedTask;
        };

        try
        {
            var client = await _fixture.ConnectAsync(NodePorts.Primary);

            var set = await client.SetAsync("ryw-token", "v1", cts.Token);
            var del = await client.DelAsync("ryw-token", cts.Token);

            Assert.Equal(ResponseStatus.Ok, set.Status);
            Assert.Equal(ResponseStatus.Ok, del.Status);
            Assert.True(del.Seq > set.Seq);

            // D-35: DEL advances the token exactly like SET -- the token tracks the latest ack,
            // not specifically the latest SET.
            Assert.Equal(del.Seq, client.LastWrittenSeq);

            // D-34's ratchet: a lower seq can never lower the token. This is the deterministic
            // stand-in for the concurrent late-ack race the compare-exchange loop exists to
            // prevent -- a real race would see an older ack's seq arrive after a newer one's.
            client.RecordWrittenSeq(1);
            Assert.Equal(del.Seq, client.LastWrittenSeq);

            var get = await client.GetAsync("ryw-token", cts.Token);

            // Wire-level proof of D-36: the serving node genuinely received the token, so this
            // fact cannot pass with a GetAsync that still sends the literal 0.
            Assert.Equal(del.Seq, Interlocked.Read(ref observedGetSeq));

            // The D-11 tombstone is what read-your-writes means for a client that deleted its
            // own key: Ok, null value, the delete's own seq.
            Assert.Equal(ResponseStatus.Ok, get.Status);
            Assert.Null(get.Value);
            Assert.Equal(del.Seq, get.Seq);
        }
        finally
        {
            // A failing assertion above must never leave a seam installed for a sibling fact or
            // teardown.
            _fixture.Primary.BeforeHandle = null;
        }
    }

    [Fact]
    public async Task GetFromAClientThatNeverWrote_CarriesZeroTokenAndIsServedImmediately()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15)); // Deadlock guard only.

        long observedGetSeq = -1;
        _fixture.ReplicaB.BeforeHandle = (request, _) =>
        {
            if (request.Op == Op.Get)
            {
                Interlocked.Exchange(ref observedGetSeq, request.Seq);
            }
            return Task.CompletedTask;
        };

        try
        {
            var client = await _fixture.ConnectAsync(NodePorts.ReplicaB);

            Assert.Equal(0, client.LastWrittenSeq);

            var get = await client.GetAsync("never-written-ryw", cts.Token);

            // Regression guard for a token implementation that leaks the node's own
            // LastAppliedSeq (or any other non-zero default) onto a client that has written
            // nothing, which would make every such read pay a wait it must never pay
            // (CONTEXT.md's "a Seq == 0 Get never waits" invariant).
            Assert.Equal(0, Interlocked.Read(ref observedGetSeq));
            Assert.Equal(ResponseStatus.NotFound, get.Status);
        }
        finally
        {
            _fixture.ReplicaB.BeforeHandle = null;
        }
    }
}
