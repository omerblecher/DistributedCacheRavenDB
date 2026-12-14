using DistributedCache.Networking;
using DistributedCache.Protocol;
using Xunit;

namespace DistributedCache.Tests;

/// <summary>
/// Proves CONV-01 and CONV-03 (ROADMAP Phase 4 success criteria 1 and 3): a replica whose
/// replication socket is severed mid-stream reconnects automatically and catches up with no
/// gaps, even across more ops than its bounded channel can hold.
///
/// <para>
/// The disconnect here is real and narrow, per D-30/D-31: exactly one accepted socket on
/// ReplicaB's <see cref="NodeServer"/> is closed (<see cref="NodeServer.ActiveClientsSnapshot"/>),
/// while ReplicaB's own listener and <see cref="DistributedCache.Storage.KeyValueStore"/> keep
/// running for the whole fact -- <c>LastAppliedSeq</c> is preserved across the outage, never
/// reset to zero. The rejected alternative -- stopping ReplicaB's entire listener and rebuilding
/// it with a fresh store, the way <see cref="ReplicationDisconnectedReplicaTests"/> does for its
/// own (different) purpose -- would have made the Hello handshake vacuous: a freshly-started
/// store always reports <c>LastAppliedSeq == 0</c>, so the replay would degenerate into
/// <c>FollowFromAsync(0, ...)</c>, which Phase 3 already proved works and which proves nothing
/// new about reconnect. Establishing a nonzero pre-outage cursor before severing the socket is
/// what makes this fact's handshake argument sound: because <c>LastAppliedSeq</c> is
/// forward-only and never resets (D-10), and because the listener/store never stop, the Hello
/// sent on reconnect is *necessarily* reporting a nonzero cursor -- the replay this fact observes
/// cannot have been a degenerate restart from 0.
/// </para>
///
/// <para>
/// Some ops written immediately after the severance may be lost on the wire -- a closed peer can
/// still absorb a write or two on the sending side before the error actually surfaces back to the
/// caller. Repairing exactly that loss is the reason the replay cursor this fact ultimately trusts
/// comes from the replica's own reported <c>LastAppliedSeq</c> (via the Hello handshake) rather
/// than from the Primary's <c>LastSentSeq</c> -- the replica is the only party that can say with
/// certainty what it actually has.
/// </para>
///
/// <para>
/// This fact lives in its own test class, with its own <see cref="NodeClusterFixture"/> instance,
/// for the same reason <see cref="ReplicationDisconnectedReplicaTests"/>'s class summary already
/// states: it writes several hundred ops through the shared class fixture, so a sibling fact's
/// sequence-number expectations would be at its mercy if they shared a class.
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
public class ReplicationReconnectTests : IClassFixture<NodeClusterFixture>
{
    private readonly NodeClusterFixture _fixture;

    public ReplicationReconnectTests(NodeClusterFixture fixture)
    {
        _fixture = fixture;
    }

    [Fact]
    public async Task ReplicaSocketSeveredThenManyWrites_SenderReconnectsAndReplicaCatchesUpWithNoGaps()
    {
        // 30s rather than the sibling file's 15s: this fact performs several hundred awaited
        // round-trips AND a reconnect cycle. Deadlock guard only.
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        var client = await _fixture.ConnectAsync(NodePorts.Primary);

        // Step 1: establish a nonzero pre-outage cursor. Because LastAppliedSeq is forward-only
        // and never resets (D-10), and because the severance below leaves ReplicaB's listener and
        // store running (D-30), the Hello handshake on reconnect is necessarily reporting a
        // nonzero cursor -- this is the fact that makes the replay argument below sound, rather
        // than a degenerate restart-from-0 that Phase 3 already proved.
        var preOutageResponse = await client.SetAsync("before-outage", "v0", cts.Token);
        var preOutageSeq = preOutageResponse.Seq;
        Assert.True(preOutageSeq > 0);

        await _fixture.ReplicaB.Store.WaitForAppliedSeqAsync(preOutageSeq, cts.Token);
        Assert.True(_fixture.ReplicaB.Store.LastAppliedSeq >= preOutageSeq);

        // Step 2: capture the snapshot BEFORE inducing the fault -- ActiveClientsSnapshot is
        // never pruned, so a snapshot taken after the fault could include stale/closed entries.
        // On a fresh fixture the only connection ReplicaB has accepted at this point is the
        // Primary's ReplicationSender socket -- no CacheClient has been opened against ReplicaB
        // in this fact, and that ordering is deliberate.
        await ReplicationTestWaits.UntilAsync(
            () => _fixture.ReplicaB.ActiveClientsSnapshot.Count >= 1, cts.Token);
        var tracked = _fixture.ReplicaB.ActiveClientsSnapshot;
        Assert.Single(tracked);

        // Step 3: sever it -- D-31's organic trigger. Deliberately NOT a full replica-listener
        // shutdown: D-30 requires the listener and store to keep running, or reconnect would be
        // impossible and this fact would be vacuous.
        tracked[0].Close();

        const int outageWriteCount = ReplicationSender.ChannelCapacity + 100; // Named constant only.
        var responses = new List<CacheResponse>();
        var maxObservedChannelCount = 0;

        for (var i = 1; i <= outageWriteCount; i++)
        {
            var response = await client.SetAsync($"gap-{i}", $"v-{i}", cts.Token);
            responses.Add(response);
            maxObservedChannelCount = Math.Max(maxObservedChannelCount, _fixture.SenderToB.ChannelCount);
        }

        var lastSeq = responses[^1].Seq;

        // The Primary never degraded while ReplicaB was down -- REPL-02's isolation clause still
        // holds under this phase's reconnect lifecycle.
        Assert.All(responses, r => Assert.Equal(ResponseStatus.Ok, r.Status));
        for (var i = 1; i < responses.Count; i++)
        {
            Assert.True(responses[i].Seq > responses[i - 1].Seq);
        }

        // Writing more ops than the channel can hold is deliberate: it proves the Primary's op
        // log retained every op even though the per-replica channel could not (CONV-03) -- the
        // channel is the thing that is bounded and rebuilt per attempt; the op log is not (D-26).

        // Real convergence, no sleep: await the replica's own completion signal.
        await _fixture.ReplicaB.Store.WaitForAppliedSeqAsync(lastSeq, cts.Token);

        // CONV-03's core assertion -- the actual replay-gap proof, ROADMAP success criterion 3.
        // Deliberately per-key, not just LastAppliedSeq: a watermark can advance past a skipped
        // op, which is precisely the failure mode this loop exists to catch.
        for (var i = 1; i <= outageWriteCount; i++)
        {
            Assert.True(_fixture.ReplicaB.Store.TryGetEntry($"gap-{i}", out var entry));
            Assert.Equal($"v-{i}", entry.Value);
        }

        Assert.True(_fixture.ReplicaB.Store.TryGetEntry("before-outage", out var preOutageEntry));
        Assert.Equal("v0", preOutageEntry.Value);

        // Exact convergence -- safe here because this class has a single fact and injects no
        // forged seqs (unlike ReplicationRedeliveryTests, which deliberately does and therefore
        // lives in its own class/fixture).
        Assert.Equal(lastSeq, _fixture.ReplicaB.Store.LastAppliedSeq);
        Assert.Equal(_fixture.Primary.Store.LastAppliedSeq, _fixture.ReplicaB.Store.LastAppliedSeq);

        // The reconnect lifecycle was observably exercised. >= 1 rules out "the original
        // connection somehow survived, so nothing was actually proven here" (D-32). The fault
        // signal cleared again after reconnect is D-33's behavior change from Phase 3's sticky
        // flag.
        Assert.True(_fixture.SenderToB.ReconnectAttempts >= 1);
        Assert.False(_fixture.SenderToB.IsConnectionFaulted);

        // The healthy replica was never disturbed by B's outage/reconnect work (REPL-02's
        // per-replica isolation survived the reconnect work added this phase).
        await _fixture.ReplicaC.Store.WaitForAppliedSeqAsync(lastSeq, cts.Token);
        Assert.False(_fixture.SenderToC.IsConnectionFaulted);
        Assert.Equal(0, _fixture.SenderToC.ReconnectAttempts);

        // Memory stayed bounded across the outage and the per-attempt channel rebuild (REPL-03
        // unchanged by this phase's fresh-channel-per-attempt design).
        Assert.True(maxObservedChannelCount <= ReplicationSender.ChannelCapacity);
    }
}
