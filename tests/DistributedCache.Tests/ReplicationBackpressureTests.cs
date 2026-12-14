using DistributedCache.Networking;
using DistributedCache.Protocol;
using Xunit;

namespace DistributedCache.Tests;

/// <summary>
/// Proves REPL-02 and REPL-03 (ROADMAP Phase 3 success criterion: "a slow or disconnected
/// Replica never blocks the Primary's client-facing ack, the other Replica's delivery, or local
/// reads, and never accumulates unbounded pending messages in memory").
///
/// <para>
/// No-sleep contract: this class and every fact in it must never use
/// <c>Thread.Sleep</c>/<c>Task.Delay</c> to simulate a "slow" replica. Backpressure is proven via
/// the sender's injectable deterministic gate hook (mirroring
/// <c>NodeServer.BeforeHandle</c>/<c>DribbleStream</c>'s convention), not a timing-based wait. A
/// <c>CancellationTokenSource</c> timeout is a deadlock guard only (CLAUDE.md "What NOT to Use").
/// <c>ReplicationSender.BeforeSend</c> is the one sanctioned pause mechanism used below --
/// awaited by the sender task after an item is already dequeued but before the socket write, so
/// a paused sender absorbs <see cref="ReplicationSender.ChannelCapacity"/> + 1 ops before the
/// producer task itself parks on the full channel.
/// </para>
/// </summary>
[Collection("NodeCluster")]
[Trait("Category", "Integration")]
public class ReplicationBackpressureTests : IClassFixture<NodeClusterFixture>
{
    private readonly NodeClusterFixture _fixture;

    public ReplicationBackpressureTests(NodeClusterFixture fixture)
    {
        _fixture = fixture;
    }

    [Fact]
    public async Task OneReplicaSenderPaused_PrimaryAckAndOtherReplicaAndLocalReadsAreUnaffected()
    {
        var releaseGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15)); // Deadlock guard only.

        // Set BEFORE any write in this fact, so the entire burst below lands against an
        // already-paused sender -- no race window where an early op could sneak through unpaused.
        _fixture.SenderToB.BeforeSend = _ => releaseGate.Task;

        try
        {
            var client = await _fixture.ConnectAsync(NodePorts.Primary);

            const int writeCount = ReplicationSender.ChannelCapacity + 50; // Named constant, never a literal magic capacity.
            var responses = new List<CacheResponse>();
            var maxObservedChannelCount = 0;

            for (var i = 1; i <= writeCount; i++)
            {
                var response = await client.SetAsync($"bp-{i}", $"v-{i}", cts.Token);
                responses.Add(response);
                maxObservedChannelCount = Math.Max(maxObservedChannelCount, _fixture.SenderToB.ChannelCount);
            }

            var lastSeq = responses[^1].Seq;

            // 1. The client ack path was never blocked: all 306 acks completed at all while
            // replica B's delivery was fully stalled. If the apply/ack path touched the
            // Wait-blocking channel write (the misread 03-CONTEXT.md explicitly says to reject in
            // review), these awaits would have hung at op 258 and this fact would fail on the
            // deadlock guard instead of reaching this assertion.
            Assert.All(responses, r => Assert.Equal(ResponseStatus.Ok, r.Status));
            for (var i = 1; i < responses.Count; i++)
            {
                Assert.True(responses[i].Seq > responses[i - 1].Seq);
            }

            // 2. The other replica was unaffected -- it kept converging while B was stalled.
            await _fixture.ReplicaC.Store.WaitForAppliedSeqAsync(lastSeq, cts.Token);
            Assert.False(_fixture.SenderToC.IsConnectionFaulted);

            // 3. Local reads on every node still work.
            var primaryGet = await client.GetAsync("bp-1", cts.Token);
            Assert.Equal(ResponseStatus.Ok, primaryGet.Status);
            Assert.Equal("v-1", primaryGet.Value);

            var replicaCClient = await _fixture.ConnectAsync(NodePorts.ReplicaC);
            var replicaCGet = await replicaCClient.GetAsync("bp-1", cts.Token);
            Assert.Equal(ResponseStatus.Ok, replicaCGet.Status);
            Assert.Equal("v-1", replicaCGet.Value);

            // 4. Replica B is genuinely behind, so this fact is not passing by accident. The gate
            // was closed before this fact's first write, and BeforeSend is awaited before the
            // socket write, so at most one op already in flight could have slipped through; 306
            // new ops therefore put B unambiguously more than a full channel-capacity behind,
            // with no one-op race window.
            Assert.True(_fixture.ReplicaB.Store.LastAppliedSeq < lastSeq - ReplicationSender.ChannelCapacity);

            // 5. It is backpressure, not a dead socket: the connection never faulted, and the
            // producer really did park on a full channel.
            Assert.False(_fixture.SenderToB.IsConnectionFaulted);
            await ReplicationTestWaits.UntilAsync(() => _fixture.SenderToB.IsChannelFull, cts.Token);

            // 6. The cap was never exceeded during the burst.
            Assert.True(maxObservedChannelCount <= ReplicationSender.ChannelCapacity);

            // Prove delivery was delayed, not lost: release the gate and let B fully converge.
            releaseGate.TrySetResult();
            _fixture.SenderToB.BeforeSend = null;

            await _fixture.ReplicaB.Store.WaitForAppliedSeqAsync(lastSeq, cts.Token);
            Assert.True(_fixture.ReplicaB.Store.TryGetEntry("bp-1", out var b1));
            Assert.Equal("v-1", b1.Value);
            Assert.True(_fixture.ReplicaB.Store.TryGetEntry($"bp-{writeCount}", out var bLast));
            Assert.Equal($"v-{writeCount}", bLast.Value);
        }
        finally
        {
            // A failing assertion above must never leave a paused sender behind for a sibling
            // fact or for fixture teardown.
            releaseGate.TrySetResult();
            _fixture.SenderToB.BeforeSend = null;
        }
    }

    [Fact]
    public async Task OneReplicaSenderPausedUnderSustainedWrites_ChannelStaysAtNamedCapacity()
    {
        var releaseGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15)); // Deadlock guard only.

        _fixture.SenderToB.BeforeSend = _ => releaseGate.Task;

        try
        {
            var client = await _fixture.ConnectAsync(NodePorts.Primary);

            // Key names distinct from the other fact's "bp-*" prefix: this IClassFixture cluster
            // is shared across the facts in this class and xUnit does not guarantee fact ordering.
            const int fillCount = ReplicationSender.ChannelCapacity + 50;
            var responses = new List<CacheResponse>();

            // Burst 1 -- fill.
            for (var i = 1; i <= fillCount; i++)
            {
                var response = await client.SetAsync($"cap-{i}", $"v-{i}", cts.Token);
                responses.Add(response);
            }

            await ReplicationTestWaits.UntilAsync(() => _fixture.SenderToB.IsChannelFull, cts.Token);
            Assert.Equal(ReplicationSender.ChannelCapacity, _fixture.SenderToB.ChannelCount);
            var lagAfterBurst1 = _fixture.SenderToB.Lag;

            // Burst 2 -- sustained writes against a stuck replica.
            const int sustainedCount = 200;
            var maxObservedChannelCount = 0;
            for (var i = 1; i <= sustainedCount; i++)
            {
                var response = await client.SetAsync($"cap2-{i}", $"v2-{i}", cts.Token);
                responses.Add(response);
                maxObservedChannelCount = Math.Max(maxObservedChannelCount, _fixture.SenderToB.ChannelCount);
            }

            var lastSeq = responses[^1].Seq;
            var lagAfterBurst2 = _fixture.SenderToB.Lag;

            // 1. The channel never grew past its named cap -- REPL-03's literal claim, asserted
            // against D-27's observability surface rather than a memory profile.
            Assert.True(maxObservedChannelCount <= ReplicationSender.ChannelCapacity);
            Assert.Equal(ReplicationSender.ChannelCapacity, _fixture.SenderToB.ChannelCount);

            // 2. The 200 further writes were absorbed somewhere other than the channel: the
            // backlog lives in the Primary's op log, whose unbounded-for-the-process-lifetime
            // growth is a deliberately accepted v1 simplification (REQUIREMENTS.md CONV-03 "no
            // pruning", with pruning deferred to REPL-V2-01), and is a different thing from the
            // per-replica channel bound REPL-03 names. Both facts belong in DESIGN.md.
            Assert.True(lagAfterBurst2 - lagAfterBurst1 >= sustainedCount);

            // 3. Exactly one task is blocked, not one per write: LastSentSeq has not advanced
            // past what burst 1 could possibly have emitted. Combined with the channel staying
            // exactly at capacity across 200 further writes, this is the observable signature of
            // D-25's one-producer-per-replica design -- the task-per-write alternative would have
            // accumulated ~450 permanently-blocked tasks (each holding its captured op), which is
            // the same unbounded growth REPL-03 forbids, merely relocated from channel contents
            // into the task count.
            Assert.True(_fixture.SenderToB.LastSentSeq < lastSeq - ReplicationSender.ChannelCapacity);

            // 4. The Primary and the healthy replica were never degraded.
            Assert.All(responses, r => Assert.Equal(ResponseStatus.Ok, r.Status));
            await _fixture.ReplicaC.Store.WaitForAppliedSeqAsync(lastSeq, cts.Token);

            // Release and converge.
            releaseGate.TrySetResult();
            _fixture.SenderToB.BeforeSend = null;

            await _fixture.ReplicaB.Store.WaitForAppliedSeqAsync(lastSeq, cts.Token);

            // Lag == 0 is NOT asserted here -- the Primary may have taken further writes from a
            // sibling fact (shared IClassFixture). Instead assert B is caught up to at least this
            // fact's lastSeq, and that a key from each burst converged with its expected value --
            // proving sustained backpressure delayed delivery without losing or reordering a
            // single op.
            Assert.True(_fixture.ReplicaB.Store.LastAppliedSeq >= lastSeq);
            Assert.True(_fixture.ReplicaB.Store.TryGetEntry("cap-1", out var burst1Key));
            Assert.Equal("v-1", burst1Key.Value);
            Assert.True(_fixture.ReplicaB.Store.TryGetEntry($"cap2-{sustainedCount}", out var burst2Key));
            Assert.Equal($"v2-{sustainedCount}", burst2Key.Value);
        }
        finally
        {
            releaseGate.TrySetResult();
            _fixture.SenderToB.BeforeSend = null;
        }
    }
}

/// <summary>
/// Shared bounded condition-wait helper used by both facts above and reused by
/// <c>ReplicationDisconnectedReplicaTests</c>. This is NOT the banned timing-based
/// synchronization CLAUDE.md's "What NOT to Use" forbids: it never sleeps for a duration and its
/// correctness never depends on a duration being "long enough" -- it yields to the scheduler
/// until a state predicate holds or the deadlock-guard token fires. It exists because the
/// *producer task parking on a full channel* is the one state in this system with no completion
/// signal to await.
/// </summary>
internal static class ReplicationTestWaits
{
    public static async Task UntilAsync(Func<bool> condition, CancellationToken ct)
    {
        while (!condition())
        {
            ct.ThrowIfCancellationRequested();
            await Task.Yield();
        }
    }
}
