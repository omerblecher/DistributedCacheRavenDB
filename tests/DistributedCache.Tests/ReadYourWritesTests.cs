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

    [Fact]
    public async Task WriteOnPrimaryThenGetFromLaggingReplica_WaitsThenReturnsTheUpToDateValue()
    {
        var releaseGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15)); // Deadlock guard only.

        // Installed before this fact's write, so the write below can never slip through unpaused.
        _fixture.SenderToB.BeforeSend = _ => releaseGate.Task;

        try
        {
            var primaryClient = await _fixture.ConnectAsync(NodePorts.Primary);
            var set = await primaryClient.SetAsync("ryw-lag", "fresh", cts.Token);

            // The ack arriving at all while delivery to B is gated is REPL-02/RYW-03's isolation
            // already in action.
            Assert.Equal(ResponseStatus.Ok, set.Status);
            Assert.True(set.Seq > 0);

            var replicaBClient = await _fixture.ConnectAsync(NodePorts.ReplicaB);

            // Prove B is genuinely behind, two independent ways: store-level, and protocol-level.
            Assert.False(_fixture.ReplicaB.Store.TryGetEntry("ryw-lag", out _));

            // This pre-check is what makes the fact non-vacuous: it establishes over the real
            // protocol that B would have answered NotFound for this key at this moment. This
            // client has written nothing, so its token is still 0 and this GET does not wait.
            var preGet = await replicaBClient.GetAsync("ryw-lag", cts.Token);
            Assert.Equal(ResponseStatus.NotFound, preGet.Status);

            // A CacheClient is one connection to one node, so a logical session spanning
            // Primary-write-then-Replica-read hands its token over explicitly here, while the
            // single-connection case (the previous fact) needs no such call.
            replicaBClient.RecordWrittenSeq(set.Seq);

            // Arm the release on B's handler so the gate opens exactly when the tokened GET
            // arrives. This fires at the top of the dispatched handler task, before HandleAsync
            // evaluates the wait, so the tokened GET provably reached a still-lagging B before
            // replication could resume -- a deterministic ordering, not a sleep and not a race on
            // whether the dangling GET's task has already completed. The request.Seq > 0 filter
            // is load-bearing: the pre-check GET above (Seq == 0) and every replicated Set/Del
            // arriving on B's replication connection must not trip the release.
            _fixture.ReplicaB.BeforeHandle = (request, _) =>
            {
                if (request.Op == Op.Get && request.Seq > 0)
                {
                    releaseGate.TrySetResult();
                }
                return Task.CompletedTask;
            };

            var get = await replicaBClient.GetAsync("ryw-lag", cts.Token);

            // The core argument: the only reason this is not the NotFound of the pre-check is
            // that the node waited for its own LastAppliedSeq to reach the token before
            // answering -- ROADMAP Phase 5 success criterion 2.
            Assert.Equal(ResponseStatus.Ok, get.Status);
            Assert.Equal("fresh", get.Value);
            Assert.Equal(set.Seq, get.Seq);

            // Close the loop so the fixture is left healthy for sibling facts.
            await _fixture.ReplicaB.Store.WaitForAppliedSeqAsync(set.Seq, cts.Token);
            Assert.True(_fixture.ReplicaB.Store.TryGetEntry("ryw-lag", out var entry));
            Assert.Equal("fresh", entry.Value);
        }
        finally
        {
            releaseGate.TrySetResult();
            _fixture.SenderToB.BeforeSend = null;
            _fixture.ReplicaB.BeforeHandle = null;
        }
    }

    [Fact]
    public async Task GetWhoseTokenNeverCatchesUp_ReturnsNotCaughtUpAndLeavesTheConnectionUsable()
    {
        var releaseGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15)); // Deadlock guard only.

        // Installed before this fact's write, so the write below can never slip through unpaused.
        // No BeforeHandle installed here -- unlike the lagging-replica fact above, this one must
        // keep the gate shut for the whole GET; that is the entire point.
        _fixture.SenderToB.BeforeSend = _ => releaseGate.Task;

        try
        {
            var primaryClient = await _fixture.ConnectAsync(NodePorts.Primary);
            var set = await primaryClient.SetAsync("ryw-timeout", "fresh", cts.Token);
            Assert.Equal(ResponseStatus.Ok, set.Status);
            Assert.True(set.Seq > 0);

            var replicaBClient = await _fixture.ConnectAsync(NodePorts.ReplicaB);
            Assert.False(_fixture.ReplicaB.Store.TryGetEntry("ryw-timeout", out _));
            replicaBClient.RecordWrittenSeq(set.Seq);

            var timedOut = await replicaBClient.GetAsync("ryw-timeout", cts.Token);

            // D-40: this is a returned status, checked by the caller like NotFound/NotPrimary,
            // never a thrown exception -- and the fact completing at all (rather than tripping
            // the 15-second deadlock guard) is itself the proof that the wait is bounded by
            // NodeServer.ReadYourWritesTimeout, ROADMAP Phase 5 success criterion 3. No assertion
            // on elapsed wall-clock time anywhere: measuring the duration would reintroduce
            // exactly the timing-based test synchronization CLAUDE.md bans. The boundedness is
            // proven by termination, and the specific bound is a named production constant, not
            // a test expectation.
            Assert.Equal(ResponseStatus.NotCaughtUp, timedOut.Status);
            Assert.Null(timedOut.Value);

            // Release and prove the failure was transient, not terminal.
            releaseGate.TrySetResult();
            _fixture.SenderToB.BeforeSend = null;

            await _fixture.ReplicaB.Store.WaitForAppliedSeqAsync(set.Seq, cts.Token);

            // Reusing the SAME replicaBClient instance with no reconnect is the point: a
            // NotCaughtUp is a per-request outcome, not a connection fault -- the same property
            // ReplicaRejectsWritesTests already establishes for NotPrimary (D-13).
            var retried = await replicaBClient.GetAsync("ryw-timeout", cts.Token);
            Assert.Equal(ResponseStatus.Ok, retried.Status);
            Assert.Equal("fresh", retried.Value);
            Assert.Equal(set.Seq, retried.Seq);
        }
        finally
        {
            releaseGate.TrySetResult();
            _fixture.SenderToB.BeforeSend = null;
        }
    }
}
