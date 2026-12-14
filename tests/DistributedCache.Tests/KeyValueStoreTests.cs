using DistributedCache.Protocol;
using DistributedCache.Storage;
using Xunit;

namespace DistributedCache.Tests;

/// <summary>
/// Behavioral tests for <see cref="KeyValueStore"/>: sequence monotonicity, the atomic
/// (value, seq) <see cref="CacheEntry"/> pair, tombstone DEL semantics (D-11/D-12), and
/// ApplyReplicated idempotency. The op-log follow-loop facts below (ordered catch-up,
/// wake-on-append, independent cursors, and <see cref="KeyValueStore.ApplyReplicated"/>-driven
/// <see cref="KeyValueStore.WaitForAppliedSeqAsync"/> signalling, D-26) prove
/// <see cref="KeyValueStore.FollowFromAsync"/> with deterministic unit facts only -- no
/// Thread.Sleep/Task.Delay anywhere; synchronization is the awaited
/// <see cref="TaskCompletionSource{TResult}"/>/<c>await foreach</c> completions themselves, with
/// a <see cref="CancellationTokenSource"/> timeout used purely as a deadlock guard (CLAUDE.md
/// "What NOT to Use"). See KeyValueStoreConcurrencyTests.cs for the multi-task stress proof.
/// </summary>
public class KeyValueStoreTests
{
    [Fact]
    public void ApplyLocal_CalledRepeatedly_ReturnsStrictlyIncreasingSequenceNumbers()
    {
        var store = new KeyValueStore();

        var first = store.ApplyLocal(Op.Set, "k1", "v1");
        var second = store.ApplyLocal(Op.Set, "k2", "v2");
        var third = store.ApplyLocal(Op.Set, "k3", "v3");

        Assert.Equal(1, first);
        Assert.Equal(2, second);
        Assert.Equal(3, third);
    }

    [Fact]
    public void ApplyLocal_WithSet_PublishesValueAndSeqTogetherAsOneAtomicEntry()
    {
        var store = new KeyValueStore();

        var seq = store.ApplyLocal(Op.Set, "k", "v");
        var found = store.TryGetEntry("k", out var entry);

        Assert.True(found);
        Assert.Equal(new CacheEntry("v", seq), entry);
    }

    [Fact]
    public void ApplyLocal_OverwritingExistingKey_ReplacesWholeEntryWithNewerPair()
    {
        var store = new KeyValueStore();

        store.ApplyLocal(Op.Set, "k", "v1");
        var secondSeq = store.ApplyLocal(Op.Set, "k", "v2");
        store.TryGetEntry("k", out var entry);

        Assert.Equal(new CacheEntry("v2", secondSeq), entry);
    }

    [Fact]
    public void ApplyLocal_WithDel_LeavesTombstoneEntryInsteadOfRemovingKey()
    {
        var store = new KeyValueStore();

        store.ApplyLocal(Op.Set, "k", "v");
        var delSeq = store.ApplyLocal(Op.Del, "k", null);
        var found = store.TryGetEntry("k", out var entry);

        Assert.True(found);
        Assert.Null(entry.Value);
        Assert.Equal(delSeq, entry.Seq);
    }

    [Fact]
    public void TryGetEntry_OnNeverWrittenKey_ReturnsFalse()
    {
        var store = new KeyValueStore();

        var found = store.TryGetEntry("never-written", out _);

        Assert.False(found);
    }

    [Fact]
    public void ApplyLocal_WithOpGet_ThrowsArgumentOutOfRangeException()
    {
        var store = new KeyValueStore();

        Assert.Throws<ArgumentOutOfRangeException>(() => store.ApplyLocal(Op.Get, "k", null));
    }

    [Fact]
    public void LastAppliedSeq_OnFreshStore_IsZeroThenTracksMostRecentApplyLocal()
    {
        var store = new KeyValueStore();

        Assert.Equal(0, store.LastAppliedSeq);

        var seq = store.ApplyLocal(Op.Set, "k", "v");

        Assert.Equal(seq, store.LastAppliedSeq);
    }

    [Fact]
    public void ApplyReplicated_OnFreshStore_AdoptsCallerSuppliedSeqAndPublishesEntry()
    {
        var store = new KeyValueStore();

        var applied = store.ApplyReplicated(Op.Set, "k", "v", seq: 7);
        var found = store.TryGetEntry("k", out var entry);

        Assert.True(applied);
        Assert.True(found);
        Assert.Equal(new CacheEntry("v", 7), entry);
        Assert.Equal(7, store.LastAppliedSeq);
    }

    [Fact]
    public void ApplyReplicated_RedeliveringSameSeq_IsNoOpAndLeavesStateUnchanged()
    {
        var store = new KeyValueStore();
        store.ApplyReplicated(Op.Set, "k", "v", seq: 7);

        var appliedAgain = store.ApplyReplicated(Op.Set, "k", "v", seq: 7);
        store.TryGetEntry("k", out var entry);

        Assert.False(appliedAgain);
        Assert.Equal(new CacheEntry("v", 7), entry);
        Assert.Equal(7, store.LastAppliedSeq);
    }

    [Fact]
    public void ApplyReplicated_RedeliveringAlreadyAppliedDel_IsNoOpForDelAlike()
    {
        var store = new KeyValueStore();
        store.ApplyReplicated(Op.Set, "k", "v", seq: 5);
        store.ApplyReplicated(Op.Del, "k", null, seq: 9);

        var appliedAgain = store.ApplyReplicated(Op.Del, "k", null, seq: 9);
        store.TryGetEntry("k", out var entry);

        Assert.False(appliedAgain);
        Assert.Null(entry.Value);
        Assert.Equal(9, entry.Seq);
        Assert.Equal(9, store.LastAppliedSeq);
    }

    [Fact]
    public void ApplyReplicated_OutOfOrderReplayBelowLastAppliedSeq_IsNoOpAndCannotRollBack()
    {
        var store = new KeyValueStore();
        store.ApplyReplicated(Op.Set, "k", "v1", seq: 9);

        var applied = store.ApplyReplicated(Op.Set, "k", "v-old", seq: 5);
        store.TryGetEntry("k", out var entry);

        Assert.False(applied);
        Assert.Equal(new CacheEntry("v1", 9), entry);
        Assert.Equal(9, store.LastAppliedSeq);
    }

    [Fact]
    public void ApplyReplicated_WithOpGet_ThrowsArgumentOutOfRangeException()
    {
        var store = new KeyValueStore();

        Assert.Throws<ArgumentOutOfRangeException>(() => store.ApplyReplicated(Op.Get, "k", null, seq: 1));
    }

    [Fact]
    public async Task FollowFromAsync_StartingFromZeroAfterWritesAlreadyApplied_YieldsEveryOpInSeqOrder()
    {
        var store = new KeyValueStore();
        store.ApplyLocal(Op.Set, "k1", "v1");
        store.ApplyLocal(Op.Del, "k2", null);
        store.ApplyLocal(Op.Set, "k3", "v3");

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var collected = new List<ReplicatedOp>();

        await foreach (var op in store.FollowFromAsync(0, cts.Token))
        {
            collected.Add(op);
            if (collected.Count == 3)
            {
                break;
            }
        }

        Assert.Equal(new ReplicatedOp(Op.Set, "k1", "v1", 1), collected[0]);
        Assert.Equal(new ReplicatedOp(Op.Del, "k2", null, 2), collected[1]);
        Assert.Equal(new ReplicatedOp(Op.Set, "k3", "v3", 3), collected[2]);
    }

    [Fact]
    public async Task FollowFromAsync_WhenCaughtUpThenANewWriteIsApplied_WakesAndYieldsIt()
    {
        var store = new KeyValueStore();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var yieldedOp = new TaskCompletionSource<ReplicatedOp>(TaskCreationOptions.RunContinuationsAsynchronously);

        var followTask = Task.Run(async () =>
        {
            await foreach (var op in store.FollowFromAsync(0, cts.Token))
            {
                yieldedOp.TrySetResult(op);
                break;
            }
        });

        // Nothing has been applied yet, so the follower cannot possibly have yielded anything --
        // this holds regardless of how far the background task has progressed (it is parked
        // awaiting the signal, not racing to complete it).
        Assert.False(yieldedOp.Task.IsCompleted);

        var seq = store.ApplyLocal(Op.Set, "late", "arrival");
        var yielded = await yieldedOp.Task.WaitAsync(cts.Token);

        Assert.Equal(seq, yielded.Seq);
        await followTask;
    }

    [Fact]
    public async Task FollowFromAsync_WithTwoIndependentFollowersFromDifferentCursors_EachReceivesItsOwnRemainingOps()
    {
        var store = new KeyValueStore();
        store.ApplyLocal(Op.Set, "k1", "v1");
        store.ApplyLocal(Op.Set, "k2", "v2");

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));

        async Task<List<ReplicatedOp>> CollectAsync(long fromSeqExclusive, int expectedCount)
        {
            var collected = new List<ReplicatedOp>();
            await foreach (var op in store.FollowFromAsync(fromSeqExclusive, cts.Token))
            {
                collected.Add(op);
                if (collected.Count == expectedCount)
                {
                    break;
                }
            }

            return collected;
        }

        var fromZero = CollectAsync(0, expectedCount: 2);
        var fromOne = CollectAsync(1, expectedCount: 1);
        var results = await Task.WhenAll(fromZero, fromOne);

        Assert.Equal(2, results[0].Count);
        Assert.Single(results[1]);
    }

    [Fact]
    public async Task WaitForAppliedSeqAsync_WhenAlreadyCaughtUp_CompletesImmediately()
    {
        var store = new KeyValueStore();
        store.ApplyLocal(Op.Set, "k", "v");

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));

        await store.WaitForAppliedSeqAsync(1, cts.Token);
    }

    [Fact]
    public async Task WaitForAppliedSeqAsync_OnAStoreFedByApplyReplicated_CompletesWhenThatSeqLands()
    {
        var store = new KeyValueStore();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));

        var waitTask = store.WaitForAppliedSeqAsync(2, cts.Token);

        Assert.False(waitTask.IsCompleted);

        store.ApplyReplicated(Op.Set, "r", "v", seq: 1);
        store.ApplyReplicated(Op.Set, "r2", "v2", seq: 2);

        await waitTask;
    }
}
