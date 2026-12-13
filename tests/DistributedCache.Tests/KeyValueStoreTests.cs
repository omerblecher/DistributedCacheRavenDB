using DistributedCache.Protocol;
using DistributedCache.Storage;
using Xunit;

namespace DistributedCache.Tests;

/// <summary>
/// Behavioral tests for <see cref="KeyValueStore"/>: sequence monotonicity, the atomic
/// (value, seq) <see cref="CacheEntry"/> pair, and tombstone DEL semantics (D-11/D-12).
/// ApplyReplicated idempotency facts are appended in Task 2. See
/// KeyValueStoreConcurrencyTests.cs for the multi-task stress proof.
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
}
