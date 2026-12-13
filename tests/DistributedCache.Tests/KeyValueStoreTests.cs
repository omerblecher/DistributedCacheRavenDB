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
}
