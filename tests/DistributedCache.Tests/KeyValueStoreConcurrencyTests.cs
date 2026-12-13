using System.Collections.Concurrent;
using DistributedCache.Protocol;
using DistributedCache.Storage;
using Xunit;

namespace DistributedCache.Tests;

/// <summary>
/// Repeated multi-task stress proof for <see cref="KeyValueStore"/> (STORE-01). Deterministic:
/// no Thread.Sleep/Task.Delay anywhere -- the CancellationTokenSource is a completion signal
/// from Task.WhenAll(writers), not a timing-based wait (CLAUDE.md "What NOT to Use").
/// </summary>
[Trait("Category", "Stress")]
public class KeyValueStoreConcurrencyTests
{
    private const int KeyCount = 20;
    private const int WriterCount = 8;
    private const int OpsPerWriter = 250;
    private const int ReaderCount = 4;

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    public async Task ConcurrentApplyAndRead_UnderParallelLoad_LosesNoWritesAndTearsNoPairs(int iteration)
    {
        var store = new KeyValueStore();
        var appliedBySeq = new ConcurrentDictionary<long, (string Key, string? Value)>();
        var observed = new ConcurrentBag<(string Key, CacheEntry Entry)>();
        using var cts = new CancellationTokenSource();

        var writers = Enumerable.Range(0, WriterCount).Select(writerId => Task.Run(() =>
        {
            var random = new Random(writerId + iteration * 1000);
            for (var opIndex = 0; opIndex < OpsPerWriter; opIndex++)
            {
                var key = $"k{random.Next(KeyCount)}";
                var isDelete = random.NextDouble() < 0.3;
                var value = isDelete ? null : $"{writerId}-{opIndex}";
                var op = isDelete ? Op.Del : Op.Set;

                var seq = store.ApplyLocal(op, key, value);

                Assert.True(appliedBySeq.TryAdd(seq, (key, value)));
            }
        })).ToArray();

        var readers = Enumerable.Range(0, ReaderCount).Select(_ => Task.Run(() =>
        {
            var random = new Random();
            while (!cts.IsCancellationRequested)
            {
                var key = $"k{random.Next(KeyCount)}";
                if (store.TryGetEntry(key, out var entry))
                {
                    observed.Add((key, entry));
                }
            }
        })).ToArray();

        await Task.WhenAll(writers);
        cts.Cancel();
        await Task.WhenAll(readers);

        // Torn-pair assertion: every observed (key, entry) must match a write actually recorded
        // under that exact seq -- a new value paired with a stale seq fails this check.
        foreach (var (key, entry) in observed)
        {
            Assert.True(appliedBySeq.TryGetValue(entry.Seq, out var recorded));
            Assert.Equal((key, entry.Value), (key, recorded.Value));
            Assert.Equal(key, recorded.Key);
        }

        // Lost-write assertion: each key's final entry must be the highest-seq write applied to it.
        foreach (var key in Enumerable.Range(0, KeyCount).Select(i => $"k{i}"))
        {
            var writesForKey = appliedBySeq.Where(kv => kv.Value.Key == key).ToList();
            if (writesForKey.Count == 0)
            {
                continue;
            }

            var highest = writesForKey.OrderByDescending(kv => kv.Key).First();
            Assert.True(store.TryGetEntry(key, out var finalEntry));
            Assert.Equal(highest.Key, finalEntry.Seq);
            Assert.Equal(highest.Value.Value, finalEntry.Value);
        }

        // Counter assertion: LastAppliedSeq equals total writes, and allocated seqs are exactly 1..N.
        var totalWrites = WriterCount * OpsPerWriter;
        Assert.Equal(totalWrites, store.LastAppliedSeq);
        var allocatedSeqs = appliedBySeq.Keys.OrderBy(s => s).ToList();
        Assert.Equal(Enumerable.Range(1, totalWrites).Select(i => (long)i), allocatedSeqs);
    }
}
