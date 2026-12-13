using System.Collections.Concurrent;
using System.Threading;
using DistributedCache.Protocol;

namespace DistributedCache.Storage;

/// <summary>
/// One cache entry: the value and the sequence number that produced it, replaced as a single
/// atomic unit on every write. Value and Seq deliberately live in one struct rather than two
/// separate fields/dictionaries -- that is the entire mitigation for a torn read, where a
/// reader could otherwise observe a brand-new value still paired with a stale seq (or vice
/// versa) because the two were updated as separate, non-atomic steps (PITFALLS.md Pitfall 5).
/// A tombstone (DEL) is represented as <c>Value == null</c> with its own real Seq (D-11) --
/// the key is never hard-removed from the store.
/// </summary>
public readonly record struct CacheEntry(string? Value, long Seq);

/// <summary>
/// Thread-safe, sequence-stamped in-memory key/value store. This type has zero networking
/// awareness (no async members, no sockets, no streams) -- it is a pure data structure that
/// Phase 2's connection handlers, Phase 3's replication sender, Phase 4's replica apply loop,
/// and Phase 5's read-your-writes wait all build directly against (D-09/D-10).
///
/// <para>
/// No <c>lock</c> statement appears anywhere in this file (PITFALLS Pitfall 4): a lock here is
/// exactly the kind of thing that later gets accidentally held across a socket write. All
/// mutation goes through <see cref="ConcurrentDictionary{TKey,TValue}.AddOrUpdate"/> plus
/// <see cref="Interlocked"/> operations instead.
/// </para>
/// </summary>
public sealed class KeyValueStore
{
    private readonly ConcurrentDictionary<string, CacheEntry> _entries = new();
    private long _seqAllocator;
    private long _lastAppliedSeq;

    /// <summary>
    /// Highest sequence number whose entry is already visible in this store. Uses
    /// <see cref="Interlocked.Read"/> rather than a plain field read so the 64-bit read is
    /// atomic and not reordered ahead of/behind the entry publication it describes (D-10).
    /// </summary>
    public long LastAppliedSeq => Interlocked.Read(ref _lastAppliedSeq);

    /// <summary>
    /// Primary-side write: allocates the next seq, applies it, and returns the assigned seq
    /// (D-09 -- the store itself owns allocation; no caller ever passes a seq on this path).
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Thrown for <see cref="Op.Get"/> -- Get is
    /// not a write and must never reach an apply path.</exception>
    public long ApplyLocal(Op op, string key, string? value)
    {
        if (op == Op.Get)
        {
            throw new ArgumentOutOfRangeException(nameof(op), op, "Op.Get is not a write and cannot be applied.");
        }

        var seq = Interlocked.Increment(ref _seqAllocator);
        Apply(op, key, value, seq);
        return seq;
    }

    /// <summary>
    /// Atomic read of the (value, seq) pair. A tombstone is reported as <c>entry.Value ==
    /// null</c> with <c>true</c> returned; a never-written key is reported as <c>false</c>.
    /// Callers that want "deleted and never-existed look the same" (D-12) get that by treating
    /// both outcomes identically -- this is deliberately the only read API on this type.
    /// </summary>
    public bool TryGetEntry(string key, out CacheEntry entry) => _entries.TryGetValue(key, out entry);

    /// <summary>
    /// Shared mutation core for both apply paths: build the entry, publish it last-writer-wins
    /// by seq (not by arrival order), then advance <see cref="LastAppliedSeq"/>. Publication
    /// must happen before the counter advances, never after -- <see cref="LastAppliedSeq"/> is
    /// the signal Phase 5 uses to decide a read may proceed, so the entry it describes must
    /// already be visible by the time the counter advertises it.
    /// </summary>
    private void Apply(Op op, string key, string? value, long seq)
    {
        var newEntry = op == Op.Del ? new CacheEntry(null, seq) : new CacheEntry(value, seq);

        // AddOrUpdate's update delegate must be pure and idempotent -- ConcurrentDictionary may
        // invoke it more than once under contention. Without the seq comparison, two concurrent
        // callers on the same key could interleave such that the call holding a lower seq writes
        // after the call holding a higher seq, leaving the key stamped with a stale pair.
        _entries.AddOrUpdate(key, newEntry, (_, existing) => existing.Seq > newEntry.Seq ? existing : newEntry);

        // Forward-only compare-exchange loop: only ever moves LastAppliedSeq up, and only after
        // the entry above is already published.
        long current;
        do
        {
            current = Interlocked.Read(ref _lastAppliedSeq);
            if (seq <= current)
            {
                return;
            }
        } while (Interlocked.CompareExchange(ref _lastAppliedSeq, seq, current) != current);
    }
}
