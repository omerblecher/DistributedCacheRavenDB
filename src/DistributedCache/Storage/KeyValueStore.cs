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
/// Two apply paths, one shared mutation core (<see cref="Apply"/>):
/// <see cref="ApplyLocal"/> is the Primary-side write that allocates its own seq;
/// <see cref="ApplyReplicated"/> is the Replica-side write that adopts a caller-supplied
/// (primary-assigned) seq and is idempotent via the single gate
/// <c>seq &lt;= LastAppliedSeq -&gt; no-op</c> (CONV-02). Because DEL writes a tombstone
/// instead of removing the key (D-11), every touched key always has a comparable entry, so
/// this one gate is correct for SET and DEL alike with no per-operation-type branching and no
/// growing "seen seq" set (ARCHITECTURE.md Anti-Pattern 4).
/// </para>
/// <para>
/// The check-then-act gate in <see cref="ApplyReplicated"/> is deliberately not synchronized
/// against a second concurrent applier -- it is safe only because the architecture guarantees
/// exactly one replication consumer applies in seq order per node (Phase 4's one
/// <c>ReplicationClient</c> per node). Do not add locking to defend against a hypothetical
/// second applier the architecture does not have; revisit this gate if that ever changes.
/// </para>
/// <para>
/// <see cref="ApplyLocal"/> serializes seq allocation together with publish-and-advance under
/// one narrow lock (see <see cref="_applyLocalLock"/>) -- this is the only lock in the file, it
/// guards a pure in-memory critical section with no I/O inside it, and it is never held across
/// a socket write (PITFALLS Pitfall 4 is about the latter, not about locks in general).
/// <see cref="ApplyReplicated"/> still mutates lock-free via
/// <see cref="ConcurrentDictionary{TKey,TValue}.AddOrUpdate"/> plus <see cref="Interlocked"/>,
/// which remains safe because exactly one replication consumer applies per node.
/// </para>
/// </summary>
public sealed class KeyValueStore
{
    private readonly ConcurrentDictionary<string, CacheEntry> _entries = new();

    /// <summary>
    /// Guards <see cref="ApplyLocal"/>'s "allocate the next seq, then publish it" sequence as
    /// one atomic unit. Without this, two concurrent <c>ApplyLocal</c> callers writing different
    /// keys could interleave such that <see cref="LastAppliedSeq"/> advances past a seq whose
    /// entry has not been published yet, breaking the "every seq &lt;= LastAppliedSeq is already
    /// visible" invariant this property documents. The critical section is pure in-memory work
    /// (no I/O, no network, no awaits), so this lock is never held across a socket write.
    /// </summary>
    private readonly object _applyLocalLock = new();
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

        // Allocation and publish-and-advance must happen as one atomic unit (see
        // _applyLocalLock) -- otherwise a slower caller holding a lower seq can still be
        // publishing its entry after a faster caller with a higher seq has already advanced
        // LastAppliedSeq past it.
        lock (_applyLocalLock)
        {
            var seq = ++_seqAllocator;
            Apply(op, key, value, seq);
            return seq;
        }
    }

    /// <summary>
    /// Replica-side write: applies a caller-supplied seq idempotently. Returns false (no-op)
    /// when <paramref name="seq"/> is at or below <see cref="LastAppliedSeq"/> -- the single
    /// comparison that makes re-delivery of an already-applied operation safe for SET and DEL
    /// alike (CONV-02, PITFALLS Pitfall 7).
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Thrown for <see cref="Op.Get"/>.</exception>
    public bool ApplyReplicated(Op op, string key, string? value, long seq)
    {
        if (op == Op.Get)
        {
            throw new ArgumentOutOfRangeException(nameof(op), op, "Op.Get is not a write and cannot be applied.");
        }

        if (seq <= LastAppliedSeq)
        {
            return false;
        }

        Apply(op, key, value, seq);
        return true;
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
