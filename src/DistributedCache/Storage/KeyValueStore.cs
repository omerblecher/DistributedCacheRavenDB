using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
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
/// One Primary-applied write, recorded in the op log (D-26) so an independent per-replica
/// follower can walk the log forward from its own cursor and receive every applied op, in seq
/// order, with no gaps. Carries the full op (not just the resulting value) because a follower
/// needs to know what happened -- <see cref="Op"/> and <see cref="Key"/> -- not merely what the
/// key's current state now is; <see cref="Value"/> is null for <see cref="Protocol.Op.Del"/>
/// (D-03/D-11), same convention as <see cref="CacheEntry"/>.
/// </summary>
public readonly record struct ReplicatedOp(Op Op, string Key, string? Value, long Seq);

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
    /// Seq-keyed, append-only op log of every write <see cref="ApplyLocal"/> has applied (D-26).
    /// <see cref="ConcurrentDictionary{TKey,TValue}"/>, not <c>List&lt;ReplicatedOp&gt;</c> --
    /// a list's internal array can resize mid-<c>Add</c>, handing a concurrent reader a torn or
    /// stale backing array; a dictionary keyed by seq gives the same O(1) append+lookup with
    /// documented concurrent-read-during-write safety (RESEARCH.md Pitfall 1). Deliberately not
    /// appended to by <see cref="ApplyReplicated"/> -- this log is the Primary's record of its
    /// own locally-applied writes, and a Replica re-logging what it received would serve no
    /// Phase 3 consumer.
    /// </summary>
    private readonly ConcurrentDictionary<long, ReplicatedOp> _opLog = new();

    /// <summary>
    /// Broadcast "a write was applied" signal (D-26), fired from every path out of
    /// <see cref="Apply"/> -- including the no-op early-exit when a lower/equal seq lands --
    /// so a caught-up follower parked in <see cref="FollowFromAsync"/>/
    /// <see cref="WaitForAppliedSeqAsync"/> wakes as soon as the next write lands, with no
    /// polling. Each fire replaces this field with a fresh, not-yet-completed instance and
    /// completes the old one, which wakes every follower currently awaiting it in one call --
    /// unlike <see cref="SemaphoreSlim.Release()"/>, which wakes exactly one waiter per call and
    /// cannot broadcast to an unknown/growing number of followers.
    /// <see cref="TaskCreationOptions.RunContinuationsAsynchronously"/> is mandatory: without
    /// it, a follower's continuation runs inline on whichever thread completes this TCS, which
    /// for <see cref="ApplyLocal"/> is a thread still holding <see cref="_applyLocalLock"/>
    /// (RESEARCH.md Pitfall 3) -- that would let one follower's continuation stall every other
    /// write on the Primary.
    /// </summary>
    private volatile TaskCompletionSource<bool> _appliedSignal =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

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

            // D-26/T-03-03: the op-log append must happen BEFORE Apply(...) advances
            // LastAppliedSeq, never after. LastAppliedSeq is read by followers outside this
            // lock; if the append happened second, a follower could observe
            // LastAppliedSeq == seq while _opLog[seq] is not yet published and silently skip
            // that op -- a dropped replicated write. This is the one place this method
            // deviates from a naive "apply, then log" ordering.
            _opLog[seq] = new ReplicatedOp(op, key, value, seq);
            Apply(op, key, value, seq);
            return seq;
        }
    }

    /// <summary>
    /// Replica-side write: applies a caller-supplied seq idempotently. Returns false (no-op)
    /// when <paramref name="seq"/> is at or below <see cref="LastAppliedSeq"/> -- the single
    /// comparison that makes re-delivery of an already-applied operation safe for SET and DEL
    /// alike (CONV-02, PITFALLS Pitfall 7). Deliberately does NOT append to <see cref="_opLog"/>
    /// -- the op log is the Primary's record of its own locally-applied writes (D-26); a
    /// Replica re-logging what it received would serve no Phase 3 consumer. It still routes
    /// through the shared <see cref="Apply"/> core, so it fires <see cref="_appliedSignal"/>
    /// just like <see cref="ApplyLocal"/> does -- this is what makes a Replica's own
    /// <see cref="WaitForAppliedSeqAsync"/> wake on writes it received via replication.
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
    /// already be visible by the time the counter advertises it. Fires
    /// <see cref="_appliedSignal"/> on every path out of this method, including the no-op
    /// early-exit when <paramref name="seq"/> is at or below the current value -- a redundant
    /// wake-up is harmless, but a skipped one is a lost-wakeup hang for a parked follower
    /// (RESEARCH.md Pitfall 2).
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
                break;
            }
        } while (Interlocked.CompareExchange(ref _lastAppliedSeq, seq, current) != current);

        // Replaceable-instance broadcast: swap in a fresh, not-yet-completed TCS before
        // completing the old one, so no awaiter can ever observe a gap between "signal
        // replaced" and "signal completed". Pure in-memory, synchronous, no I/O -- safe to call
        // from inside ApplyLocal's lock (RESEARCH.md Pitfall 3).
        Interlocked.Exchange(ref _appliedSignal, new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously))
            .TrySetResult(true);
    }

    /// <summary>
    /// Lets an independent follower (one per replica, D-26) walk the op log forward from its
    /// own cursor, in seq order, with no gaps and no polling -- parking on
    /// <see cref="_appliedSignal"/> when caught up and waking as soon as the next write lands.
    /// <paramref name="fromSeqExclusive"/> is the last seq this follower has already consumed
    /// (pass <c>0</c> to start from the very beginning of the log).
    ///
    /// <para>
    /// Check -&gt; snapshot -&gt; re-check -&gt; await ordering (RESEARCH.md Pitfall 2, the
    /// lost-wakeup guard): <see cref="_appliedSignal"/> is captured into a local only after the
    /// catch-up check finds nothing left to drain, and the catch-up condition is re-checked
    /// against <see cref="LastAppliedSeq"/> before awaiting that local -- otherwise a write
    /// landing between the first check and the snapshot would complete a different (newer)
    /// signal instance than the one this follower ends up awaiting, and it would hang until the
    /// next write after that instead of the one it just missed.
    /// </para>
    /// <para>
    /// <see cref="EnumeratorCancellationAttribute"/> is required on <paramref name="ct"/> for an
    /// <c>async IAsyncEnumerable&lt;T&gt;</c> method -- omitting it silently breaks cancellation
    /// propagation through <c>await foreach</c>.
    /// </para>
    /// </summary>
    public async IAsyncEnumerable<ReplicatedOp> FollowFromAsync(
        long fromSeqExclusive, [EnumeratorCancellation] CancellationToken ct)
    {
        var cursor = fromSeqExclusive;

        while (true)
        {
            while (cursor < LastAppliedSeq)
            {
                var next = cursor + 1;

                // T-03-03: never skip a cursor position. With ApplyLocal's append-before-Apply
                // ordering, _opLog[next] is always published before LastAppliedSeq can reach
                // `next`, so this miss is unreachable in practice -- but silently continuing
                // past it (or yielding a default value) would be a dropped replicated write,
                // the one failure mode this method must never have. Re-await the current signal
                // and retry the same `next` instead.
                if (!_opLog.TryGetValue(next, out var op))
                {
                    await _appliedSignal.Task.WaitAsync(ct).ConfigureAwait(false);
                    continue;
                }

                cursor = next;
                yield return op;
            }

            var signal = _appliedSignal; // snapshot BEFORE the final re-check (lost-wakeup guard)
            if (cursor >= LastAppliedSeq)
            {
                await signal.Task.WaitAsync(ct).ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    /// Deterministic "this store has applied up to <paramref name="seq"/>" completion signal
    /// (D-26) -- the primitive Phase 3's socket tests await instead of <c>Task.Delay</c>, and
    /// the one <see cref="DistributedCache.Networking.NodeServer"/>'s <c>HandleAsync</c> awaits
    /// on the <see cref="Protocol.Op.Get"/> path when a request carries a nonzero read token,
    /// bounded by <see cref="DistributedCache.Networking.NodeServer.ReadYourWritesTimeout"/> --
    /// reused unmodified by Phase 5 exactly as intended (RYW-02). Returns immediately if already
    /// caught up; otherwise parks using the same check -&gt; snapshot -&gt; re-check -&gt; await
    /// ordering as <see cref="FollowFromAsync"/> (RESEARCH.md Pitfall 2). Completes on a write
    /// applied via either <see cref="ApplyLocal"/> or <see cref="ApplyReplicated"/>, since both
    /// route through the shared <see cref="Apply"/> core that fires <see cref="_appliedSignal"/>.
    /// </summary>
    public async Task WaitForAppliedSeqAsync(long seq, CancellationToken ct)
    {
        while (LastAppliedSeq < seq)
        {
            var signal = _appliedSignal; // snapshot BEFORE the final re-check (lost-wakeup guard)
            if (LastAppliedSeq < seq)
            {
                await signal.Task.WaitAsync(ct).ConfigureAwait(false);
            }
        }
    }
}
