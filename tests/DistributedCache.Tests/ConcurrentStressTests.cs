using DistributedCache.Networking;
using DistributedCache.Protocol;
using DistributedCache.Storage;
using Xunit;

namespace DistributedCache.Tests;

/// <summary>
/// Proves ROADMAP Phase 6 Success Criterion 1 ("a concurrent SET/GET/DEL stress test driving
/// all three nodes simultaneously from multiple client tasks passes with no data races, no lost
/// writes, and no deadlocks") and the "concurrent cross-node access" leg of TEST-02. Every other
/// integration fact in this suite is a sequential <c>for</c> + <c>await</c> loop on a single
/// connection; the only existing concurrency fact
/// (<c>KeyValueStoreConcurrencyTests.ConcurrentApplyAndRead_UnderParallelLoad_LosesNoWritesAndTearsNoPairs</c>)
/// is in-process store-level with no sockets at all. This is the first fact that drives several
/// genuinely concurrent client tasks against all three nodes over real loopback TCP at once.
///
/// <para>
/// No-sleep contract: this class, like every sibling integration class, never uses
/// <c>Thread.Sleep</c>/<c>Task.Delay</c> to simulate load or to "let replication catch up". The
/// <see cref="CancellationTokenSource"/> below is a deadlock guard only; the only real
/// synchronization primitives used are awaiting the actual client calls and
/// <see cref="KeyValueStore.WaitForAppliedSeqAsync"/> (CLAUDE.md "What NOT to Use").
/// </para>
/// </summary>
[Collection("NodeCluster")]
[Trait("Category", "Integration")]
public class ConcurrentStressTests : IClassFixture<NodeClusterFixture>
{
    // Inside CONTEXT.md D-43's 20-50 band: enough concurrent connections to interleave
    // KeyValueStore's _applyLocalLock and both replication channels without flaking on a
    // loopback-in-one-process cluster.
    private const int StressTaskCount = 24;

    // 24 x 12 x 2 = 576 concurrent writes plus tombstone ops: a real race window on the shared
    // keys while staying far enough under NodeServer.ReadYourWritesTimeout (1000ms) that in-run
    // replica GETs do not flake into NotCaughtUp.
    private const int IterationsPerTask = 12;

    // 24 tasks over 4 contended keys means ~6 tasks racing each single ConcurrentDictionary
    // entry, which is what proves STORE-01's no-data-races claim.
    private const int SharedKeyCount = 4;

    // Deadlock guard only, deliberately generous (sibling classes use 15-30s for far less work);
    // its only job is to fail fast on a genuine deadlock, never to bound real work.
    private static readonly TimeSpan DeadlockGuard = TimeSpan.FromSeconds(60);

    private readonly NodeClusterFixture _fixture;

    public ConcurrentStressTests(NodeClusterFixture fixture)
    {
        _fixture = fixture;
    }

    [Fact]
    public async Task ConcurrentClientsAcrossAllNodes_LoseNoWritesAndConvergeWithoutDeadlock()
    {
        using var cts = new CancellationTokenSource(DeadlockGuard); // Deadlock guard only.

        // Connection phase: strictly sequential on this thread, BEFORE any fan-out.
        // NodeClusterFixture._clients is a plain List<CacheClient>; ConnectAsync is not safe to
        // call concurrently from multiple tasks, so every connection this fact needs is opened
        // here first.
        var writers = new CacheClient[StressTaskCount];
        var readers = new CacheClient[StressTaskCount];

        for (var t = 0; t < StressTaskCount; t++)
        {
            // Per D-43, every SET/DEL in this fact targets the Primary only -- never a Replica.
            writers[t] = await _fixture.ConnectAsync(NodePorts.Primary);

            var readerPort = (t % 3) switch
            {
                0 => NodePorts.Primary,
                1 => NodePorts.ReplicaB,
                _ => NodePorts.ReplicaC,
            };
            readers[t] = await _fixture.ConnectAsync(readerPort);
        }

        // Fan-out: StressTaskCount tasks, each driving its own writer/reader pair concurrently.
        var tasks = new List<Task>(StressTaskCount);
        for (var t = 0; t < StressTaskCount; t++)
        {
            var taskIndex = t; // capture
            tasks.Add(Task.Run(async () =>
            {
                var writer = writers[taskIndex];
                var reader = readers[taskIndex];

                for (var i = 0; i < IterationsPerTask; i++)
                {
                    var disjointKey = $"stress-{taskIndex}-{i}";
                    var disjointValue = $"v-{taskIndex}-{i}";
                    var setResponse = await writer.SetAsync(disjointKey, disjointValue, cts.Token);
                    Assert.Equal(ResponseStatus.Ok, setResponse.Status);

                    var sharedKey = $"stress-shared-{i % SharedKeyCount}";
                    var sharedValue = $"t{taskIndex}-i{i}";
                    var sharedResponse = await writer.SetAsync(sharedKey, sharedValue, cts.Token);
                    Assert.Equal(ResponseStatus.Ok, sharedResponse.Status);

                    // D-34 cross-connection read-your-writes token propagation: reader may be a
                    // different connection (and possibly a different node) than writer, so the
                    // token earned by the write above must be carried across the connection
                    // boundary explicitly -- never via a sleep or a polling loop.
                    reader.RecordWrittenSeq(setResponse.Seq);
                    var getResponse = await reader.GetAsync(disjointKey, cts.Token);
                    Assert.Equal(ResponseStatus.Ok, getResponse.Status);
                    Assert.Equal(disjointValue, getResponse.Value);

                    if (i % 4 == 3)
                    {
                        // Dedicated tombstone key family so this never collides with the
                        // disjoint-key exact-value check below.
                        var tombKey = $"stress-tomb-{taskIndex}-{i}";
                        var tombValue = $"tomb-{taskIndex}-{i}";
                        var tombSetResponse = await writer.SetAsync(tombKey, tombValue, cts.Token);
                        Assert.Equal(ResponseStatus.Ok, tombSetResponse.Status);

                        var delResponse = await writer.DelAsync(tombKey, cts.Token);
                        Assert.Equal(ResponseStatus.Ok, delResponse.Status);
                    }
                }
            }, cts.Token));
        }

        // Join without short-circuiting on the first fault -- D-44.3 wants every faulting task
        // diagnosable, not just the earliest.
        await Task.WhenAll(tasks).ContinueWith(_ => { }, TaskContinuationOptions.ExecuteSynchronously);

        // Reaching this assertion at all -- rather than hanging until the deadlock guard fires --
        // is D-44.1's no-deadlock proof. A cancelled (deadlock-guard-tripped) task fails just as
        // loudly as a faulted one.
        Assert.All(tasks, t => Assert.True(t.IsCompletedSuccessfully, t.Exception?.ToString() ?? t.Status.ToString()));

        // Convergence barrier: the only sanctioned wait, never a polling or sleep loop.
        var finalSeq = _fixture.Primary.Store.LastAppliedSeq;
        await _fixture.ReplicaB.Store.WaitForAppliedSeqAsync(finalSeq, cts.Token);
        await _fixture.ReplicaC.Store.WaitForAppliedSeqAsync(finalSeq, cts.Token);

        KeyValueStore[] stores = { _fixture.Primary.Store, _fixture.ReplicaB.Store, _fixture.ReplicaC.Store };

        // D-44.2 disjoint + tombstones: every disjoint key resolves to its exact expected value
        // on all three stores; every tombstone key resolves to a present entry with a null value
        // (a DEL in this store is a tombstone, not a removal) on all three stores.
        for (var t = 0; t < StressTaskCount; t++)
        {
            for (var i = 0; i < IterationsPerTask; i++)
            {
                var disjointKey = $"stress-{t}-{i}";
                var expectedValue = $"v-{t}-{i}";
                foreach (var store in stores)
                {
                    Assert.True(store.TryGetEntry(disjointKey, out var entry));
                    Assert.Equal(expectedValue, entry.Value);
                }

                if (i % 4 == 3)
                {
                    var tombKey = $"stress-tomb-{t}-{i}";
                    foreach (var store in stores)
                    {
                        Assert.True(store.TryGetEntry(tombKey, out var tombEntry));
                        Assert.Null(tombEntry.Value);
                    }
                }
            }
        }

        // D-44.4 shared: KeyValueStore.Apply publishes last-writer-wins by seq rather than by
        // arrival order, which is exactly why three independently-ordered appliers land on the
        // same (value, seq) pair for every contended key.
        for (var k = 0; k < SharedKeyCount; k++)
        {
            var sharedKey = $"stress-shared-{k}";
            Assert.True(_fixture.Primary.Store.TryGetEntry(sharedKey, out var onPrimary));
            Assert.True(_fixture.ReplicaB.Store.TryGetEntry(sharedKey, out var onB));
            Assert.True(_fixture.ReplicaC.Store.TryGetEntry(sharedKey, out var onC));

            Assert.Equal(onPrimary.Value, onB.Value);
            Assert.Equal(onPrimary.Seq, onB.Seq);
            Assert.Equal(onPrimary.Value, onC.Value);
            Assert.Equal(onPrimary.Seq, onC.Seq);
        }

        // D-44.3 (no faulted tasks): already covered above by Assert.All on every task plus the
        // per-response Ok assertion inside each task -- no redundant assertion needed here.
    }
}
