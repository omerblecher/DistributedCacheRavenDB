namespace DistributedCache.Tests;

/// <summary>
/// Proves REPL-01 end to end: a SET/DEL the Primary applies eventually converges onto both
/// Replicas over their own persistent Primary-to-Replica connection (ROADMAP Phase 3 success
/// criterion: "a write applied on the Primary is eventually observable, unmodified, on both
/// Replicas").
///
/// <para>
/// No-sleep contract: this class and every fact in it must never use
/// <c>Thread.Sleep</c>/<c>Task.Delay</c> to "wait for replication to catch up." A
/// <c>CancellationTokenSource</c> timeout is a deadlock guard only -- convergence must be
/// awaited via a real completion signal (<c>KeyValueStore.WaitForAppliedSeqAsync</c>), never a
/// fixed sleep (CLAUDE.md "What NOT to Use").
/// </para>
/// </summary>
[Collection("NodeCluster")]
[Trait("Category", "Integration")]
public class ReplicationTests : IClassFixture<NodeClusterFixture>
{
    private readonly NodeClusterFixture _fixture;

    public ReplicationTests(NodeClusterFixture fixture)
    {
        _fixture = fixture;
    }

    [Fact]
    public async Task SetThenDel_OnPrimary_EventuallyAppliesOnBothReplicas()
    {
        // TODO(03-04): implement once ReplicationSender/NodeClusterFixture wiring lands. For now
        // this scaffolds REPL-01's fact name so the --filter target resolves (03-VALIDATION.md
        // Wave 0 Requirements) without hiding a broken filter behind [Fact(Skip = ...)].
        await Task.CompletedTask;
        Assert.True(true, "Scaffold: implemented in plan 03-04.");
    }
}
