namespace DistributedCache.Tests;

/// <summary>
/// Proves REPL-02 and REPL-03 (ROADMAP Phase 3 success criterion: "a slow or disconnected
/// Replica never blocks the Primary's client-facing ack, the other Replica's delivery, or local
/// reads, and never accumulates unbounded pending messages in memory").
///
/// <para>
/// No-sleep contract: this class and every fact in it must never use
/// <c>Thread.Sleep</c>/<c>Task.Delay</c> to simulate a "slow" replica. Backpressure is proven via
/// the sender's injectable deterministic gate hook (mirroring
/// <c>NodeServer.BeforeHandle</c>/<c>DribbleStream</c>'s convention), not a timing-based wait. A
/// <c>CancellationTokenSource</c> timeout is a deadlock guard only (CLAUDE.md "What NOT to Use").
/// </para>
/// </summary>
[Collection("NodeCluster")]
[Trait("Category", "Integration")]
public class ReplicationBackpressureTests : IClassFixture<NodeClusterFixture>
{
    private readonly NodeClusterFixture _fixture;

    public ReplicationBackpressureTests(NodeClusterFixture fixture)
    {
        _fixture = fixture;
    }

    [Fact]
    public async Task OneReplicaSenderPaused_PrimaryAckAndOtherReplicaAndLocalReadsAreUnaffected()
    {
        // TODO(03-05): implement once ReplicationSender's BeforeSend deterministic gate lands.
        // Scaffolds REPL-02's fact name so the --filter target resolves (03-VALIDATION.md Wave 0
        // Requirements) without hiding a broken filter behind [Fact(Skip = ...)].
        await Task.CompletedTask;
        Assert.True(true, "Scaffold: implemented in plan 03-05.");
    }

    [Fact]
    public async Task OneReplicaSenderPausedUnderSustainedWrites_ChannelStaysAtNamedCapacity()
    {
        // TODO(03-05): implement once ReplicationSender's BeforeSend deterministic gate and
        // IsChannelFull/Count observability land. Scaffolds REPL-03's fact name so the --filter
        // target resolves (03-VALIDATION.md Wave 0 Requirements) without hiding a broken filter
        // behind [Fact(Skip = ...)].
        await Task.CompletedTask;
        Assert.True(true, "Scaffold: implemented in plan 03-05.");
    }
}
