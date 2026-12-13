using DistributedCache.Networking;
using DistributedCache.Protocol;
using Xunit;

namespace DistributedCache.Tests;

/// <summary>
/// Proves D-15/D-16 deterministically: a connection's reader loop dispatches each request to its
/// own task without awaiting the prior one (D-15), and responses are written back as they
/// complete -- possibly out of arrival order -- correlated to their caller only by
/// <see cref="CacheResponse.RequestId"/>, never by position (D-16). <see cref="NodeServer.BeforeHandle"/>
/// exists specifically so this proof can be made without any <c>Task.Delay</c>/<c>Thread.Sleep</c>
/// (RESEARCH.md Pitfall 5) -- the test gates one request's handler on a
/// <see cref="TaskCompletionSource"/> it controls, confirmed-dispatched via a second completion
/// signal, so the ordering claim never depends on wall-clock timing.
/// </summary>
[Collection("NodeCluster")]
[Trait("Category", "Integration")]
public class PipeliningTests : IClassFixture<NodeClusterFixture>
{
    private readonly NodeClusterFixture _fixture;

    public PipeliningTests(NodeClusterFixture fixture)
    {
        _fixture = fixture;
    }

    [Fact]
    public async Task TwoRequestsOnOneConnection_SlowFirst_FastSecondCompletesFirstAndEachMatchesItsOwnRequestId()
    {
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var slowDispatched = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        _fixture.Primary.BeforeHandle = async (request, ct) =>
        {
            if (request.Key == "slow")
            {
                slowDispatched.TrySetResult();
                await gate.Task.WaitAsync(ct);
            }
        };

        try
        {
            var client = await _fixture.ConnectAsync(NodePorts.Primary);
            using var deadlineGuard = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            var ct = deadlineGuard.Token;

            // 1. Start the slow request but do not await it -- it will block inside BeforeHandle
            // until the test releases `gate`.
            var slowTask = client.SetAsync("slow", "s", ct);

            // 2. A real completion signal that the server has read the slow frame and entered its
            // handler -- the ordering claim below does not depend on wall-clock timing.
            await slowDispatched.Task.WaitAsync(ct);

            // 3. The D-15/D-16 proof: a later request on the same connection is read and answered
            // while the earlier one is still in flight -- neither the reader loop nor the response
            // writer is head-of-line blocked behind it.
            var fastResponse = await client.SetAsync("fast", "f", ct);
            Assert.False(slowTask.IsCompleted);

            // 4. Release the slow handler and let it complete.
            gate.SetResult();
            var slowResponse = await slowTask;

            Assert.Equal(ResponseStatus.Ok, fastResponse.Status);
            Assert.Equal(ResponseStatus.Ok, slowResponse.Status);
            Assert.NotEqual(slowResponse.RequestId, fastResponse.RequestId);

            // Correlation proof: the fast request was applied second in wall-clock order but
            // answered first -- fastResponse.Seq matching the "fast" entry's own seq (and not the
            // "slow" entry's) proves each caller got its own response, not the wrong one by
            // position.
            Assert.True(_fixture.Primary.Store.TryGetEntry("slow", out var slowEntry));
            Assert.Equal("s", slowEntry.Value);
            Assert.Equal(slowEntry.Seq, slowResponse.Seq);

            Assert.True(_fixture.Primary.Store.TryGetEntry("fast", out var fastEntry));
            Assert.Equal("f", fastEntry.Value);
            Assert.Equal(fastEntry.Seq, fastResponse.Seq);
        }
        finally
        {
            _fixture.Primary.BeforeHandle = null;
        }
    }
}
