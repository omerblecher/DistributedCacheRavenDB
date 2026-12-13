using System.Text.Json;
using DistributedCache.Protocol;
using Xunit;

namespace DistributedCache.Tests;

/// <summary>
/// Schema round-trip tests for the shared Protocol/Messages.cs types (PROTO-02).
/// These tests exercise the message schema only -- they do not depend on MessageFraming
/// (Task 3) and serialize directly via System.Text.Json using the shared ProtocolJson.Options.
/// </summary>
public class ProtocolMessageTests
{
    [Fact]
    public void CacheRequest_SetWithValue_RoundTripsThroughJsonWithAllFieldsEqual()
    {
        var original = new CacheRequest(Op.Set, "key1", "value1", Seq: 0, RequestId: 123);

        var json = JsonSerializer.Serialize(original, ProtocolJson.Options);
        var decoded = JsonSerializer.Deserialize<CacheRequest>(json, ProtocolJson.Options);

        Assert.Equal(original, decoded);
    }

    [Fact]
    public void CacheRequest_WithNullValue_RoundTripsThroughJsonWithValueStillNull()
    {
        var original = new CacheRequest(Op.Del, "key1", null, Seq: 0, RequestId: 456);

        var json = JsonSerializer.Serialize(original, ProtocolJson.Options);
        var decoded = JsonSerializer.Deserialize<CacheRequest>(json, ProtocolJson.Options);

        Assert.NotNull(decoded);
        Assert.Null(decoded!.Value);
        Assert.Equal(original, decoded);
    }

    [Fact]
    public void CacheRequest_SerializedJson_ContainsEnumNameNotInteger()
    {
        var original = new CacheRequest(Op.Set, "key1", "value1", Seq: 0, RequestId: 1);

        var json = JsonSerializer.Serialize(original, ProtocolJson.Options);

        Assert.Contains("\"Set\"", json);
        Assert.DoesNotContain("\"Op\":0", json);
    }

    [Fact]
    public void SameCacheRequestType_CarriesBothClientWriteAndReplicationOp()
    {
        // Client-facing write: Seq = 0, primary will assign it on apply.
        var clientWrite = new CacheRequest(Op.Set, "key1", "value1", Seq: 0, RequestId: 1);
        // Primary-to-replica replication op: Seq already assigned (D-02).
        var replicationOp = new CacheRequest(Op.Set, "key1", "value1", Seq: 42, RequestId: 1);

        var clientJson = JsonSerializer.Serialize(clientWrite, ProtocolJson.Options);
        var clientDecoded = JsonSerializer.Deserialize<CacheRequest>(clientJson, ProtocolJson.Options);

        var replJson = JsonSerializer.Serialize(replicationOp, ProtocolJson.Options);
        var replDecoded = JsonSerializer.Deserialize<CacheRequest>(replJson, ProtocolJson.Options);

        Assert.Equal(clientWrite, clientDecoded);
        Assert.Equal(replicationOp, replDecoded);
        Assert.Equal(0, clientDecoded!.Seq);
        Assert.Equal(42, replDecoded!.Seq);
    }

    [Fact]
    public void CacheResponse_NotFoundWithNullValue_RoundTripsWithStatusAndSeqIntact()
    {
        var original = new CacheResponse(ResponseStatus.NotFound, null, Seq: 7, RequestId: 99);

        var json = JsonSerializer.Serialize(original, ProtocolJson.Options);
        var decoded = JsonSerializer.Deserialize<CacheResponse>(json, ProtocolJson.Options);

        Assert.NotNull(decoded);
        Assert.Equal(ResponseStatus.NotFound, decoded!.Status);
        Assert.Null(decoded.Value);
        Assert.Equal(7, decoded.Seq);
        Assert.Equal(original, decoded);
    }
}
