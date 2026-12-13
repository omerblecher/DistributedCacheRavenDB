using System.Buffers.Binary;
using DistributedCache.Protocol;
using Xunit;

namespace DistributedCache.Tests;

/// <summary>
/// Proves MessageFraming's length-prefixed framing is correct under partial reads,
/// coalesced/back-to-back frames, and hostile length prefixes (PROTO-01). See
/// .planning/research/PITFALLS.md Pitfall 1 (one Send != one Receive) and Pitfall 2
/// (endianness/signedness/off-by-one in the length prefix) for the failure modes these
/// tests exist to catch.
///
/// Uses DribbleStream (not Task.Delay/Thread.Sleep) as the deterministic partial-read
/// harness -- timing-based synchronization in tests is explicitly disallowed by
/// CLAUDE.md and PITFALLS.md.
/// </summary>
public class MessageFramingTests
{
    private static CacheRequest SampleRequest(string key = "key1", string? value = "value1", long seq = 0, long requestId = 1)
        => new(Op.Set, key, value, seq, requestId);

    [Fact]
    public async Task WriteThenRead_SingleMessage_RoundTripsThroughMemoryStream()
    {
        var original = SampleRequest();
        using var stream = new MemoryStream();

        await MessageFraming.WriteMessageAsync(stream, original, CancellationToken.None);
        stream.Position = 0;
        var decoded = await MessageFraming.ReadMessageAsync<CacheRequest>(stream, CancellationToken.None);

        Assert.Equal(original, decoded);
    }

    [Fact]
    public async Task Read_ThreeFramesWrittenBackToBackBeforeAnyRead_DecodeAsThreeMessagesInOrder()
    {
        var first = SampleRequest(key: "a", requestId: 1);
        var second = SampleRequest(key: "b", requestId: 2);
        var third = SampleRequest(key: "c", requestId: 3);

        using var stream = new MemoryStream();
        await MessageFraming.WriteMessageAsync(stream, first, CancellationToken.None);
        await MessageFraming.WriteMessageAsync(stream, second, CancellationToken.None);
        await MessageFraming.WriteMessageAsync(stream, third, CancellationToken.None);
        stream.Position = 0;

        var decodedFirst = await MessageFraming.ReadMessageAsync<CacheRequest>(stream, CancellationToken.None);
        var decodedSecond = await MessageFraming.ReadMessageAsync<CacheRequest>(stream, CancellationToken.None);
        var decodedThird = await MessageFraming.ReadMessageAsync<CacheRequest>(stream, CancellationToken.None);

        Assert.Equal(first, decodedFirst);
        Assert.Equal(second, decodedSecond);
        Assert.Equal(third, decodedThird);
    }

    [Fact]
    public async Task Read_WhenStreamYieldsOneByteAtATime_DecodesEveryFrameIntact()
    {
        var first = SampleRequest(key: "a", requestId: 1);
        var second = SampleRequest(key: "b", requestId: 2);

        using var writeBuffer = new MemoryStream();
        await MessageFraming.WriteMessageAsync(writeBuffer, first, CancellationToken.None);
        await MessageFraming.WriteMessageAsync(writeBuffer, second, CancellationToken.None);
        var bytes = writeBuffer.ToArray();

        var dribble = new DribbleStream(bytes, maxBytesPerRead: 1);

        var decodedFirst = await MessageFraming.ReadMessageAsync<CacheRequest>(dribble, CancellationToken.None);
        var decodedSecond = await MessageFraming.ReadMessageAsync<CacheRequest>(dribble, CancellationToken.None);

        Assert.Equal(first, decodedFirst);
        Assert.Equal(second, decodedSecond);
    }

    [Fact]
    public async Task WriteThenRead_LargePayloadThroughChunkedReads_RoundTrips()
    {
        var largeValue = new string('x', 256 * 1024); // ~256 KB
        var original = SampleRequest(value: largeValue);

        using var writeBuffer = new MemoryStream();
        await MessageFraming.WriteMessageAsync(writeBuffer, original, CancellationToken.None);
        var bytes = writeBuffer.ToArray();

        var dribble = new DribbleStream(bytes, maxBytesPerRead: 4096);
        var decoded = await MessageFraming.ReadMessageAsync<CacheRequest>(dribble, CancellationToken.None);

        Assert.Equal(original, decoded);
    }

    [Fact]
    public async Task Read_LengthPrefixAboveMaxFrameBytes_ThrowsProtocolException()
    {
        var header = new byte[4];
        BinaryPrimitives.WriteInt32BigEndian(header, MessageFraming.MaxFrameBytes + 1);
        using var stream = new MemoryStream(header);

        await Assert.ThrowsAsync<ProtocolException>(
            () => MessageFraming.ReadMessageAsync<CacheRequest>(stream, CancellationToken.None));
    }

    [Fact]
    public async Task Read_NegativeLengthPrefix_ThrowsProtocolException()
    {
        var header = new byte[4];
        BinaryPrimitives.WriteInt32BigEndian(header, -1);
        using var stream = new MemoryStream(header);

        await Assert.ThrowsAsync<ProtocolException>(
            () => MessageFraming.ReadMessageAsync<CacheRequest>(stream, CancellationToken.None));
    }

    [Fact]
    public async Task Read_ZeroLengthPrefix_ThrowsProtocolException()
    {
        var header = new byte[4];
        BinaryPrimitives.WriteInt32BigEndian(header, 0);
        using var stream = new MemoryStream(header);

        await Assert.ThrowsAsync<ProtocolException>(
            () => MessageFraming.ReadMessageAsync<CacheRequest>(stream, CancellationToken.None));
    }

    [Fact]
    public async Task Read_CleanEndOfStreamBeforeAnyHeaderByte_ReturnsNull()
    {
        using var stream = new MemoryStream(Array.Empty<byte>());

        var result = await MessageFraming.ReadMessageAsync<CacheRequest>(stream, CancellationToken.None);

        Assert.Null(result);
    }

    [Fact]
    public async Task Read_TruncatedPayload_ThrowsEndOfStreamException()
    {
        using var writeBuffer = new MemoryStream();
        await MessageFraming.WriteMessageAsync(writeBuffer, SampleRequest(), CancellationToken.None);
        var fullBytes = writeBuffer.ToArray();

        // Keep the full 4-byte header (declares the real payload length) but truncate the payload.
        var truncated = fullBytes[..(4 + 2)];
        using var stream = new MemoryStream(truncated);

        await Assert.ThrowsAsync<EndOfStreamException>(
            () => MessageFraming.ReadMessageAsync<CacheRequest>(stream, CancellationToken.None));
    }
}
