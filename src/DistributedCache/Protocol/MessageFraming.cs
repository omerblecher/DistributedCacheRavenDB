using System.Buffers.Binary;
using System.Text.Json;

namespace DistributedCache.Protocol;

/// <summary>
/// Thrown when a frame is malformed (hostile/corrupt length prefix, or JSON payload that
/// fails to deserialize into the expected type). Distinct from <see cref="EndOfStreamException"/>,
/// which signals a truncated frame rather than a malformed one.
/// </summary>
public sealed class ProtocolException : Exception
{
    public ProtocolException(string message) : base(message) { }
}

/// <summary>
/// Length-prefixed message framing over any <see cref="Stream"/> (PROTO-01, D-06).
///
/// <para>
/// <b>Frame layout:</b> <c>[4-byte big-endian Int32 payload length][payload]</c>. The length
/// is the UTF-8 JSON payload byte count and does NOT include the 4 header bytes. Off-by-four
/// here is PITFALLS.md Pitfall 2's named failure mode -- writer and reader must agree, so both
/// sides go through this one module.
/// </para>
/// <para>
/// TCP is a byte stream with no message boundaries: a single <c>Read</c>/<c>ReadAsync</c>
/// call can return fewer bytes than requested, and multiple writes can arrive coalesced into
/// one read (PITFALLS.md Pitfall 1). This module always loops via <see cref="Stream.ReadExactlyAsync(Memory{byte}, CancellationToken)"/>
/// rather than trusting a single read to return a whole header or payload.
/// </para>
/// </summary>
public static class MessageFraming
{
    /// <summary>
    /// Maximum accepted payload length in bytes (D-07 guard). 4 MiB: the largest plausible
    /// single cache value in this assignment is orders of magnitude smaller, so this fails
    /// fast on a corrupt/hostile length prefix while never rejecting legitimate traffic.
    /// </summary>
    public const int MaxFrameBytes = 4 * 1024 * 1024;

    /// <summary>
    /// Width of the length-prefix header, in bytes. Tied to <see cref="int"/> via <c>sizeof(int)</c>
    /// rather than the literal 4, since that is exactly what <see cref="BinaryPrimitives.WriteInt32BigEndian"/>
    /// and <see cref="BinaryPrimitives.ReadInt32BigEndian"/> read/write.
    /// </summary>
    private const int HeaderLengthBytes = sizeof(int);

    /// <summary>
    /// Number of header bytes read via the plain clean-EOF probe <c>ReadAsync</c> before the
    /// remainder of the header is read with <c>ReadExactlyAsync</c>.
    /// </summary>
    private const int HeaderProbeBytes = 1;

    /// <summary>
    /// Remaining header bytes read after the EOF probe. Derived from <see cref="HeaderLengthBytes"/>
    /// and <see cref="HeaderProbeBytes"/> so the 1/3 split can never drift out of sync with the
    /// prefix width.
    /// </summary>
    private const int HeaderRemainderBytes = HeaderLengthBytes - HeaderProbeBytes;

    public static async Task WriteMessageAsync<T>(Stream stream, T message, CancellationToken ct)
    {
        var payload = JsonSerializer.SerializeToUtf8Bytes(message, ProtocolJson.Options);

        if (payload.Length > MaxFrameBytes)
        {
            throw new ProtocolException(
                $"Message payload of {payload.Length} bytes exceeds MaxFrameBytes ({MaxFrameBytes}).");
        }

        // One buffer, one WriteAsync call: a single logical write operation per message,
        // which matters in Phase 3 where one dedicated task per replica socket is the only
        // writer on that socket. No ArrayPool buffer pooling -- not worth the complexity at
        // this scale (PITFALLS.md Performance Traps); considered and deliberately skipped.
        var frame = new byte[HeaderLengthBytes + payload.Length];
        BinaryPrimitives.WriteInt32BigEndian(frame.AsSpan(0, HeaderLengthBytes), payload.Length);
        payload.AsSpan().CopyTo(frame.AsSpan(HeaderLengthBytes));

        await stream.WriteAsync(frame, ct).ConfigureAwait(false);
    }

    public static async Task<T?> ReadMessageAsync<T>(Stream stream, CancellationToken ct) where T : class
    {
        var header = new byte[HeaderLengthBytes];

        // Distinguish clean EOF (peer closed between messages -- normal, return null) from a
        // truncated header (abnormal -- surface as EndOfStreamException). ReadExactlyAsync
        // throws EndOfStreamException for both cases, so the first header byte is read with a
        // plain ReadAsync: a 0-byte result there means "nothing at all arrived," which is the
        // only case that is not an error.
        var firstByteRead = await stream.ReadAsync(header.AsMemory(0, HeaderProbeBytes), ct).ConfigureAwait(false);
        if (firstByteRead == 0)
        {
            return null;
        }

        await stream.ReadExactlyAsync(header.AsMemory(HeaderProbeBytes, HeaderRemainderBytes), ct).ConfigureAwait(false);

        var length = BinaryPrimitives.ReadInt32BigEndian(header);

        // Guard must precede the payload allocation (D-07) -- a corrupt or hostile prefix
        // must fail fast instead of forcing a multi-gigabyte allocation.
        if (length <= 0 || length > MaxFrameBytes)
        {
            throw new ProtocolException(
                $"Frame length prefix {length} is outside the valid range (1..{MaxFrameBytes}).");
        }

        var payload = new byte[length];
        await stream.ReadExactlyAsync(payload, ct).ConfigureAwait(false);

        try
        {
            var message = JsonSerializer.Deserialize<T>(payload, ProtocolJson.Options);
            if (message is null)
            {
                throw new ProtocolException("Deserialized message payload was null.");
            }

            return message;
        }
        catch (JsonException ex)
        {
            throw new ProtocolException($"Failed to deserialize frame payload: {ex.Message}");
        }
    }
}
