namespace DistributedCache.Tests;

/// <summary>
/// A read-only <see cref="Stream"/> wrapping a fixed <c>byte[]</c> buffer that yields at
/// most <c>maxBytesPerRead</c> bytes per call, regardless of how many bytes the caller
/// requested or how many remain. This is the deterministic partial-read harness used by
/// MessageFramingTests to prove MessageFraming.ReadMessageAsync loops correctly across
/// many small reads (header split across reads, payload assembled across many reads).
///
/// This exists instead of Task.Delay-based timing tricks, which PITFALLS.md and CLAUDE.md
/// both call out as a source of flaky tests -- DribbleStream makes partial reads happen
/// deterministically on every run, not probabilistically under load.
/// </summary>
public sealed class DribbleStream : Stream
{
    private readonly byte[] _data;
    private readonly int _maxBytesPerRead;
    private int _position;

    public DribbleStream(byte[] data, int maxBytesPerRead)
    {
        if (maxBytesPerRead <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(maxBytesPerRead));
        }

        _data = data;
        _maxBytesPerRead = maxBytesPerRead;
        _position = 0;
    }

    public override bool CanRead => true;
    public override bool CanSeek => false;
    public override bool CanWrite => false;
    public override long Length => _data.Length;

    public override long Position
    {
        get => _position;
        set => throw new NotSupportedException();
    }

    public override int Read(byte[] buffer, int offset, int count)
    {
        var remaining = _data.Length - _position;
        if (remaining <= 0)
        {
            return 0;
        }

        var toCopy = Math.Min(Math.Min(count, _maxBytesPerRead), remaining);
        Array.Copy(_data, _position, buffer, offset, toCopy);
        _position += toCopy;
        return toCopy;
    }

    public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
    {
        var remaining = _data.Length - _position;
        if (remaining <= 0)
        {
            return ValueTask.FromResult(0);
        }

        var toCopy = Math.Min(Math.Min(buffer.Length, _maxBytesPerRead), remaining);
        _data.AsSpan(_position, toCopy).CopyTo(buffer.Span);
        _position += toCopy;
        return ValueTask.FromResult(toCopy);
    }

    public override void Flush()
    {
        // No-op: read-only stream.
    }

    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

    public override void SetLength(long value) => throw new NotSupportedException();

    public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
}
