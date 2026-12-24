using System.Buffers;
using System.Buffers.Binary;

namespace Cntryl.Fitz;

// A single receive loop owns this reader. A new connection gets a fresh reader, so bytes
// read ahead of the current frame can never reach a later session.
sealed class TcpFrameReader(Stream stream, int maxFrameSize)
{
    const int BufferSize = 16 * 1024;
    const string TruncatedFrame = "Connection closed in the middle of a frame.";

    readonly byte[] _buffer = new byte[BufferSize];
    int _start;
    int _end;

    internal Stream Stream { get; } = stream;

    internal async ValueTask<PooledFrame> ReadAsync(CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();

        byte[]? payload = null;
        var frameLength = 0;

        try
        {
            while (_end - _start < TcpTransport.PrefixSize)
            {
                // Preserve a prefix split across reads. At most three bytes need moving.
                var remaining = _end - _start;

                if (remaining > 0)
                    _buffer.AsSpan(_start, remaining).CopyTo(_buffer);

                _start = 0;
                _end = remaining;
                var read = await Stream.ReadAsync(_buffer.AsMemory(remaining), ct).ConfigureAwait(false);

                if (read == 0)
                {
                    if (remaining > 0)
                        throw new EndOfStreamException(TruncatedFrame);

                    return PooledFrame.Closed;
                }

                _end += read;
            }

            var length = BinaryPrimitives.ReadUInt32BigEndian(_buffer.AsSpan(_start, TcpTransport.PrefixSize));
            Consume(TcpTransport.PrefixSize);

            if (length > int.MaxValue)
                throw new ProtocolException($"TCP frame length {length} cannot be represented by this client.");

            if (length > maxFrameSize)
                throw new ProtocolException($"TCP frame length {length} exceeds max frame size {maxFrameSize}.");

            if (length == 0)
                return PooledFrame.Empty;

            frameLength = (int)length;
            payload = ArrayPool<byte>.Shared.Rent(frameLength);
            var copied = Math.Min(frameLength, _end - _start);
            _buffer.AsSpan(_start, copied).CopyTo(payload);
            Consume(copied);

            // Large or fragmented frames finish directly in their destination. Restrict
            // the read to the outstanding bytes to leave the next prefix untouched.

            while (copied < frameLength)
            {
                var read = await Stream.ReadAsync(payload.AsMemory(copied, frameLength - copied), ct).ConfigureAwait(false);

                if (read == 0)
                {
                    if (copied == 0)
                    {
                        ArrayPool<byte>.Shared.Return(payload);
                        return PooledFrame.Closed;
                    }

                    throw new EndOfStreamException(TruncatedFrame);
                }

                copied += read;
            }

            return PooledFrame.FromRentedBuffer(payload, frameLength);
        }
        catch
        {
            _buffer.AsSpan().Clear();
            _start = 0;
            _end = 0;

            if (payload is not null)
            {
                payload.AsSpan(0, frameLength).Clear();
                ArrayPool<byte>.Shared.Return(payload);
            }

            throw;
        }
    }

    void Consume(int count)
    {
        _buffer.AsSpan(_start, count).Clear();
        _start += count;
    }
}
