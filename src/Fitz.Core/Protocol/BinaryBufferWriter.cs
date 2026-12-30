using System.Buffers;
using System.Buffers.Binary;
using System.Numerics;
using System.Text;
using Cntryl.Fitz.Runtime;

namespace Cntryl.Fitz.Protocol;

/// <summary>
/// Sequential writer for Fitz wire payloads, backed by a pooled buffer that grows as needed.
/// </summary>
/// <remarks>
/// Dispose returns the buffer to the pool. <see cref="WrittenSpan"/> and
/// <see cref="WrittenMemory"/> are invalid afterwards; use <see cref="Build"/> for a copy
/// that outlives the writer. The writer owns its pooled buffer and must not be copied.
/// </remarks>
struct BinaryBufferWriter : IDisposable
{
    const int InitialCapacity = 128;

    byte[]? _buffer;
    int _position;
    readonly int _maxPayload;
    readonly BufferBudget? _budget;
    readonly bool _control;
    BufferBudget.Credit _credit;

    /// <summary>Creates a writer over a pooled buffer.</summary>
    public BinaryBufferWriter() : this(int.MaxValue)
    {
    }

    internal BinaryBufferWriter(int maxPayload, BufferBudget? budget = null, bool control = false)
    {
        _maxPayload = maxPayload;
        _budget = budget;
        _control = control;
        _position = 0;
        _buffer = Rent(InitialCapacity, out _credit);
    }

    byte[] Rent(int capacity, out BufferBudget.Credit credit)
    {
        // Round explicitly so the pool's normal bucket is covered before renting.
        if (_budget is not null && capacity <= 1 << 20)
            capacity = (int)BitOperations.RoundUpToPowerOf2((uint)capacity);

        credit = _budget?.Take(capacity, _control) ?? default;

        try
        {
            var buffer = ArrayPool<byte>.Shared.Rent(capacity);

            if (_budget is null || buffer.Length == capacity)
                return buffer;


            ArrayPool<byte>.Shared.Return(buffer);
            return new byte[capacity];
        }
        catch
        {
            credit.Dispose();
            throw;
        }
    }

    /// <summary>Writes one byte.</summary>
    /// <param name="value">Value to write.</param>
    public void WriteU8(byte value)
    {
        EnsureCapacity(1);
        _buffer![_position++] = value;
    }

    /// <summary>Writes a big-endian 16-bit unsigned integer.</summary>
    public void WriteU16(ushort value)
    {
        EnsureCapacity(2);
        BinaryPrimitives.WriteUInt16BigEndian(_buffer!.AsSpan(_position, 2), value);
        _position += 2;
    }

    /// <summary>Writes a big-endian 32-bit unsigned integer.</summary>
    /// <param name="value">Value to write.</param>
    public void WriteU32(uint value)
    {
        EnsureCapacity(4);
        BinaryPrimitives.WriteUInt32BigEndian(_buffer!.AsSpan(_position, 4), value);
        _position += 4;
    }

    internal void FinishLengthPrefixed(int prefix) => BinaryPrimitives.WriteUInt32BigEndian(_buffer!.AsSpan(prefix, sizeof(uint)), (uint)(_position - prefix - sizeof(uint)));

    /// <summary>Writes a big-endian 64-bit unsigned integer.</summary>
    /// <param name="value">Value to write.</param>
    public void WriteU64(ulong value)
    {
        EnsureCapacity(8);
        BinaryPrimitives.WriteUInt64BigEndian(_buffer!.AsSpan(_position, 8), value);
        _position += 8;
    }

    /// <summary>Writes raw bytes with no length prefix.</summary>
    /// <param name="bytes">Bytes to write.</param>
    public void WriteBytes(ReadOnlySpan<byte> bytes)
    {
        EnsureCapacity(bytes.Length);
        bytes.CopyTo(_buffer!.AsSpan(_position));
        _position += bytes.Length;
    }

    /// <summary>Writes bytes preceded by their u32 length.</summary>
    /// <param name="bytes">Bytes to write.</param>
    public void WriteLengthPrefixed(ReadOnlySpan<byte> bytes)
    {
        EnsureCapacity(sizeof(uint) + (long)bytes.Length);
        var destination = _buffer.AsSpan(_position);
        BinaryPrimitives.WriteUInt32BigEndian(destination, (uint)bytes.Length);
        bytes.CopyTo(destination[sizeof(uint)..]);
        _position += sizeof(uint) + bytes.Length;
    }

    /// <summary>Writes a presence flag, then the bytes length-prefixed when present.</summary>
    /// <param name="bytes">Bytes to write, or <see langword="null"/> for absent.</param>
    public void WriteOptionalLengthPrefixed(ReadOnlyMemory<byte>? bytes)
    {
        WriteU8(bytes.HasValue ? (byte)1 : (byte)0);

        if (bytes is { } present)
            WriteLengthPrefixed(present.Span);
    }

    /// <summary>Writes a length-prefixed UTF-8 string.</summary>
    /// <param name="value">String to write.</param>
    public void WriteString(string value)
    {
        var byteCount = Encoding.UTF8.GetByteCount(value);
        EnsureCapacity(4L + byteCount);
        BinaryPrimitives.WriteUInt32BigEndian(_buffer!.AsSpan(_position, 4), (uint)byteCount);
        _position += 4;
        Encoding.UTF8.GetBytes(value, _buffer.AsSpan(_position, byteCount));
        _position += byteCount;
    }

    /// <summary>Number of bytes written so far.</summary>
    public int WrittenCount
    {
        get
        {
            ThrowIfDisposed();
            return _position;
        }
    }

    /// <summary>The bytes written so far. Invalid after disposal.</summary>
    public ReadOnlySpan<byte> WrittenSpan
    {
        get
        {
            ThrowIfDisposed();
            return _buffer.AsSpan(0, _position);
        }
    }

    /// <summary>The bytes written so far. Invalid after disposal.</summary>
    public ReadOnlyMemory<byte> WrittenMemory
    {
        get
        {
            ThrowIfDisposed();
            return _buffer.AsMemory(0, _position);
        }
    }

    /// <summary>Copies the written bytes into a new array that outlives the writer.</summary>
    /// <returns>A copy of the payload.</returns>
    public byte[] Build()
    {
        ThrowIfDisposed();
        var result = GC.AllocateUninitializedArray<byte>(_position);
        _buffer.AsSpan(0, _position).CopyTo(result);
        return result;
    }

    /// <summary>Returns the pooled buffer. Safe to call more than once.</summary>
    public void Dispose()
    {
        var buffer = _buffer;
        _buffer = null;

        if (buffer is not null)
        {
            ReturnCleared(buffer, _position);
            _credit.Dispose();
        }
    }

    /// <summary>
    /// Returns a rented buffer after zeroing only the bytes that were written. Payloads can carry
    /// caller data, so the written region is always cleared; the untouched tail never was.
    /// </summary>
    static void ReturnCleared(byte[] buffer, int writtenLength)
    {
        buffer.AsSpan(0, Math.Min(writtenLength, buffer.Length)).Clear();
        ArrayPool<byte>.Shared.Return(buffer);
    }

    void EnsureCapacity(long needed)
    {
        ThrowIfDisposed();
        var buffer = _buffer!;
        var length = _position + needed;

        if (length > _maxPayload)
            throw ProtocolException.BeforeSend($"Encoded payload length {length} exceeds the frame payload limit {_maxPayload}.");


        var required = (int)length;

        if (required <= buffer.Length)
        {
            return;
        }


        var doubled = buffer.Length <= int.MaxValue / 2 ? buffer.Length * 2 : int.MaxValue;
        var newSize = Math.Min(_maxPayload, Math.Max(doubled, required));
        var newBuffer = Rent(newSize, out var credit);
        buffer.AsSpan(0, _position).CopyTo(newBuffer);
        ReturnCleared(buffer, _position);
        _credit.Dispose();
        _credit = credit;
        _buffer = newBuffer;
    }

    readonly void ThrowIfDisposed()
    {
        if (_buffer is null)
            throw new ObjectDisposedException(nameof(BinaryBufferWriter));
    }
}
