using System.Buffers.Binary;

namespace Cntryl.Fitz.Protocol;

/// <summary>Encodes and decodes Wire 3 Fitz frames.</summary>
static class FrameCodec
{
    public const int MaxHeaderSize = 15;
    internal const int MaxTransportFrameSize = 1024 * 1024;
    public const byte AckRequestedFlag = 1;
    public const byte ResponseFinalFlag = 2;
    const byte KnownFlags = AckRequestedFlag | ResponseFinalFlag | ExtensionCodec.PresentFlag;

    /// <summary>Largest encoded size for a payload of the given length.</summary>
    public static int MaxEncodedSize(int payloadLength)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(payloadLength);
        var encodedLength = checked(MaxHeaderSize + payloadLength);

        if (encodedLength > MaxTransportFrameSize)
        {
            throw ProtocolException.BeforeSend($"Encoded frame length {encodedLength} exceeds the 1 MiB Wire 3 limit.");
        }

        return encodedLength;
    }

    /// <summary>Encodes a frame into a caller-supplied buffer without allocating.</summary>
    public static int EncodeInto(
        ushort messageType,
        ReadOnlySpan<byte> payload,
        Span<byte> destination,
        byte flags = 0,
        ulong correlationId = 0
    )
    {
        ValidateFlags(flags);
        var required = MaxEncodedSize(payload.Length);

        if (destination.Length < required)
        {
            throw new ArgumentException("Destination too small.", nameof(destination));
        }


        WriteFrame(messageType, payload, destination, flags, correlationId);
        return required;
    }

    /// <summary>Encodes a frame into a new array.</summary>
    public static byte[] Encode(
        ushort messageType,
        ReadOnlySpan<byte> payload,
        byte flags = 0,
        ulong correlationId = 0,
        int frameLimit = MaxTransportFrameSize
    )
    {
        var required = MaxEncodedSize(payload.Length);
        ValidateFlags(flags);

        if (required > frameLimit)
        {
            throw ProtocolException.BeforeSend($"Encoded frame length {required} exceeds configured or negotiated limit {frameLimit}.");
        }

        var output = GC.AllocateUninitializedArray<byte>(required);
        WriteFrame(messageType, payload, output, flags, correlationId);
        return output;
    }

    static void WriteFrame(ushort messageType, ReadOnlySpan<byte> payload, Span<byte> destination, byte flags, ulong correlationId)
    {
        BinaryPrimitives.WriteUInt16BigEndian(destination, messageType);
        destination[2] = flags;
        BinaryPrimitives.WriteUInt64BigEndian(destination[3..], correlationId);
        BinaryPrimitives.WriteUInt32BigEndian(destination[11..], (uint)payload.Length);
        payload.CopyTo(destination[MaxHeaderSize..]);
    }

    internal static byte[] EncodeCorrelated(ulong correlationId, ushort messageType, ReadOnlySpan<byte> payload)
    {
        if (correlationId == 0)
        {
            throw new ProtocolException("Correlation identifier zero is reserved for notifications.");
        }

        return Encode(messageType, payload, correlationId: correlationId);
    }

    /// <summary>Decodes one complete frame, rejecting truncation and trailing bytes.</summary>
    public static Frame DecodeStrict(ReadOnlyMemory<byte> frameBytes)
    {
        if (!TryReadHeader(frameBytes.Span, out var messageType, out var flags, out var correlationId, out var payloadLength))
        {
            throw new ProtocolException("Frame header is incomplete.");
        }

        var expectedLength = checked(MaxHeaderSize + (int)payloadLength);

        if (frameBytes.Length < expectedLength)
        {
            throw new ProtocolException("Frame payload is incomplete.");
        }

        if (frameBytes.Length != expectedLength)
        {
            throw new ProtocolException("Frame has trailing bytes.");
        }

        return new Frame(messageType, flags, correlationId, frameBytes[MaxHeaderSize..]);
    }

    internal static bool TryReadHeader(
        ReadOnlySpan<byte> frameBytes,
        out ushort messageType,
        out byte flags,
        out ulong correlationId,
        out uint payloadLength
    )
    {
        if (frameBytes.Length < MaxHeaderSize)
        {
            messageType = default;
            flags = default;
            correlationId = default;
            payloadLength = default;
            return false;
        }

        messageType = BinaryPrimitives.ReadUInt16BigEndian(frameBytes[..2]);
        flags = frameBytes[2];
        ValidateFlags(flags);
        correlationId = BinaryPrimitives.ReadUInt64BigEndian(frameBytes.Slice(3, 8));
        payloadLength = BinaryPrimitives.ReadUInt32BigEndian(frameBytes.Slice(11, 4));

        if (payloadLength > MaxTransportFrameSize - MaxHeaderSize)
        {
            throw new ProtocolException($"Payload length {payloadLength} exceeds the 1 MiB Wire 3 frame limit.");
        }

        return true;
    }

    static void ValidateFlags(byte flags)
    {
        if ((flags & ~KnownFlags) != 0)
        {
            throw new ProtocolException($"Frame contains unknown flags 0x{flags:X2}.");
        }
    }
}
