using System.Buffers.Binary;

namespace Cntryl.Fitz.Protocol;

/// <summary>Wire 3 extension envelopes. Unknown values remain borrowed and are skipped.</summary>
static class ExtensionCodec
{
    internal const byte PresentFlag = 4;
    internal static ReadOnlySpan<byte> ClientCapabilities => [0, 6, 0, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0, 4, 0, 0, 0, 5, 0, 0, 0, 7];

    internal static int EncodedLength(int coreLength, int valueLength) => checked(4 + coreLength + 6 + valueLength);

    internal static byte[] Encode(ReadOnlySpan<byte> core, ushort fieldId, ReadOnlySpan<byte> value)
    {
        ArgumentOutOfRangeException.ThrowIfZero(fieldId);
        var size = EncodedLength(core.Length, value.Length);
        _ = FrameCodec.MaxEncodedSize(size);
        var result = new byte[size];
        BinaryPrimitives.WriteUInt32BigEndian(result, (uint)core.Length);
        core.CopyTo(result.AsSpan(4));
        var cursor = 4 + core.Length;
        BinaryPrimitives.WriteUInt16BigEndian(result.AsSpan(cursor), fieldId);
        BinaryPrimitives.WriteUInt32BigEndian(result.AsSpan(cursor + 2), (uint)value.Length);
        value.CopyTo(result.AsSpan(cursor + 6));
        return result;
    }

    internal static (ReadOnlyMemory<byte> Core, uint CapabilityMask, ServerLimits? ServerLimits, ReadOnlyMemory<byte> TraceContext) Decode(Frame frame)
    {
        var handshake = frame.MessageType == MessageTypes.Hello;

        if ((frame.Flags & PresentFlag) == 0)
        {
            if (handshake)
                throw new ProtocolException("HELLO requires explicit capability extensions.");

            return (frame.Payload, 0, null, default);
        }

        var payload = frame.Payload.Span;

        if (payload.Length < 4)
            throw new ProtocolException("Truncated extension core length.");

        var coreLength = BinaryPrimitives.ReadUInt32BigEndian(payload);

        if (coreLength >= (uint)(payload.Length - 4))
            throw new ProtocolException("Invalid core length or missing extensions.");

        var coreEnd = 4 + (int)coreLength;
        var cursor = coreEnd;
        var capabilitiesSeen = false;
        var limitsSeen = false;
        ServerLimits? serverLimits = null;
        uint mask = 0;
        // Only these delivered messages define trace_context, always as field 1.
        var carriesTrace = frame.MessageType is MessageTypes.NoticeNotify or MessageTypes.RpcRequest;
        var traceFields = 0;
        ReadOnlyMemory<byte> traceContext = default;

        while (cursor < payload.Length)
        {
            if (payload.Length - cursor < 6)
                throw new ProtocolException("Truncated extension header.");

            var id = BinaryPrimitives.ReadUInt16BigEndian(payload[cursor..]);
            var length = BinaryPrimitives.ReadUInt32BigEndian(payload[(cursor + 2)..]);
            cursor += 6;

            if (id == 0 || length > (uint)(payload.Length - cursor))
                throw new ProtocolException("Invalid extension ID or length.");


            if (handshake && id == 1)
            {
                if (capabilitiesSeen || length < 2)
                    throw new ProtocolException("Duplicate or truncated capability list.");

                capabilitiesSeen = true;
                var count = BinaryPrimitives.ReadUInt16BigEndian(payload[cursor..]);

                if (length != 2u + 4u * count)
                    throw new ProtocolException("Capability length mismatch.");

                uint previous = 0;

                for (var index = 0; index < count; index++)
                {
                    var capability = BinaryPrimitives.ReadUInt32BigEndian(payload[(cursor + 2 + 4 * index)..]);

                    if (capability <= previous)
                        throw new ProtocolException("Capability IDs must be nonzero and ascending.");

                    previous = capability;

                    if (ServerCapabilities.IsClientCapability(capability))
                        mask |= 1u << (int)capability;
                }
            }

            if (handshake && id == 2)
            {
                if (limitsSeen || length != 24)
                    throw new ProtocolException("Duplicate or invalid registration limits extension.");

                limitsSeen = true;
                var value = payload.Slice(cursor, (int)length);
                serverLimits = new ServerLimits(
                    BinaryPrimitives.ReadUInt32BigEndian(value),
                    BinaryPrimitives.ReadUInt32BigEndian(value[4..]),
                    BinaryPrimitives.ReadUInt64BigEndian(value[8..]),
                    BinaryPrimitives.ReadUInt64BigEndian(value[16..]));
            }

            if (carriesTrace && id == 1)
            {
                // The field is not repeatable, so a repeated one is malformed and ignored.
                traceContext = ++traceFields == 1 ? frame.Payload.Slice(cursor, (int)length) : default;
            }

            cursor += (int)length;
        }


        if (handshake && !capabilitiesSeen)
            throw new ProtocolException("HELLO capability list is missing.");

        return (frame.Payload.Slice(4, (int)coreLength), mask, serverLimits, traceContext);
    }
}
