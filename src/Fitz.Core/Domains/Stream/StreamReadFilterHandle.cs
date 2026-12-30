using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Domains.Stream;

readonly record struct StreamReadFilterHandle(ulong High, ulong Low)
{
    internal static StreamReadFilterHandle Read(ReadOnlyMemory<byte> response)
    {
        const string operation = "REGISTER_READ_FILTER";
        var data = StreamWireHelpers.ReadOptionalPayload(response, operation);

        if (data.Length != 16)
        {
            throw new StreamException("REGISTER_READ_FILTER must return exactly 16 handle bytes.", "REGISTER_READ_FILTER_INVALID_RESPONSE");
        }


        var reader = new BinaryBufferReader(data);
        return new StreamReadFilterHandle(reader.ReadU64(), reader.ReadU64());
    }

    internal void Write(ref BinaryBufferWriter writer)
    {
        writer.WriteU64(High);
        writer.WriteU64(Low);
    }

    internal byte[] Encode()
    {
        var result = new byte[16];
        System.Buffers.Binary.BinaryPrimitives.WriteUInt64BigEndian(result, High);
        System.Buffers.Binary.BinaryPrimitives.WriteUInt64BigEndian(result.AsSpan(8), Low);
        return result;
    }
}
