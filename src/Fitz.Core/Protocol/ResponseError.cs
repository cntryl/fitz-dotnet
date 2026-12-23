using System.Buffers.Binary;
using System.Text;

namespace Cntryl.Fitz.Protocol;

readonly record struct ResponseErrorEnvelope(ushort Code, byte Class, byte Effect, string Message);

static class ResponseError
{
    // Status, code, class, effect, and the message length.
    const int HeaderLength = 9;

    /// <summary>Reads an error frame, throwing if the response is not one.</summary>
    internal static ResponseErrorEnvelope Read(ReadOnlyMemory<byte> response) =>
        Parse(response.Span, out var error) is { } problem ? throw new ProtocolException(problem) : error;

    /// <summary>Reads an error frame, or returns <see langword="false"/> if the response is not one.</summary>
    internal static bool TryRead(ReadOnlySpan<byte> response, out ResponseErrorEnvelope error) => Parse(response, out error) is null;

    // Returns what is wrong with the frame, or null for a valid one.
    static string? Parse(ReadOnlySpan<byte> response, out ResponseErrorEnvelope error)
    {
        error = default;

        if (response.IsEmpty || response[0] != 1)
            return "Error response must begin with status 1.";

        if (response.Length < HeaderLength)
            return "Error response is truncated.";

        var code = BinaryPrimitives.ReadUInt16BigEndian(response[1..]);
        var errorClass = response[3];
        var effect = response[4];
        var messageLength = BinaryPrimitives.ReadUInt32BigEndian(response[5..]);
        var message = response[HeaderLength..];

        if (effect > 2)
            return "Error response contains an unknown effect.";

        if (messageLength > message.Length)
            return "Error response is truncated.";

        if (messageLength < message.Length)
            return "Error response has trailing bytes.";

        error = new ResponseErrorEnvelope(code, errorClass > 10 ? (byte)6 : errorClass, effect, Encoding.UTF8.GetString(message));
        return null;
    }
}
