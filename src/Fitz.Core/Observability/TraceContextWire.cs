using System.Buffers.Binary;
using System.Diagnostics;
using System.Text;
using System.Text.Unicode;
using Cntryl.Fitz.Protocol;
using Cntryl.Fitz.Runtime;

namespace Cntryl.Fitz.Observability;

/// <summary>
/// The <c>trace_context</c> extension value: <c>[string traceparent][string tracestate]</c>.
/// </summary>
static class TraceContextWire
{
    internal const uint Capability = 5;
    internal const int MaxValueBytes = 1024;

    const int EntryHeaderSize = 6;

    /// <summary>
    /// Encodes a request frame that carries <paramref name="activity"/>'s context, or returns
    /// <see langword="null"/> when there is nothing valid to send or it does not fit.
    /// </summary>
    internal static byte[]? TryEncodeFrame(
        ushort messageType,
        ReadOnlySpan<byte> payload,
        byte flags,
        ulong correlationId,
        Activity activity,
        int frameLimit
    ) => TryEncodeFrame(messageType, payload, flags, correlationId, activity, frameLimit, null, false, out _);

    internal static byte[]? TryEncodeFrame(
        ushort messageType,
        ReadOnlySpan<byte> payload,
        byte flags,
        ulong correlationId,
        Activity activity,
        int frameLimit,
        BufferBudget? budget,
        bool control,
        out BufferBudget.Credit credit
    )
    {
        credit = default;

        if (activity.IdFormat != ActivityIdFormat.W3C || activity.Id is not { } traceParent)
            return null;


        var traceState = activity.TraceStateString ?? string.Empty;
        var parentBytes = Encoding.UTF8.GetByteCount(traceParent);
        var stateBytes = Encoding.UTF8.GetByteCount(traceState);
        var valueLength = 8L + parentBytes + stateBytes;

        if (valueLength > MaxValueBytes)
            return null;

        var hasExtensions = (flags & ExtensionCodec.PresentFlag) != 0;
        var bodyLength = (hasExtensions ? 0 : 4) + payload.Length + EntryHeaderSize + (int)valueLength;

        if ((long)FrameCodec.MaxHeaderSize + bodyLength > frameLimit)
            return null;

        var length = FrameCodec.MaxHeaderSize + bodyLength;

        if (budget is not null && !budget.TryTake(BufferBudget.FrameCharge(length), control, out credit))
            return null;


        try
        {
            return Encode(messageType, payload, flags, correlationId, traceParent, traceState, parentBytes, stateBytes,
                (int)valueLength, hasExtensions, bodyLength);
        }
        catch
        {
            credit.Dispose();
            throw;
        }
    }

    static byte[] Encode(
        ushort messageType,
        ReadOnlySpan<byte> payload,
        byte flags,
        ulong correlationId,
        string traceParent,
        string traceState,
        int parentBytes,
        int stateBytes,
        int valueLength,
        bool hasExtensions,
        int bodyLength
    )
    {
        var frame = GC.AllocateUninitializedArray<byte>(FrameCodec.MaxHeaderSize + bodyLength);
        BinaryPrimitives.WriteUInt16BigEndian(frame, messageType);
        frame[2] = (byte)(flags | ExtensionCodec.PresentFlag);
        BinaryPrimitives.WriteUInt64BigEndian(frame.AsSpan(3), correlationId);
        BinaryPrimitives.WriteUInt32BigEndian(frame.AsSpan(11), (uint)bodyLength);
        var cursor = frame.AsSpan(FrameCodec.MaxHeaderSize);

        if (!hasExtensions)
        {
            BinaryPrimitives.WriteUInt32BigEndian(cursor, (uint)payload.Length);
            cursor = cursor[4..];
        }

        // Fields stay in ascending order: ENQUEUE's ttl_hours, ID 1, is already in the payload.
        payload.CopyTo(cursor);
        cursor = cursor[payload.Length..];
        BinaryPrimitives.WriteUInt16BigEndian(cursor, FieldId(messageType));
        BinaryPrimitives.WriteUInt32BigEndian(cursor[2..], (uint)valueLength);
        BinaryPrimitives.WriteUInt32BigEndian(cursor[EntryHeaderSize..], (uint)parentBytes);
        cursor = cursor[(EntryHeaderSize + 4)..];
        _ = Encoding.UTF8.GetBytes(traceParent, cursor);
        BinaryPrimitives.WriteUInt32BigEndian(cursor[parentBytes..], (uint)stateBytes);
        _ = Encoding.UTF8.GetBytes(traceState, cursor[(parentBytes + 4)..]);
        return frame;
    }

    /// <summary>Reads a delivered value; a malformed one yields no context.</summary>
    internal static ActivityContext Decode(ReadOnlySpan<byte> value)
    {
        if (value.Length > MaxValueBytes ||
            !TryReadString(ref value, out var traceParent) ||
            !TryReadString(ref value, out var traceState) ||
            !value.IsEmpty)
        {
            return default;
        }

        return ActivityContext.TryParse(
            traceParent,
            traceState.Length == 0 ? null : traceState,
            isRemote: true,
            out var context) ? context : default;
    }

    static ushort FieldId(ushort messageType) => messageType == MessageTypes.QueueEnqueue ? (ushort)2 : (ushort)1;

    static bool TryReadString(ref ReadOnlySpan<byte> value, out string text)
    {
        text = string.Empty;

        if (value.Length < 4)
            return false;

        var length = BinaryPrimitives.ReadUInt32BigEndian(value);

        if (length > (uint)(value.Length - 4))
            return false;

        var bytes = value.Slice(4, (int)length);

        if (!Utf8.IsValid(bytes))
            return false;

        text = Encoding.UTF8.GetString(bytes);
        value = value[(4 + (int)length)..];
        return true;
    }
}
