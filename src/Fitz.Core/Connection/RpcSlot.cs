using Cntryl.Fitz.Domains.Rpc;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Connection;

/// <summary>
/// Identifies an in-flight slot held by an RPC call or by its cancellation. Both are answered by
/// the call's identifier instead of the frame's correlation.
/// </summary>
readonly record struct RpcSlot(Guid Call, bool IsCancellation)
{
    const int ResponseFlagsOffset = RpcWire.CorrelationIdLength + sizeof(ulong);
    const int CancellationResultLength = RpcWire.CorrelationIdLength + 2;
    const byte CancellationResult = 4;
    const byte CancellationNotSupported = 3;

    /// <summary>Reads the slot that an outgoing REQUEST or caller CANCEL takes.</summary>
    internal static RpcSlot TakenBy(ushort messageType, ReadOnlySpan<byte> payload) =>
        messageType == MessageTypes.RpcRequest
            ? new RpcSlot(RpcWire.GuidFromNetworkBytes(payload[..RpcWire.CorrelationIdLength]), IsCancellation: false)
            : new RpcSlot(RpcWire.GuidFromNetworkBytes(payload.Slice(1, RpcWire.CorrelationIdLength)), IsCancellation: true);

    /// <summary>Whether an incoming frame is the final response of a call.</summary>
    internal static bool EndsCall(ushort messageType, ReadOnlySpan<byte> payload, out Guid call)
    {
        call = default;

        if (messageType != MessageTypes.RpcResponse || payload.Length <= ResponseFlagsOffset ||
            (payload[ResponseFlagsOffset] & RpcWire.ResponseFlagStreamEnd) == 0)
        {
            return false;
        }

        call = RpcWire.GuidFromNetworkBytes(payload[..RpcWire.CorrelationIdLength]);
        return true;
    }

    /// <summary>
    /// Whether an incoming frame is the result of a cancellation, and whether it ends the call too.
    /// A call whose worker cannot cancel runs on and still sends its final response.
    /// </summary>
    internal static bool EndsCancellation(ushort messageType, ReadOnlySpan<byte> payload, out Guid call, out bool endsCall)
    {
        call = default;
        endsCall = false;

        if (messageType != MessageTypes.RpcLifecycle || payload.Length != CancellationResultLength || payload[0] != CancellationResult)
            return false;

        call = RpcWire.GuidFromNetworkBytes(payload.Slice(1, RpcWire.CorrelationIdLength));
        endsCall = payload[^1] != CancellationNotSupported;
        return true;
    }
}
