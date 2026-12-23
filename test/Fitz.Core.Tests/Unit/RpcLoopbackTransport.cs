using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

/// <summary>
/// Accepts worker registrations and routes calls and responses back to the same client, as a
/// broker does when the caller and the worker share a connection.
/// </summary>
sealed class RpcLoopbackTransport : ITransport
{
    readonly TestQueuedTransport _inner = new();

    public Uri Url => _inner.Url;

    public Task ConnectAsync(CancellationToken ct = default) => _inner.ConnectAsync(ct);

    public async Task SendAsync(ReadOnlyMemory<byte> data, CancellationToken ct = default)
    {
        var frame = FrameCodec.DecodeStrict(data.ToArray());
        await _inner.SendAsync(data, ct);

        if (frame.MessageType is MessageTypes.RpcRequest or MessageTypes.RpcResponse)
            _inner.QueueIncomingFrame(FrameCodec.Encode(frame.MessageType, frame.Payload.Span));

        if (frame.MessageType is MessageTypes.RpcSubscribeWorker or MessageTypes.RpcUnsubscribeWorker)
        {
            _inner.QueueIncomingFrame(FrameCodec.Encode(
                frame.MessageType, new byte[5], FrameCodec.ResponseFinalFlag, frame.CorrelationId));
        }
    }

    public ValueTask<PooledFrame> ReceiveAsync(CancellationToken ct = default) => _inner.ReceiveAsync(ct);

    public Task CloseAsync(CancellationToken ct = default) => _inner.CloseAsync(ct);

    public ValueTask DisposeAsync() => _inner.DisposeAsync();
}
