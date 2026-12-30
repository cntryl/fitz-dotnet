using System.Buffers.Binary;
using System.Threading.Channels;
using Cntryl.Fitz.Domains.Rpc;
using Cntryl.Fitz.Protocol;
using Cntryl.Fitz.Runtime;

namespace Cntryl.Fitz.Core.Tests.Unit;

/// <summary>An RPC client over scripted delegates that records every frame its workers send.</summary>
sealed class RpcWorkerHarness : IDisposable
{
    internal const string Route = "rpc://prod/app/work";
    internal static readonly TimeSpan Patience = TimeSpan.FromSeconds(10);

    readonly Channel<SentRpcFrame> _frames = Channel.CreateUnbounded<SentRpcFrame>();
    Action<ReadOnlyMemory<byte>>? _onRequest;
    Action<ReadOnlyMemory<byte>>? _onLifecycle;

    internal RpcWorkerHarness(
        TimeProvider? time = null,
        AsyncHandlerDispatch? dispatch = null,
        Func<ushort, Task>? beforeSend = null,
        CancellationToken connectionClosed = default
    )
    {
        Client = new RpcClient(
            request: static (_, _, _) => ValueTask.FromResult<ReadOnlyMemory<byte>>(new byte[] { 0, 0, 0, 0, 0 }),
            send: async (type, payload, _) =>
            {
                if (beforeSend is not null)
                    await beforeSend(type);

                _frames.Writer.TryWrite(new SentRpcFrame(type, payload.ToArray()));
            },
            registerNotificationHandler: (type, handler) =>
            {
                if (type == MessageTypes.RpcRequest)
                    _onRequest = handler;

                if (type == MessageTypes.RpcLifecycle)
                    _onLifecycle = handler;

                return new TestRegistration();
            },
            getConnectionClosedToken: () => connectionClosed,
            dispatchAsyncHandler: dispatch,
            timeProvider: time);
    }

    internal RpcClient Client { get; }

    /// <summary>Delivers a request whose correlation id starts with <paramref name="id"/>.</summary>
    internal void Deliver(byte id, TimeSpan? budget = null, string route = Route)
    {
        using var request = RpcWire.EncodeRequest(Correlation(id), route, "work"u8, budget);
        _onRequest!(request.Build());
    }

    /// <summary>Delivers the broker's cancellation signal for the request with <paramref name="id"/>.</summary>
    internal void Cancel(byte id) => _onLifecycle!((byte[])[2, .. Correlation(id), 1]);

    /// <summary>Collects frames up to and including the first cleanup acknowledgement.</summary>
    internal async Task<IReadOnlyList<SentRpcFrame>> FramesUntilCleanupAsync()
    {
        var frames = new List<SentRpcFrame>();

        while (frames.Count == 0 || !frames[^1].IsCleanupAck)
            frames.Add(await _frames.Reader.ReadAsync().AsTask().WaitAsync(Patience));

        return frames;
    }

    /// <summary>The next frame if one was already sent.</summary>
    internal SentRpcFrame? TakeSent() => _frames.Reader.TryRead(out var frame) ? frame : null;

    public void Dispose() => Client.Dispose();

    static byte[] Correlation(byte id)
    {
        var correlation = new byte[RpcWire.CorrelationIdLength];
        correlation[0] = id;
        return correlation;
    }
}

/// <summary>A frame an RPC worker sent to the broker.</summary>
sealed record SentRpcFrame(ushort Type, byte[] Payload)
{
    const int BodyOffset = RpcWire.CorrelationIdLength + 8 + 1 + 4;

    internal bool IsCleanupAck => Type == MessageTypes.RpcCancel && Payload[0] == 3;

    internal bool IsResponse => Type == MessageTypes.RpcResponse;

    internal bool IsTerminalResponse => IsResponse && Payload[BodyOffset - 5] == RpcWire.ResponseFlagStreamEnd;

    /// <summary>The first byte of the correlation id, which is all the harness varies.</summary>
    internal byte Id => IsResponse ? Payload[0] : Payload[1];

    internal ulong Sequence => BinaryPrimitives.ReadUInt64BigEndian(Payload.AsSpan(RpcWire.CorrelationIdLength));

    internal RpcException? Error => RpcWire.TryDecodeTerminalError(Payload.AsSpan(BodyOffset));
}
