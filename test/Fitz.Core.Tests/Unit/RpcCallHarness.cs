using Cntryl.Fitz.Domains.Rpc;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

/// <summary>An RPC caller whose responses and session a test controls.</summary>
sealed class RpcCallHarness : IDisposable
{
    readonly CancellationTokenSource _session = new();
    Action<ReadOnlyMemory<byte>>? _onResponse;
    byte[] _correlation = [];

    internal RpcCallHarness()
    {
        Client = new RpcClient(
            request: static (_, _, _) => ValueTask.FromResult(ReadOnlyMemory<byte>.Empty),
            send: async (type, payload, _) =>
            {
                if (type != MessageTypes.RpcRequest)
                    return;

                _correlation = payload[..RpcWire.CorrelationIdLength].ToArray();

                if (OnRequest is { } onRequest)
                    await onRequest();
            },
            registerNotificationHandler: (type, handler) =>
            {
                if (type == MessageTypes.RpcResponse)
                    _onResponse = handler;

                return new TestRegistration();
            },
            getConnectionClosedToken: () => _session.Token);
    }

    internal RpcClient Client { get; }

    /// <summary>Runs while the request is being sent, before the caller reads its first frame.</summary>
    internal Func<Task>? OnRequest { get; set; }

    internal RpcCall Call() => Client.CallStreamingAsync("rpc://prod/app/work", "work"u8.ToArray());

    /// <summary>Delivers a response frame for the last call.</summary>
    internal void Respond(ulong sequence, ReadOnlySpan<byte> body, bool isEnd = false)
    {
        using var writer = new BinaryBufferWriter();
        writer.WriteBytes(_correlation);
        writer.WriteU64(sequence);
        writer.WriteU8(isEnd ? RpcWire.ResponseFlagStreamEnd : (byte)0);
        writer.WriteLengthPrefixed(body);
        _onResponse!(writer.Build());
    }

    internal Task CloseConnectionAsync() => _session.CancelAsync();

    public void Dispose()
    {
        Client.Dispose();
        _session.Dispose();
    }
}
