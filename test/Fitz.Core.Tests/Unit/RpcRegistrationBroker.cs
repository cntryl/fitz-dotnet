using System.Collections.Concurrent;
using System.Threading.Channels;
using Cntryl.Fitz.Domains.Rpc;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

/// <summary>Accepts worker registration requests, and holds or rejects the next one of a type on demand.</summary>
sealed class RpcRegistrationBroker
{
    static readonly byte[] Accepted = [0, 0, 0, 0, 0];

    readonly ConcurrentQueue<ushort> _sent = new();
    readonly ConcurrentDictionary<ushort, Func<CancellationToken, Task<byte[]>>> _next = new();
    readonly Channel<string> _registers = Channel.CreateUnbounded<string>();
    readonly Channel<string> _unregisters = Channel.CreateUnbounded<string>();
    Func<CancellationToken, ValueTask>? _reconnected;

    /// <summary>The type of every request, in the order they were sent.</summary>
    internal ushort[] Sent => [.. _sent];

    internal RpcClient CreateClient() => new(
        request: RequestAsync,
        send: static (_, _, _) => ValueTask.CompletedTask,
        registerNotificationHandler: static (_, _) => new TestRegistration(),
        onReconnect: listener =>
        {
            _reconnected = listener;
            return new TestRegistration(() => _reconnected = null);
        });

    /// <summary>Runs the client's restore work, if it still has any.</summary>
    internal Task ReconnectAsync() => _reconnected?.Invoke(CancellationToken.None).AsTask() ?? Task.CompletedTask;

    /// <summary>Holds the reply to the next request of <paramref name="type"/> until the result is completed.</summary>
    internal TaskCompletionSource HoldNext(ushort type)
    {
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _next[type] = async ct =>
        {
            await release.Task.WaitAsync(ct);
            return Accepted;
        };
        return release;
    }

    internal void RejectNext(ushort type, uint code)
    {
        using var writer = new BinaryBufferWriter();
        writer.WriteU8(1);
        writer.WriteU32(TestErrorEnvelope.Fields(code));
        writer.WriteString("rejected");
        var reply = writer.Build();
        _next[type] = _ => Task.FromResult(reply);
    }

    /// <summary>Waits for a request of <paramref name="type"/> and returns the pattern it named.</summary>
    internal Task<string> NextAsync(ushort type) =>
        Arrivals(type).Reader.ReadAsync().AsTask().WaitAsync(RpcWorkerHarness.Patience);

    Channel<string> Arrivals(ushort type) => type == MessageTypes.RpcSubscribeWorker ? _registers : _unregisters;

    async ValueTask<ReadOnlyMemory<byte>> RequestAsync(ushort type, ReadOnlyMemory<byte> payload, CancellationToken ct)
    {
        _sent.Enqueue(type);
        Arrivals(type).Writer.TryWrite(new BinaryBufferReader(payload).ReadString());
        return _next.TryRemove(type, out var reply) ? await reply(ct) : Accepted;
    }
}
