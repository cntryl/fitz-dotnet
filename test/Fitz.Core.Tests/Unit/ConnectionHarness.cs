using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

/// <summary>Records lifecycle events and lets a test wait for the nth occurrence of one.</summary>
sealed class LifecycleProbe
{
    readonly Lock _gate = new();
    readonly List<string> _events = [];
    readonly List<(string Name, int Occurrence, TaskCompletionSource Reached)> _waiters = [];

    /// <summary>Runs on the thread that raised the event, before the event is recorded.</summary>
    internal Action<string>? OnEvent { get; set; }

    internal FitzObservabilityOptions Observability => new(OnLifecycleEvent: Record);

    internal Task WaitForAsync(string name, int occurrence = 1)
    {
        var reached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        lock (_gate)
        {
            if (CountUnsafe(name) >= occurrence)
                reached.SetResult();
            else
                _waiters.Add((name, occurrence, reached));
        }

        return reached.Task.WaitAsync(TimeSpan.FromSeconds(10));
    }

    void Record(FitzLifecycleEvent lifecycleEvent)
    {
        OnEvent?.Invoke(lifecycleEvent.Event);
        lock (_gate)
        {
            _events.Add(lifecycleEvent.Event);

            foreach (var (name, occurrence, reached) in _waiters)
            {
                if (CountUnsafe(name) >= occurrence)
                    reached.TrySetResult();
            }
        }
    }

    int CountUnsafe(string name) => _events.Count(recorded => string.Equals(recorded, name, StringComparison.Ordinal));
}

/// <summary>A queued transport whose dial, write and close a test can hold or fail.</summary>
sealed class HoldableTransport : ITransport
{
    bool _disposed;

    internal TestQueuedTransport Inner { get; } = new();

    internal Func<Task>? OnConnect { get; init; }

    internal Func<Task>? OnSend { get; init; }

    internal Func<Task>? OnClose { get; init; }

    internal bool Disposed => Volatile.Read(ref _disposed);

    public Uri Url => Inner.Url;

    public async Task ConnectAsync(CancellationToken ct = default)
    {
        if (OnConnect is { } hold)
            await hold().WaitAsync(ct);

        await Inner.ConnectAsync(ct);
    }

    public async Task SendAsync(ReadOnlyMemory<byte> data, CancellationToken ct = default)
    {
        if (OnSend is { } hold)
            await hold().WaitAsync(ct);

        await Inner.SendAsync(data, ct);
    }

    public ValueTask<PooledFrame> ReceiveAsync(CancellationToken ct = default) => Inner.ReceiveAsync(ct);

    public async Task CloseAsync(CancellationToken ct = default)
    {
        if (OnClose is { } hold)
            await hold().WaitAsync(ct);

        await Inner.CloseAsync(ct);
    }

    public async ValueTask DisposeAsync()
    {
        await Inner.DisposeAsync();
        Volatile.Write(ref _disposed, true);
    }
}

/// <summary>Broker handshake answers that <see cref="TestQueuedTransport"/> does not send by itself.</summary>
static class HandshakeFrames
{
    internal static byte[] Rejected(ushort code, string message)
    {
        using var payload = new BinaryBufferWriter();
        payload.WriteU16(code);
        payload.WriteString(message);
        return FrameCodec.Encode(MessageTypes.ConnectRejected, payload.Build());
    }

    internal static byte[] Hello(uint maxMessageBytes)
    {
        using var core = new BinaryBufferWriter();
        core.WriteU16(3);
        core.WriteU32(0);
        core.WriteU32(maxMessageBytes);
        core.WriteU32(64);
        core.WriteU64(1);
        using var capabilities = new BinaryBufferWriter();
        capabilities.WriteU16(2);
        capabilities.WriteU32(1);
        capabilities.WriteU32(2);
        return FrameCodec.Encode(
            MessageTypes.Hello,
            ExtensionCodec.Encode(core.WrittenSpan, 1, capabilities.WrittenSpan),
            ExtensionCodec.PresentFlag);
    }
}
