using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

/// <summary>
/// Holds back every frame of one message type, either while it waits for the turn to write or during
/// its write, as a busy send lock or a full socket does.
/// </summary>
sealed class HeldSendTransport(ushort heldType) : TestQueuedTransport, ITrackedTransport
{
    /// <summary>When set, a held frame waits here and gives up if its sender does.</summary>
    internal TaskCompletionSource? Turn { get; init; }

    /// <summary>When set, a held frame's write takes this long and has this outcome.</summary>
    internal TaskCompletionSource? Write { get; init; }

    /// <summary>Completes when the first held frame arrives.</summary>
    internal TaskCompletionSource Reached { get; } = Signal();

    /// <summary>Completes when the first held frame has been written.</summary>
    internal TaskCompletionSource Written { get; } = Signal();

    internal static TaskCompletionSource Signal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    Task ITransport.SendAsync(ReadOnlyMemory<byte> data, CancellationToken ct) => SendHeldAsync(data, null, ct, ct);

    public Task SendAsync(
        ReadOnlyMemory<byte> data,
        IWriteObserver observer,
        CancellationToken session,
        CancellationToken admission
    ) => SendHeldAsync(data, observer, session, admission);

    async Task SendHeldAsync(ReadOnlyMemory<byte> data, IWriteObserver? observer, CancellationToken session, CancellationToken admission)
    {
        var held = FrameCodec.DecodeStrict(data).MessageType == heldType;

        if (held)
            Reached.TrySetResult();

        if (held && Turn is { } turn)
            await turn.Task.WaitAsync(admission);

        admission.ThrowIfCancellationRequested();
        observer?.WriteStarted();

        if (held && Write is { } write)
            await write.Task.WaitAsync(session);

        await SendAsync(data, CancellationToken.None);

        if (held)
            Written.TrySetResult();
    }
}
