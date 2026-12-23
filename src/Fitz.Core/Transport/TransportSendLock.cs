namespace Cntryl.Fitz;

/// <summary>Lets one frame write run at a time on a transport.</summary>
sealed class TransportSendLock : IDisposable
{
    readonly SemaphoreSlim _gate = new(1, 1);

    /// <summary>Waits for the turn to write. The caller must call <see cref="Exit"/>.</summary>
    /// <param name="session">Ends the wait when the owning session ends.</param>
    /// <param name="admission">Ends the wait when the sender gives up.</param>
    internal async ValueTask EnterAsync(CancellationToken session, CancellationToken admission)
    {
        if (_gate.Wait(0))
            return;

        using var queued = admission != session
            ? CancellationTokenSource.CreateLinkedTokenSource(admission, session)
            : null;
        await _gate.WaitAsync(queued?.Token ?? admission).ConfigureAwait(false);
    }

    /// <summary>Waits for the current write to end so the transport can close.</summary>
    /// <param name="ct">Bounds the wait.</param>
    internal Task EnterForCloseAsync(CancellationToken ct) => _gate.WaitAsync(ct);

    internal void Exit() => _gate.Release();

    public void Dispose() => _gate.Dispose();
}
