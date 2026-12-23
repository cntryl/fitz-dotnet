namespace Cntryl.Fitz;

/// <summary>
/// Lets one frame write run at a time on a transport, and fails queued senders once it is disposed.
/// </summary>
sealed class TransportSendLock : IAsyncDisposable
{
    readonly SemaphoreSlim _gate = new(1, 1);
    readonly CancellationTokenSource _disposing = new();

    /// <summary>Waits for the turn to write. The caller must call <see cref="Exit"/>.</summary>
    /// <param name="session">Ends the wait when the owning session ends.</param>
    /// <param name="admission">Ends the wait when the sender gives up.</param>
    /// <exception cref="ConnectionException">The transport is disposed; nothing was sent.</exception>
    internal async ValueTask EnterAsync(CancellationToken session, CancellationToken admission)
    {
        try
        {
            if (!_disposing.IsCancellationRequested && _gate.Wait(0))
                return;

            using var queued = CancellationTokenSource.CreateLinkedTokenSource(admission, session, _disposing.Token);
            await _gate.WaitAsync(queued.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            admission.ThrowIfCancellationRequested();
            session.ThrowIfCancellationRequested();
            throw ConnectionException.BeforeSend("Transport is closed.");
        }
        catch (ObjectDisposedException)
        {
            throw ConnectionException.BeforeSend("Transport is closed.");
        }
    }

    /// <summary>Waits for the current write to end so the transport can close.</summary>
    /// <param name="ct">Bounds the wait.</param>
    internal Task EnterForCloseAsync(CancellationToken ct) => _gate.WaitAsync(ct);

    internal void Exit() => _gate.Release();

    /// <summary>Fails queued and later senders. The write in progress is not affected.</summary>
    internal Task FailQueuedAsync() => _disposing.CancelAsync();

    /// <summary>Waits for the write in progress, then releases the lock's resources.</summary>
    public async ValueTask DisposeAsync()
    {
        await _disposing.CancelAsync().ConfigureAwait(false);
        await _gate.DrainAndDisposeAsync().ConfigureAwait(false);
        _disposing.Dispose();
    }
}
