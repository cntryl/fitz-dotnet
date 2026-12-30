using Cntryl.Fitz.Observability;
using Cntryl.Fitz.Protocol;
using Cntryl.Fitz.Runtime;

namespace Cntryl.Fitz.Domains.Lease;

/// <summary>
/// The default <see cref="ILease"/>. Obtained from <see cref="LeaseClient.AcquireAsync"/>.
/// </summary>
/// <remarks>
/// Fencing-token rotation is serialized, and the handle closes itself when a renewal outcome
/// is uncertain rather than assuming continued ownership.
/// </remarks>
sealed class LeaseHandle : ILease
{
    static readonly TimeSpan CleanupBudget = TimeSpan.FromSeconds(5);

    readonly Func<ushort, ReadOnlyMemory<byte>, CancellationToken, ValueTask<ReadOnlyMemory<byte>>> _request;
    readonly SessionLatch _session;
    readonly HandleContext _context;
    readonly string _ownerId;
    bool _disposed;
    readonly SemaphoreSlim _operationGate = new(1, 1);
    readonly CancellationTokenSource _closing = new();
    readonly CancellationToken _closingToken;
    readonly TaskCompletionSource _connectionLost = new(TaskCreationOptions.RunContinuationsAsynchronously);
    readonly TaskCompletionSource _fencingTokenChanged = new(TaskCreationOptions.RunContinuationsAsynchronously);

    internal LeaseHandle(
        Func<ushort, ReadOnlyMemory<byte>, CancellationToken, ValueTask<ReadOnlyMemory<byte>>> request,
        string route,
        ulong token,
        Func<Action, IDisposable>? registerOnDisconnect = null,
        HandleContext? context = null,
        string ownerId = "",
        bool termIsUnknown = false
    )
    {
        _request = request;
        _context = context ?? HandleContext.Default;
        _ownerId = ownerId;
        TermIsUnknown = termIsUnknown;
        _closingToken = _closing.Token;
        Route = route;
        FencingToken = token;
        _session = new SessionLatch(registerOnDisconnect, () => _connectionLost.TrySetResult());
    }

    /// <inheritdoc />
    public string Route { get; }

    /// <inheritdoc />
    public ulong FencingToken { get; private set; }

    /// <summary>
    /// Whether the broker answered the acquisition with a lease it already held, whose remaining
    /// term it neither extends nor reports.
    /// </summary>
    internal bool TermIsUnknown { get; }

    internal Task ConnectionLost => _connectionLost.Task;

    internal Task FencingTokenChanged => _fencingTokenChanged.Task;

    internal void Invalidate() => MarkClosed();

    /// <inheritdoc />
    public async Task ExtendAsync(TimeSpan ttl, CancellationToken ct = default)
    {
        var ttlSecs = WireDuration.ToSeconds(ttl, nameof(ttl));
        ArgumentOutOfRangeException.ThrowIfZero(ttlSecs, nameof(ttl));
        await EnterAsync(ct).ConfigureAwait(false);

        try
        {
            ThrowIfClosed();

            try
            {
                if (Operations.LeaseRenew.IsEnabled)
                {
                    await FitzOperation.RunAsync(Operations.LeaseRenew, _context.Observability, Route, (this, ttlSecs, ct),
                        static s => s.Item1.SendTokenTtlAsync(MessageTypes.LeaseRenew, s.ttlSecs, "EXTEND", s.ct)).ConfigureAwait(false);
                }
                else
                {
                    await SendTokenTtlAsync(MessageTypes.LeaseRenew, ttlSecs, "EXTEND", ct).ConfigureAwait(false);
                }
            }
            catch (Exception error) when (error is not LeaseException { Status: 1, ErrorEffect: 0 } &&
                !FitzRequestOutcome.WasNotSent(error))
            {
                MarkClosed();
                throw;
            }
        }
        finally
        {
            _operationGate.Release();
        }
    }

    /// <inheritdoc />
    public async Task ReleaseAsync(CancellationToken ct = default)
    {
        await EnterAsync(ct).ConfigureAwait(false);

        try
        {
            await ReleaseCoreAsync(ct).ConfigureAwait(false);
        }
        finally
        {
            _operationGate.Release();
        }
    }

    /// <summary>Releases the lease on a best-effort, bounded basis.</summary>
    /// <returns>A task that completes once cleanup finishes.</returns>
    /// <remarks>
    /// Waits for an in-progress extend or release to finish first; queued calls fail as closed.
    /// </remarks>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, true))
        {
            return;
        }

        await _closing.CancelAsync().ConfigureAwait(false);
        await _operationGate.DrainAndDisposeAsync().ConfigureAwait(false);
        _closing.Dispose();

        try
        {
            if (!_session.IsClosed)
            {
                using var cleanupDeadline = new CancellationTokenSource(CleanupBudget, _context.Time);
                await ReleaseCoreAsync(cleanupDeadline.Token).ConfigureAwait(false);
            }
        }
        catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
        {
            // Best-effort cleanup must not replace an exception leaving an await-using scope.
        }
        finally
        {
            MarkClosed();
        }
    }

    async Task EnterAsync(CancellationToken ct)
    {
        if (!await _operationGate.TryEnterAsync(_closingToken, ct).ConfigureAwait(false))
            throw ClosedException();
    }

    // Callers hold the gate, or have drained it during disposal.
    Task ReleaseCoreAsync(CancellationToken ct) =>
        Operations.LeaseRelease.IsEnabled
            ? FitzOperation.RunAsync(Operations.LeaseRelease, _context.Observability, Route, (this, ct),
                static s => s.Item1.SendReleaseAsync(s.ct))
            : SendReleaseAsync(ct);

    async Task SendReleaseAsync(CancellationToken ct)
    {
        ThrowIfClosed();
        using var writer = _context.CreateWriter(control: true);
        writer.WriteString(Route);
        writer.WriteString(_ownerId);
        writer.WriteU64(FencingToken);
        var response = await _request(MessageTypes.LeaseRelease, writer.WrittenMemory, ct).ConfigureAwait(false);
        var reader = LeaseWireHelpers.ReadSuccess(response, "RELEASE");

        if (!reader.IsEof)
        {
            throw new LeaseException("RELEASE response has trailing bytes", "RELEASE_INVALID_RESPONSE");
        }


        MarkClosed();
    }

    async Task SendTokenTtlAsync(ushort messageType, ulong ttlSecs, string operation, CancellationToken ct)
    {
        ThrowIfClosed();

        using var writer = _context.CreateWriter(control: true);
        writer.WriteString(Route);
        writer.WriteString(_ownerId);
        writer.WriteU64(FencingToken);
        writer.WriteU64(ttlSecs);
        var response = await _request(messageType, writer.WrittenMemory, ct).ConfigureAwait(false);
        var reader = LeaseWireHelpers.ReadSuccess(response, operation);

        if (reader.RemainingBytes >= 8)
        {
            var previousToken = FencingToken;
            var renewedToken = reader.ReadU64();

            if (!reader.IsEof)
            {
                throw new LeaseException($"{operation} response has trailing bytes", $"{operation}_INVALID_RESPONSE");
            }


            FencingToken = renewedToken;

            if (renewedToken != previousToken)
            {
                _fencingTokenChanged.TrySetResult();
            }
        }
        else
        {
            throw new LeaseException($"{operation} response missing fencing token", $"{operation}_INVALID_RESPONSE");
        }
    }

    void ThrowIfClosed()
    {
        if (_session.IsClosed)
            throw ClosedException();
    }

    static LeaseException ClosedException() =>
        new("Lease handle is no longer valid after disconnect", "CLOSED");

    void MarkClosed() => _session.TryClose();
}
