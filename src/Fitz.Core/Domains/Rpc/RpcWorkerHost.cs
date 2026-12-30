using System.Diagnostics;
using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Observability;
using Cntryl.Fitz.Protocol;
using Cntryl.Fitz.Runtime;

namespace Cntryl.Fitz.Domains.Rpc;

/// <summary>
/// The worker side of RPC: registers local workers with the broker, routes inbound requests to
/// the most specific matching worker within its concurrency limit, and handles cancellation.
/// </summary>
/// <remarks>
/// An inbound request is queued until the dispatcher claims it. A broker cancellation removes a
/// queued request or signals the claimed invocation, including while its final reply is pending.
/// Every request the dispatcher took ends with one terminal response, unless the broker cancelled
/// it, and then a cleanup acknowledgement to the broker.
/// </remarks>
sealed class RpcWorkerHost : IDisposable
{
    // How long the broker has to confirm that an abandoned registration is gone.
    static readonly TimeSpan WithdrawalBudget = TimeSpan.FromSeconds(5);

    // A timer can fire early by up to one tick of the system clock.
    static readonly TimeSpan TimerResolution = TimeSpan.FromMilliseconds(20);

    // Upper bound for registrations in flight while a reconnect restores them.
    const int MaxConcurrentRestores = 16;

    readonly object _owner;
    readonly FitzConnection? _connection;
    readonly IDisposable? _disconnectRegistration;
    readonly Func<ushort, ReadOnlyMemory<byte>, CancellationToken, ValueTask<ReadOnlyMemory<byte>>> _request;
    readonly RpcSessionSend _send;
    readonly Func<ushort, Action<ReadOnlyMemory<byte>>, IDisposable> _registerNotificationHandler;
    readonly Action _ensureLifecycleHandler;
    readonly Func<Func<CancellationToken, ValueTask>, IDisposable>? _onReconnect;
    readonly Func<CancellationToken>? _getConnectionClosedToken;
    readonly AsyncHandlerDispatch? _dispatchAsyncHandler;
    readonly Action<Exception>? _onWorkerError;
    readonly Action<int, int>? _onWorkerSaturated;
    readonly TimeProvider _time;
    readonly FitzObservabilityOptions? _observability;

    readonly Lock _sync = new();
    readonly Dictionary<string, LocalWorker> _workers = [with(StringComparer.Ordinal)];
    readonly Dictionary<string, Task> _withdrawals = [with(StringComparer.Ordinal)];
    readonly Dictionary<Guid, QueuedInvocation> _queued = [];
    readonly Dictionary<Guid, CancellationTokenSource> _claimed = [];
    TaskCompletionSource _availability = new(TaskCreationOptions.RunContinuationsAsynchronously);
    int _invocationCount;
    int _waitingCount;
    IDisposable? _requestRegistration;
    IDisposable? _reconnectRegistration;
    bool _disposed;

    internal RpcWorkerHost(
        object owner,
        Func<ushort, ReadOnlyMemory<byte>, CancellationToken, ValueTask<ReadOnlyMemory<byte>>> request,
        RpcSessionSend send,
        Func<ushort, Action<ReadOnlyMemory<byte>>, IDisposable> registerNotificationHandler,
        Action ensureLifecycleHandler,
        Func<Func<CancellationToken, ValueTask>, IDisposable>? onReconnect,
        Func<CancellationToken>? getConnectionClosedToken,
        AsyncHandlerDispatch? dispatchAsyncHandler,
        Action<Exception>? onWorkerError,
        Action<int, int>? onWorkerSaturated,
        TimeProvider time,
        FitzObservabilityOptions? observability,
        FitzConnection? connection
    )
    {
        _connection = connection;
        _disconnectRegistration = connection?.OnDisconnect(DiscardClosedQueued);
        _observability = observability;
        _time = time;
        _owner = owner;
        _request = request;
        _send = send;
        _registerNotificationHandler = registerNotificationHandler;
        _ensureLifecycleHandler = ensureLifecycleHandler;
        _onReconnect = onReconnect;
        _getConnectionClosedToken = getConnectionClosedToken;
        _dispatchAsyncHandler = dispatchAsyncHandler;
        _onWorkerError = onWorkerError;
        _onWorkerSaturated = onWorkerSaturated;
    }

    /// <summary>Registers a worker for a validated pattern.</summary>
    internal async Task<RpcWorkerRegistration> RegisterAsync(
        string pattern,
        Func<RpcRequest, IRpcResponseWriter, CancellationToken, ValueTask> handler,
        uint maxConcurrency,
        CancellationToken ct
    )
    {
        ct.ThrowIfCancellationRequested();
        var worker = new LocalWorker(pattern, handler, maxConcurrency);
        await AddAsync(pattern, worker, ct).ConfigureAwait(false);
        SubscriptionSession? session = null;
        var sent = false;
        var abandoned = false;

        // A caller that gives up does not wait for the send, so the write can still start afterwards.
        void OnSending()
        {
            lock (_sync)
            {
                sent = true;

                if (!abandoned || session is not { } used)
                    return;

                // The next caller may have claimed the pattern already. It then has to withdraw this
                // registration too if it gives up.
                if (_workers.TryGetValue(pattern, out var next))
                    next.Inherited = used;
                else
                    StartWithdrawalLocked(pattern, used);
            }
        }

        try
        {
            session = await ReadySessionAsync(ct).ConfigureAwait(false);
            sent = session.Value.Connection is null;
            await SubscribeWireAsync(pattern, maxConcurrency, session.Value with { OnSending = OnSending }, ct).ConfigureAwait(false);
            lock (_sync)
            {
                ObjectDisposedException.ThrowIf(_disposed, _owner);
                _reconnectRegistration ??= _onReconnect?.Invoke(ResubscribeAsync);

                if (!session.Value.IsCurrent)
                    throw new ConnectionException("The worker registration belongs to an ended session.");

                worker.Session = session;
            }
        }
        catch (Exception error)
        {
            lock (_sync)
            {
                RemoveLocked(pattern);
                abandoned = true;

                var held = session is { } used && sent && MayBeRegistered(error) ? used : worker.Inherited;

                if (held is { } registered)
                    StartWithdrawalLocked(pattern, registered);
            }
            throw;
        }

        return new RpcWorkerRegistration(
            pattern,
            token => UnregisterAsync(pattern, token),
            token => ReleaseAsync(pattern, worker, token),
            _time);
    }

    // Claims the pattern. An earlier registration still being withdrawn goes first, because its
    // UNREGISTER would otherwise remove the new one.
    async ValueTask AddAsync(string pattern, LocalWorker worker, CancellationToken ct)
    {
        while (true)
        {
            Task? withdrawal;
            lock (_sync)
            {
                ObjectDisposedException.ThrowIf(_disposed, _owner);

                if (_workers.ContainsKey(pattern))
                    throw new RpcException($"worker pattern '{pattern}' is already registered", "ALREADY_REGISTERED");

                if (!_withdrawals.TryGetValue(pattern, out withdrawal))
                {
                    _workers[pattern] = worker;
                    EnsureRequestHandlerLocked();
                    NotifyAvailabilityLocked();
                    return;
                }
            }

            await (_connection?.WaitForWithdrawalAsync(withdrawal, ct) ?? withdrawal.WaitAsync(ct)).ConfigureAwait(false);
        }
    }

    // Only a pre-send failure or a broker rejection without effect rules a registration out.
    static bool MayBeRegistered(Exception error) =>
        !FitzRequestOutcome.WasNotSent(error) && error is not RpcException { ErrorEffect: 0 };

    void StartWithdrawalLocked(string pattern, SubscriptionSession session)
    {
        // The broker drops every registration of a session that ended.
        if (_disposed || session.Closed.IsCancellationRequested)
            return;

        _withdrawals[pattern] = Task.Run(() => WithdrawAsync(pattern, session));
    }

    // Removes a registration the broker may still hold. Ends the session if the broker does not
    // confirm, so calls cannot keep arriving for a worker that is gone.
    async Task WithdrawAsync(string pattern, SubscriptionSession session)
    {
        try
        {
            await session.WithdrawAsync(
                (current, ct) => UnsubscribeWireAsync(pattern, current, ct), WithdrawalBudget, _time, CancellationToken.None).ConfigureAwait(false);
        }
        finally
        {
            lock (_sync)
                _withdrawals.Remove(pattern);
        }
    }

    SubscriptionSession CurrentSession() => new(_connection, CurrentConnectionClosed());

    async ValueTask<SubscriptionSession> ReadySessionAsync(CancellationToken ct)
    {
        var session = CurrentSession();

        return session.IsCurrent || session.Connection is not { } connection
            ? session
            : new SubscriptionSession(connection, await connection.WaitUntilReadyAsync(connection.Timeout, ct).ConfigureAwait(false));
    }

    /// <summary>Applies a broker cancellation to the request with <paramref name="invocationId"/>.</summary>
    internal void Cancel(Guid invocationId)
    {
        QueuedInvocation? discarded = null;
        lock (_sync)
        {
            if (_disposed)
                return;

            if (_claimed.TryGetValue(invocationId, out var cancellation))
            {
                // CancelAsync marks the token before dispatching its callbacks.
                _ = CancelAsync(cancellation);
                return;
            }

            if (_queued.Remove(invocationId, out discarded))
            {
                discarded.Discard();
            }
        }

        // The broker closes this session unless every cancellation is acknowledged, so one for an
        // invocation that already finished is answered too. The broker ignores duplicates.
        _ = discarded is null
            ? SendCleanupAckAsync(RpcWire.GuidToNetworkBytes(invocationId), CurrentConnectionClosed())
            : SendCleanupAckAsync(discarded.CorrelationId, discarded.ConnectionClosed);
    }

    CancellationToken CurrentConnectionClosed() => _getConnectionClosedToken?.Invoke() ?? CancellationToken.None;

    /// <summary>Drops every worker and cancels running invocations.</summary>
    public void Dispose()
    {
        CancellationTokenSource[] claimed;
        lock (_sync)
        {
            if (_disposed)
                return;

            _disposed = true;
            _disconnectRegistration?.Dispose();
            _requestRegistration?.Dispose();
            _requestRegistration = null;
            _reconnectRegistration?.Dispose();
            _reconnectRegistration = null;
            _workers.Clear();
            claimed = [.. _claimed.Values];
            _claimed.Clear();

            foreach (var queued in _queued.Values)
                queued.Discard();

            _queued.Clear();
        }

        foreach (var cancellation in claimed)
            _ = CancelAsync(cancellation);
    }

    void EnsureRequestHandlerLocked()
    {
        if (_requestRegistration is not null)
            return;

        _ensureLifecycleHandler();
        _requestRegistration = _registerNotificationHandler(MessageTypes.RpcRequest, OnRequest);
    }

    void DiscardClosedQueued()
    {
        lock (_sync)
        {
            foreach (var (id, queued) in _queued)
            {
                if (queued.ConnectionClosed.IsCancellationRequested)
                {
                    _queued.Remove(id);
                    queued.Discard();
                }
            }
        }
    }

    void OnRequest(ReadOnlyMemory<byte> payload)
    {
        var receivedAt = _time.GetTimestamp();
        var connectionClosed = CurrentConnectionClosed();
        BufferBudget.Credit credit = default;

        if (_connection is { } connection && !connection.ReceiveBudget.TryTake(
                BufferBudget.FrameCharge(2 * payload.Length), false, out credit))
        {
            if (RpcWire.PeekCorrelationId(payload) is { } id)
            {
                ReportSaturated();
                _ = RejectBusyAsync(id, connectionClosed);
            }

            return;
        }


        try
        {
            if (RpcWire.TryDecodeRequest(payload) is not { } request)
            {
                return;
            }

            bool matched;
            var parent = Multiplexer.DeliveryTraceContext;
            var queued = parent == default
                ? new QueuedInvocation(request, receivedAt, connectionClosed)
                : new TracedInvocation(request, receivedAt, parent, connectionClosed);
            lock (_sync)
            {
                if (_disposed || connectionClosed.IsCancellationRequested)
                {
                    return;
                }

                matched = FindWorkerLocked(request.Route, requireCapacity: false) is not null;

                if (matched)
                {
                    if (_claimed.ContainsKey(queued.Id) || !_queued.TryAdd(queued.Id, queued))
                    {
                        return;
                    }

                    queued.Credit = credit;
                    credit = default;
                }
            }

            if (!matched)
            {
                _ = RejectUnmatchedAsync(request, connectionClosed);
                return;
            }

            if (_dispatchAsyncHandler is null)
            {
                _ = DispatchAsync(queued, reject: false, CancellationToken.None);
                return;
            }

            if (!_dispatchAsyncHandler(
                handler: token => new ValueTask(DispatchAsync(queued, reject: false, token)),
                onRejected: rejected => { _ = DispatchAsync(queued, reject: true, CancellationToken.None); }))
            {
                _ = DispatchAsync(queued, reject: true, CancellationToken.None);
            }
        }
        finally
        {
            credit.Dispose();
        }
    }

    // Claims a queued request and runs it, or rejects it as busy when the dispatcher is saturated.
    async Task DispatchAsync(QueuedInvocation queued, bool reject, CancellationToken ct)
    {
        RpcInboundRequest request;
        BufferBudget.Credit credit;
        CancellationTokenSource cancellation;
        lock (_sync)
        {
            if (!_queued.Remove(queued.Id) || queued.Request is not { } claimed)
                return;

            request = claimed;
            queued.Request = null;
            credit = queued.Credit;
            queued.Credit = default;
            cancellation = new CancellationTokenSource();
            _claimed.Add(queued.Id, cancellation);
        }

        using var cancellationScope = cancellation;

        try
        {
            if (Operations.RpcProcess.IsEnabled)
                await ObserveProcessingAsync(request, queued, reject, cancellation.Token, ct).ConfigureAwait(false);
            else
                await ProcessAsync(request, queued, reject, cancellation.Token, ct).ConfigureAwait(false);
        }
        finally
        {
            credit.Dispose();
            await AcknowledgeAndForgetAsync(request.InvocationId, queued.CorrelationId, queued.ConnectionClosed, cancellation.Token)
                .ConfigureAwait(false);
        }
    }

    Task ProcessAsync(RpcInboundRequest request, QueuedInvocation queued, bool reject, CancellationToken brokerCancellation, CancellationToken ct) =>
        reject
            ? RejectAsync(request.CorrelationId, Busy(), queued.ConnectionClosed, brokerCancellation)
            : InvokeAsync(request, queued.ReceivedAt, queued.ConnectionClosed, brokerCancellation, ct);

    async Task ObserveProcessingAsync(
        RpcInboundRequest request,
        QueuedInvocation queued,
        bool reject,
        CancellationToken brokerCancellation,
        CancellationToken ct
    )
    {
        // Without a remote parent the span starts a new trace, not a child of whatever the
        // dispatcher's thread happened to capture. Returning restores the ambient activity.
        Activity.Current = null;
        var parent = queued is TracedInvocation traced ? traced.TraceContext : default;
        using var operation = FitzOperation.Start(Operations.RpcProcess, _observability, request.Route, parent);

        if (reject)
            operation.Fail(FitzErrorCodes.RpcBackpressure);

        await ProcessAsync(request, queued, reject, brokerCancellation, ct).ConfigureAwait(false);
    }

    async Task InvokeAsync(
        RpcInboundRequest request,
        long receivedAt,
        CancellationToken connectionClosed,
        CancellationToken brokerCancellation,
        CancellationToken ct
    )
    {
        try
        {
            if (connectionClosed.IsCancellationRequested)
                return;

            var writer = new RpcResponseWriter(_send, request.CorrelationId, connectionClosed, _connection);
            await using var writerScope = writer.ConfigureAwait(false);
            var remaining = RemainingBudget(request, receivedAt);
            using var budget = remaining is { } initialBudget ? new CancellationTokenSource(initialBudget, _time) : null;
            using var invocation = CancellationTokenSource.CreateLinkedTokenSource(
                ct,
                connectionClosed,
                brokerCancellation,
                budget?.Token ?? CancellationToken.None);

            lock (_sync)
                _invocationCount++;

            LocalWorker? reserved = null;

            try
            {
                if (remaining == TimeSpan.Zero)
                    await invocation.CancelAsync().ConfigureAwait(false);

                try
                {
                    reserved = await ReserveAsync(request.Route, invocation.Token).ConfigureAwait(false);

                    if (reserved is null)
                    {
                        FitzOperation.Performing(Operations.RpcProcess)?.Fail(FitzErrorCodes.RpcBackpressure);
                        ReportSaturated();
                        await RejectAsync(request.CorrelationId, Busy(), connectionClosed, brokerCancellation).ConfigureAwait(false);
                        return;
                    }


                    await reserved.Handler(
                        new RpcRequest(request.Route, request.Body, RemainingBudget(request, receivedAt), _time),
                        writer,
                        invocation.Token).ConfigureAwait(false);
                    FitzOperation.Performing(Operations.RpcProcess)?.Succeed();
                }
                catch (OperationCanceledException) when (invocation.IsCancellationRequested)
                {
                }
            }
            catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
            {
                FitzOperation.Performing(Operations.RpcProcess)?.Fail(error);

                try
                {
                    var failure = RanOutOfTime(error)
                        ? RpcWire.EncodeTerminalError(FitzErrorCodes.RpcTimeout, "Local RPC worker ran out of time", errorClass: 7)
                        : RpcWire.EncodeTerminalError(FitzErrorCodes.RpcBackendError, "Local RPC worker failed");
                    await writer.TryEndAsync(failure, brokerCancellation).ConfigureAwait(false);
                }
                catch (Exception sendError) when (ExceptionPolicy.IsRecoverable(sendError))
                {
                    // The handler's failure is the one to report; the lost error frame only
                    // means the caller times out instead of seeing this error.
                    throw new AggregateException(error, sendError);
                }

                throw;
            }
            finally
            {
                lock (_sync)
                {
                    _invocationCount--;

                    if (reserved is not null)
                    {
                        reserved.Gate.Release();
                        NotifyAvailabilityLocked();
                    }
                }
            }

            // The broker already answered the caller of a call it cancelled.
            if (writer.IsEnded || brokerCancellation.IsCancellationRequested || connectionClosed.IsCancellationRequested)
                return;

            await EndUnfinishedAsync(writer, TimedOut(), reserved is not null, invocation.IsCancellationRequested, brokerCancellation)
                .ConfigureAwait(false);

            bool TimedOut() =>
                ct.IsCancellationRequested || remaining == TimeSpan.Zero || budget is { IsCancellationRequested: true };

            // Along a chain of calls the budget ends at the last worker first. That must still be a
            // timeout for the first caller, whichever clock or error reports it here.
            bool RanOutOfTime(Exception error) => TimedOut() ||
                error is RpcException { DomainCode: FitzErrorCodes.RpcTimeout } ||
                (error is OperationCanceledException && RemainingBudget(request, receivedAt) < TimerResolution);
        }
        catch (Exception exception) when (ExceptionPolicy.IsRecoverable(exception))
        {
            ReportError(exception);
        }
    }

    // Ends a response the handler left open. Otherwise the caller waits for the broker's deadline,
    // and the broker then waits for a cleanup acknowledgement it already discarded.
    async Task EndUnfinishedAsync(RpcResponseWriter writer, bool timedOut, bool started, bool cancelled, CancellationToken brokerCancellation)
    {
        // A handler that never started applied nothing, so the call is safe to repeat.
        var effect = started ? (byte)1 : (byte)0;
        var code = timedOut ? FitzErrorCodes.RpcTimeout : FitzErrorCodes.RpcBackendError;
        var error = timedOut
            ? RpcWire.EncodeTerminalError(code, "Local RPC worker did not finish in time", errorClass: 7, effect)
            : RpcWire.EncodeTerminalError(code, "Local RPC worker did not end its response", errorClass: 6, effect);

        if (!await writer.TryEndAsync(error, brokerCancellation).ConfigureAwait(false))
            return;

        FitzOperation.Performing(Operations.RpcProcess)?.Fail(code);

        if (!cancelled)
            ReportError(new InvalidOperationException("The RPC worker handler returned without ending its response."));
    }

    // The caller's budget less the time since the request arrived, floored at zero.
    TimeSpan? RemainingBudget(RpcInboundRequest request, long receivedAt)
    {
        if (request.Budget is not { } budget)
            return null;

        var remaining = budget - _time.GetElapsedTime(receivedAt);
        return remaining > TimeSpan.Zero ? remaining : TimeSpan.Zero;
    }

    // Takes one unit of a matching worker's concurrency, waiting while every matching worker is
    // busy. Returns null when no worker matches or the bounded wait queue is full.
    async ValueTask<LocalWorker?> ReserveAsync(string route, CancellationToken ct)
    {
        var waiting = false;

        try
        {
            while (true)
            {
                Task available;
                lock (_sync)
                {
                    if (FindWorkerLocked(route, requireCapacity: true) is { } free && free.Gate.Wait(0, CancellationToken.None))
                        return free;

                    if (FindWorkerLocked(route, requireCapacity: false) is null)
                        return null;

                    if (!waiting)
                    {
                        // The broker limits admission independently for each overlapping
                        // registration. Local credit can therefore be released in a different
                        // order; retain a bounded wait rather than spuriously reject that work.
                        var capacity = _workers.Values.Sum(static worker => checked((int)worker.MaxConcurrency));

                        if (_waitingCount >= capacity)
                            return null;

                        _waitingCount++;
                        waiting = true;
                    }


                    available = _availability.Task;
                }

                await available.WaitAsync(ct).ConfigureAwait(false);
                ct.ThrowIfCancellationRequested();
            }
        }
        finally
        {
            if (waiting)
            {
                lock (_sync)
                    _waitingCount--;
            }
        }
    }

    // An exact registration wins; otherwise the most specific matching pattern, ties broken ordinally.
    LocalWorker? FindWorkerLocked(string route, bool requireCapacity)
    {
        if (_workers.TryGetValue(route, out var exact) && (!requireCapacity || exact.Gate.CurrentCount > 0))
            return exact;

        string? bestPattern = null;
        LocalWorker? best = null;
        (int LiteralSegments, int SingleWildcards, int SegmentCount) bestSpecificity = default;

        foreach (var (pattern, worker) in _workers)
        {
            if ((requireCapacity && worker.Gate.CurrentCount == 0) || !RouteValidation.MatchesPattern(route, pattern))
                continue;

            var specificity = worker.Specificity;

            if (bestPattern is null || specificity.CompareTo(bestSpecificity) > 0 ||
                (specificity == bestSpecificity && string.CompareOrdinal(pattern, bestPattern) < 0))
            {
                bestPattern = pattern;
                best = worker;
                bestSpecificity = specificity;
            }
        }


        return best;
    }

    static (int LiteralSegments, int SingleWildcards, int SegmentCount) GetPatternSpecificity(string pattern)
    {
        var pathStart = pattern.IndexOf("://", StringComparison.Ordinal) + 3;
        var path = pattern.AsSpan(pathStart);
        var segmentCount = 0;
        var literals = 0;
        var singleWildcards = 0;

        foreach (var range in path.Split('/'))
        {
            segmentCount++;
            var segment = path[range];

            if (segment is "*")
                singleWildcards++;
            else if (segment is not "**")
                literals++;
        }

        return (literals, singleWildcards, segmentCount);
    }

    void NotifyAvailabilityLocked()
    {
        var previous = _availability;
        _availability = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        previous.TrySetResult();
    }

    void RemoveLocked(string pattern)
    {
        _workers.Remove(pattern);
        NotifyAvailabilityLocked();

        if (_workers.Count == 0)
        {
            _reconnectRegistration?.Dispose();
            _reconnectRegistration = null;
        }
    }

    // Keeps the worker until the broker confirms, so a failed attempt can be repeated.
    async ValueTask UnregisterAsync(string pattern, CancellationToken ct)
    {
        var session = await ReadySessionAsync(ct).ConfigureAwait(false);
        await UnsubscribeWireAsync(pattern, session, ct).ConfigureAwait(false);
        lock (_sync)
            RemoveLocked(pattern);
    }

    // Always drops the worker, so a reconnect cannot bring it back. If the broker did not confirm,
    // the registration is withdrawn in the background.
    async ValueTask ReleaseAsync(string pattern, LocalWorker worker, CancellationToken ct)
    {
        try
        {
            await UnregisterAsync(pattern, ct).ConfigureAwait(false);
        }
        catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
        {
            lock (_sync)
            {
                RemoveLocked(pattern);

                if (worker.Session is { } session)
                    StartWithdrawalLocked(pattern, session);
            }
        }
    }

    // Registers every confirmed worker on the new session. A registration still in progress is not
    // restored: it waits for the new session or fails.
    async ValueTask ResubscribeAsync(CancellationToken ct)
    {
        (string Pattern, LocalWorker Worker)[] snapshot;
        lock (_sync)
            snapshot = [.. _workers.Where(static entry => entry.Value.Session is not null).Select(static entry => (entry.Key, entry.Value))];

        var session = CurrentSession();
        var degree = session.Connection?.SubscriptionRequestConcurrency(MaxConcurrentRestores) ?? MaxConcurrentRestores;
        var mayBeRegistered = new bool[snapshot.Length];

        async ValueTask RestoreOneAsync(int index, CancellationToken token)
        {
            var (pattern, worker) = snapshot[index];
            mayBeRegistered[index] = true;

            try
            {
                await SubscribeWireAsync(pattern, worker.MaxConcurrency, session, token).ConfigureAwait(false);
            }
            catch (Exception error) when (!MayBeRegistered(error))
            {
                mayBeRegistered[index] = false;
                throw;
            }
        }

        try
        {
            await Parallel.ForEachAsync(
                Enumerable.Range(0, snapshot.Length),
                new ParallelOptions { MaxDegreeOfParallelism = degree, CancellationToken = ct },
                RestoreOneAsync).ConfigureAwait(false);
        }
        catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
        {
            var registered = snapshot.Where((_, index) => mayBeRegistered[index]).Select(static entry => entry.Pattern);
            await RollBackRestoreAsync(registered, session, degree).ConfigureAwait(false);
            throw;
        }

        List<string> left = [];
        lock (_sync)
        {
            foreach (var (pattern, worker) in snapshot)
            {
                if (_workers.TryGetValue(pattern, out var current) && ReferenceEquals(current, worker))
                    worker.Session = session;
                else
                    left.Add(pattern);
            }
        }

        // These workers were dropped while REGISTER was in flight.
        foreach (var pattern in left)
            await UnsubscribeWireAsync(pattern, session, ct).ConfigureAwait(false);
    }

    // Best effort, so that the caller reports the original restore failure.
    async Task RollBackRestoreAsync(IEnumerable<string> patterns, SubscriptionSession session, int degree)
    {
        using var budget = new CancellationTokenSource(WithdrawalBudget, _time);
        var budgetToken = budget.Token;
        await Parallel.ForEachAsync(patterns, new ParallelOptions { MaxDegreeOfParallelism = degree }, async (pattern, _) =>
        {
            try
            {
                await UnsubscribeWireAsync(pattern, session, budgetToken).ConfigureAwait(false);
            }
            catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
            {
            }
        }).ConfigureAwait(false);
    }

    Task SubscribeWireAsync(string pattern, uint maxConcurrency, SubscriptionSession session, CancellationToken ct) =>
        Operations.RpcRegister.IsEnabled
            ? FitzOperation.RunAsync(Operations.RpcRegister, _observability, pattern, (this, pattern, maxConcurrency, session, ct),
                static s => s.Item1.SubscribeWireCoreAsync(s.pattern, s.maxConcurrency, s.session, s.ct))
            : SubscribeWireCoreAsync(pattern, maxConcurrency, session, ct);

    async Task SubscribeWireCoreAsync(string pattern, uint maxConcurrency, SubscriptionSession session, CancellationToken ct)
    {
        using var writer = _connection?.CreateWriter() ?? new BinaryBufferWriter();
        writer.WriteString(pattern);
        writer.WriteU32(maxConcurrency);
        writer.WriteU8(1);
        var response = await session.RequestAsync(_request, MessageTypes.RpcSubscribeWorker, writer.WrittenMemory, ct).ConfigureAwait(false);
        _ = RpcWire.ReadSuccess(response, "REGISTER");
    }

    Task UnsubscribeWireAsync(string pattern, SubscriptionSession session, CancellationToken ct) =>
        Operations.RpcUnregister.IsEnabled
            ? FitzOperation.RunAsync(Operations.RpcUnregister, _observability, pattern, (this, pattern, session, ct),
                static s => s.Item1.UnsubscribeWireCoreAsync(s.pattern, s.session, s.ct))
            : UnsubscribeWireCoreAsync(pattern, session, ct);

    async Task UnsubscribeWireCoreAsync(string pattern, SubscriptionSession session, CancellationToken ct)
    {
        using var writer = _connection?.CreateWriter(control: true) ?? new BinaryBufferWriter();
        writer.WriteString(pattern);
        var response = await session.RequestAsync(_request, MessageTypes.RpcUnsubscribeWorker, writer.WrittenMemory, ct).ConfigureAwait(false);
        _ = RpcWire.ReadSuccess(response, "UNREGISTER");
    }

    static byte[] Busy() =>
        RpcWire.EncodeTerminalError(FitzErrorCodes.RpcBackpressure, "Local RPC worker is overloaded", errorClass: 5, effect: 0);

    // The broker still routes here, for example while a worker is being withdrawn.
    Task RejectUnmatchedAsync(RpcInboundRequest request, CancellationToken connectionClosed) =>
        RejectAndAcknowledgeAsync(
            request.InvocationId,
            request.CorrelationId,
            RpcWire.EncodeTerminalError(FitzErrorCodes.RpcRouteNotRegistered, "No local RPC worker matches the route", errorClass: 9, effect: 0),
            connectionClosed);

    Task RejectBusyAsync(Guid id, CancellationToken connectionClosed) =>
        RejectAndAcknowledgeAsync(id, RpcWire.GuidToNetworkBytes(id), Busy(), connectionClosed);

    async Task RejectAndAcknowledgeAsync(Guid id, byte[] correlationId, byte[] error, CancellationToken connectionClosed)
    {
        using var cancellation = new CancellationTokenSource();

        lock (_sync)
        {
            if (_disposed || connectionClosed.IsCancellationRequested || _queued.ContainsKey(id) || !_claimed.TryAdd(id, cancellation))
                return;
        }

        try
        {
            await RejectAsync(correlationId, error, connectionClosed, cancellation.Token).ConfigureAwait(false);
        }
        finally
        {
            await AcknowledgeAndForgetAsync(id, correlationId, connectionClosed, cancellation.Token).ConfigureAwait(false);
        }
    }

    // Ends a request that no handler ran. A lost reply only means that the caller times out.
    async Task RejectAsync(byte[] correlationId, byte[] error, CancellationToken connectionClosed, CancellationToken brokerCancellation)
    {
        try
        {
            var writer = new RpcResponseWriter(_send, correlationId, connectionClosed, _connection);
            await using var writerScope = writer.ConfigureAwait(false);
            await writer.TryEndAsync(error, brokerCancellation).ConfigureAwait(false);
        }
        catch (Exception exception) when (ExceptionPolicy.IsRecoverable(exception))
        {
        }
    }

    async Task AcknowledgeAndForgetAsync(
        Guid id,
        byte[] correlationId,
        CancellationToken connectionClosed,
        CancellationToken brokerCancellation
    )
    {
        var write = brokerCancellation.IsCancellationRequested ? null : new CleanupAckWrite(brokerCancellation);
        var forgotten = false;

        try
        {
            await SendCleanupAckAsync(correlationId, connectionClosed, write).ConfigureAwait(false);

            lock (_sync)
            {
                // Older brokers can discard an acknowledgment sent before forwarding cancellation.
                // Wait for the first send to settle before taking capacity for a second one.
                if (_disposed || !brokerCancellation.IsCancellationRequested || write is not { StartedBeforeCancellation: true })
                {
                    _claimed.Remove(id);
                    forgotten = true;
                    return;
                }
            }

            await SendCleanupAckAsync(correlationId, connectionClosed).ConfigureAwait(false);
        }
        finally
        {
            if (!forgotten)
            {
                lock (_sync)
                    _claimed.Remove(id);
            }
        }
    }

    async Task SendCleanupAckAsync(byte[] correlationId, CancellationToken connectionClosed, IWriteObserver? observer = null)
    {
        if (connectionClosed.IsCancellationRequested)
            return;

        try
        {
            if (_connection is { } connection)
            {
                await connection.SendRpcCleanupAckAsync(correlationId, connectionClosed, observer).ConfigureAwait(false);
                return;
            }

            using var ack = new BinaryBufferWriter();
            ack.WriteU8(3);
            ack.WriteBytes(correlationId);
            observer?.WriteStarted();
            await _send(MessageTypes.RpcCancel, ack.WrittenMemory, connectionClosed, connectionClosed).ConfigureAwait(false);
        }
        catch (RequestQueueFullException exception)
        {
            _connection?.InvalidateRpcCleanupSession(exception, connectionClosed);
            ReportError(exception);
        }
        catch (Exception exception) when (ExceptionPolicy.IsRecoverable(exception))
        {
            ReportError(exception);
        }
    }

    sealed class CleanupAckWrite(CancellationToken brokerCancellation) : IWriteObserver
    {
        internal bool StartedBeforeCancellation { get; private set; }

        public void WriteStarted() => StartedBeforeCancellation = !brokerCancellation.IsCancellationRequested;
    }

    async Task CancelAsync(CancellationTokenSource cancellation)
    {
        try
        {
            await cancellation.CancelAsync().ConfigureAwait(false);
        }
        catch (ObjectDisposedException)
        {
        }
        catch (Exception exception) when (ExceptionPolicy.IsRecoverable(exception))
        {
            ReportError(exception);
        }
    }

    // Diagnostic sinks must not tear down notification dispatch.
    void ReportError(Exception exception)
    {
        try
        {
            _onWorkerError?.Invoke(exception);
        }
        catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
        {
        }
    }

    // Reports a request refused because every matching worker and the wait queue were full.
    void ReportSaturated()
    {
        int waiting;
        int running;
        lock (_sync)
        {
            waiting = _waitingCount;
            // The refused request is still tracked, but it is neither running nor waiting.
            running = Math.Max(0, _invocationCount - waiting - 1);
        }

        try
        {
            _onWorkerSaturated?.Invoke(running, waiting);
        }
        catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
        {
        }
    }

    /// <summary>A registered worker and its concurrency limit.</summary>
    sealed class LocalWorker(string pattern, Func<RpcRequest, IRpcResponseWriter, CancellationToken, ValueTask> handler, uint maxConcurrency)
    {
        internal (int LiteralSegments, int SingleWildcards, int SegmentCount) Specificity { get; } = GetPatternSpecificity(pattern);

        internal Func<RpcRequest, IRpcResponseWriter, CancellationToken, ValueTask> Handler { get; } = handler;

        internal uint MaxConcurrency { get; } = maxConcurrency;

        internal SemaphoreSlim Gate { get; } = new(checked((int)maxConcurrency), checked((int)maxConcurrency));

        /// <summary>The session that holds the broker's registration, once the broker confirmed it.</summary>
        internal SubscriptionSession? Session { get; set; }

        /// <summary>The session that may hold a registration of an earlier caller, which gave up.</summary>
        internal SubscriptionSession? Inherited { get; set; }
    }

    /// <summary>A received request waiting for the dispatcher; <see cref="Request"/> is cleared once claimed or discarded.</summary>
    class QueuedInvocation(RpcInboundRequest request, long receivedAt, CancellationToken connectionClosed)
    {
        internal Guid Id { get; } = request.InvocationId;

        internal byte[] CorrelationId { get; } = request.CorrelationId;

        internal RpcInboundRequest? Request { get; set; } = request;
        internal BufferBudget.Credit Credit { get; set; }

        internal void Discard()
        {
            Request = null;
            Credit.Dispose();
            Credit = default;
        }

        internal long ReceivedAt { get; } = receivedAt;

        internal CancellationToken ConnectionClosed { get; } = connectionClosed;
    }

    /// <summary>A received request that carried its caller's trace context.</summary>
    sealed class TracedInvocation(
        RpcInboundRequest request,
        long receivedAt,
        ActivityContext traceContext,
        CancellationToken connectionClosed
    ) : QueuedInvocation(request, receivedAt, connectionClosed)
    {
        internal ActivityContext TraceContext { get; } = traceContext;
    }
}
