using System.Diagnostics;
using System.Security.Cryptography;
using Cntryl.Fitz.Domains.Rpc;
using Cntryl.Fitz.Observability;
using Cntryl.Fitz.Protocol;
using Cntryl.Fitz.Runtime;

namespace Cntryl.Fitz.Connection;

/// <summary>
/// Owns the transport, the authenticated session, reconnection, and request correlation.
/// </summary>
/// <remarks>
/// Internal plumbing behind <see cref="FitzClient"/>; applications use <c>IFitzClient</c> instead.
/// Active subscriptions and worker registrations are restored after a reconnect.
/// </remarks>
sealed class FitzConnection : IAsyncDisposable
{
    const ushort UnauthorizedCode = 1;
    const ushort VersionMismatchCode = 50;
    static readonly TaskCompletionSource<bool> CompletedStateSignal = CreateCompletedStateSignal();
    static readonly CancellationToken ClosedConnectionToken = new(canceled: true);

    readonly Lock _gate = new();
    readonly ClientConfig _config;
    readonly Func<ITransport> _transportFactory;
    readonly Multiplexer _multiplexer;
    readonly BufferBudget _sendBudget;
    readonly BufferBudget _rpcCleanupBudget;
    readonly BufferBudget _oneWayBudget;
    internal BufferBudget ReceiveBudget { get; }

    /// <summary>Bounds how many RPC workers' final replies wait for room in the send queue at once.</summary>
    internal BufferBudget TerminalReplyWaits { get; } = new(1024);
    readonly ConnectionTelemetry _telemetry;
    readonly RequestMetrics? _requestMetrics;
    readonly ListenerRegistry<Func<CancellationToken, ValueTask>> _reconnectListeners = new();
    readonly ListenerRegistry<Action> _disconnectListeners = new();
    readonly Dictionary<string, AsyncHandlerDispatcher> _asyncHandlerDispatchers = [with(StringComparer.Ordinal)];
    readonly AsyncLocal<int> _restoreRequestDepth = new();
    // The connect attempt or reconnect loop this code runs inside.
    readonly AsyncLocal<CancellationTokenSource?> _insideAttempt = new();
    // Set once a callback of the running attempt waits for the client to close.
    readonly TaskCompletionSource _attemptWaitsForClose = new(TaskCreationOptions.RunContinuationsAsynchronously);
    internal event Action<Exception, CancellationToken>? NotificationDeliveryFailed;
    CancellationTokenSource _connectionClosedCts;
    CancellationToken _connectionClosedToken;
    RequestGate _requestGate;
    TaskCompletionSource<bool> _stateChanged = CompletedStateSignal;

    ITransport? _transport;
    ITransport? _goAwayTransport;
    Task? _receiveLoop;
    CancellationTokenSource? _receiveLoopCts;
    TaskCompletionSource<bool>? _authFailure;
    Task? _connectTask;
    CancellationTokenSource? _connectCts;
    Task? _reconnectTask;
    Task? _connectionLossTask;
    // Closes transports that no longer carry a session. Guarded by _gate.
    Task _transportCleanup = Task.CompletedTask;
    CancellationTokenSource? _reconnectCts;
    volatile bool _closeRequested;
    volatile bool _authRejected;
    // Whether the broker answered the latest connect attempt with a refusal, so repeating it is pointless.
    volatile bool _brokerRefusedAttempt;
    volatile bool _hasEstablishedSession;
    // Set when automatic reconnect gives up, until a session is established again. A manual attempt
    // leaves it set, because nothing retries that attempt.
    volatile bool _reconnectExhausted;
    int _readyWaiterCount;
    int _priorityReadyWaiterCount;
    volatile ConnectionState _state = ConnectionState.Disconnected;
    bool _disposed;
    // Negotiated limits and session identifiers are per-session and published as one immutable object.
    ServerCapabilities? _capabilities;
    long _nextCorrelationId;

    /// <summary>Creates a connection that builds its transport on demand.</summary>
    /// <param name="config">Configuration for the connection.</param>
    /// <param name="transportFactory">Creates a fresh transport for each connect attempt.</param>
    public FitzConnection(ClientConfig config, Func<ITransport> transportFactory)
        : this(config, transportFactory, TimeProvider.System)
    {
    }

    /// <summary>Creates a connection that builds its transport on demand and keeps time with <paramref name="time"/>.</summary>
    /// <param name="config">Configuration for the connection.</param>
    /// <param name="transportFactory">Creates a fresh transport for each connect attempt.</param>
    /// <param name="time">The clock for timeouts, retry and reconnect backoff, and domain timers.</param>
    internal FitzConnection(ClientConfig config, Func<ITransport> transportFactory, TimeProvider time)
    {
        _config = config ?? throw new ArgumentNullException(nameof(config));
        _config.Validate();
        _transportFactory = transportFactory ?? throw new ArgumentNullException(nameof(transportFactory));
        Time = time ?? throw new ArgumentNullException(nameof(time));
        _telemetry = new ConnectionTelemetry(_config, () => _state, () => Volatile.Read(ref _transport));

        if (_config.Observability?.Meter is { } meter)
            _requestMetrics = new RequestMetrics(meter, Time, ReadAdmission);

        var frameAllowance = BufferBudget.FrameCharge(config.MaxFrameSize);
        var cleanupAllowance = Math.Max(BufferBudget.FrameCharge(FrameCodec.MaxHeaderSize + 1 + RpcWire.CorrelationIdLength),
            frameAllowance / 4);
        _rpcCleanupBudget = new BufferBudget(cleanupAllowance);
        _sendBudget = new BufferBudget(config.MaxBufferedSendBytes - cleanupAllowance, 2 * frameAllowance - cleanupAllowance);
        ReceiveBudget = new BufferBudget(config.MaxBufferedReceiveBytes, frameAllowance);
        _oneWayBudget = new BufferBudget(2L + config.MaxRequestQueueSize, reserved: 1);
        _multiplexer = new Multiplexer(
            OnMultiplexerError,
            exception => ScheduleConnectionLoss(exception),
            timeProvider: time,
            metrics: _requestMetrics,
            onAbandonedSendFailed: ScheduleConnectionLoss, receiveBudget: ReceiveBudget);
        _requestGate = CreateRequestGate();
        _connectionClosedCts = new CancellationTokenSource();
        _connectionClosedToken = _connectionClosedCts.Token;
    }

    /// <summary>The current connection lifecycle state.</summary>
    public ConnectionState State => _state;

    /// <summary>
    /// Whether the Wire 3 handshake completed for the current session.
    /// </summary>
    /// <remarks>
    /// False until the broker sends its Wire 3 <c>HELLO</c> frame.
    /// </remarks>

    /// <summary>The capabilities advertised for the current session.</summary>
    public ServerCapabilities Capabilities => Volatile.Read(ref _capabilities) ?? ServerCapabilities.None;

    /// <summary>
    /// Validates the broker HELLO and completes authentication for its transport generation.
    /// </summary>
    ValueTask ApplyHelloAsync(ReadOnlyMemory<byte> payload, uint capabilityMask, ServerLimits? serverLimits, ITransport sessionTransport)
    {
        if (!ServerCapabilities.TryParse(payload.Span, out var capabilities))
        {
            throw new ProtocolException("HELLO payload is truncated or contains invalid negotiated limits.");
        }

        capabilities = capabilities with { CapabilityMask = capabilityMask, ServerLimits = serverLimits };

        TaskCompletionSource<bool>? authentication;
        lock (_gate)
        {
            if (!ReferenceEquals(Volatile.Read(ref _transport), sessionTransport))
            {
                return ValueTask.CompletedTask;
            }

            if (Volatile.Read(ref _capabilities) is not null)
            {
                throw new ProtocolException("Repeated HELLO cannot renegotiate an established session.");
            }

            Volatile.Write(ref _capabilities, capabilities);
            var inFlightLimit = Math.Min(capabilities.MaxInFlightRequests, (uint)_config.MaxInFlightRequests);
            _requestGate.SetMaxConcurrency((int)inFlightLimit, (int)Math.Min(capabilities.MaxInFlightRequests, int.MaxValue));
            authentication = _authFailure;
        }
        authentication?.TrySetResult(true);
        _telemetry.Log(FitzLogLevel.Debug, "fitz.connection.hello", new Dictionary<string, object?>
        {
            ["protocol_version"] = capabilities.ProtocolVersion,
            ["max_message_bytes"] = capabilities.MaxMessageBytes,
            ["max_in_flight"] = capabilities.MaxInFlightRequests,
            ["session_id"] = capabilities.SessionId,
            ["registration_limits_available"] = capabilities.ServerLimits is not null,
        });
        return ValueTask.CompletedTask;
    }

    /// <summary>
    /// Allocates an identifier that is unique among this connection's in-flight requests.
    /// Zero is reserved by the wire format and skipped.
    /// </summary>
    ulong NextCorrelationId()
    {
        while (true)
        {
            var current = Volatile.Read(ref _nextCorrelationId);

            if (current == -1)
            {
                throw new ProtocolException("Correlation identifiers exhausted; reconnect before another request.");
            }

            var next = unchecked(current + 1);

            if (Interlocked.CompareExchange(ref _nextCorrelationId, next, current) == current)
                return unchecked((ulong)next);
        }
    }

    static readonly TimeSpan DefaultRetryBackoff = TimeSpan.FromMilliseconds(100);
    static readonly TimeSpan DefaultRetryMaxBackoff = TimeSpan.FromSeconds(1);
    static readonly TimeSpan DefaultReconnectBackoff = TimeSpan.FromMilliseconds(250);
    static readonly TimeSpan DefaultReconnectMaxBackoff = TimeSpan.FromSeconds(5);
    static readonly TimeSpan DefaultTimeout = TimeSpan.FromSeconds(30);

    static readonly TimeSpan MaxTimerDelay = TimeSpan.FromMilliseconds(uint.MaxValue - 1);

    const string SessionLostWhileEstablishing = "Connection closed while establishing the session.";
    const string AuthenticationRejected = "Authentication rejected";

    internal TimeSpan Timeout => _config.Timeout ?? DefaultTimeout;

    /// <summary>The clock for timeouts, backoff, and the timers of domain clients built on this connection.</summary>
    internal TimeProvider Time { get; }

    internal int MaxStreamReadFilterCacheEntries => _config.MaxStreamReadFilterCacheEntries;
    internal long MaxStreamReadFilterCacheBytes => _config.MaxStreamReadFilterCacheBytes;

    internal int MaxRequestQueueSize => _config.ResolvedMaxRequestQueueSize;

    internal FitzObservabilityOptions? Observability => _config.Observability;

    internal int SubscriptionRequestConcurrency(int maximum)
    {
        var requestLimit = (int)Math.Min(Capabilities.MaxInFlightRequests, (uint)_config.MaxInFlightRequests);
        return Math.Min(maximum, Math.Max(1, requestLimit / 4));
    }

    /// <summary>
    /// Waits until earlier subscriptions or registrations are withdrawn, for at most
    /// <see cref="Timeout"/>. On a busy connection the withdrawal itself has no limit.
    /// </summary>
    /// <param name="withdrawal">Completes once they are withdrawn.</param>
    /// <param name="ct">Ends the wait.</param>
    /// <returns>A task that completes once they are withdrawn.</returns>
    /// <exception cref="RequestTimeoutException">They were not withdrawn in time; nothing was sent.</exception>
    internal async Task WaitForWithdrawalAsync(Task withdrawal, CancellationToken ct)
    {
        try
        {
            await withdrawal.WaitAsync(Timeout, Time, ct).ConfigureAwait(false);
        }
        catch (TimeoutException) when (!withdrawal.IsCompleted)
        {
            throw RequestTimeoutException.BeforeSend(
                $"An earlier subscription or registration was not withdrawn within {Timeout.TotalMilliseconds}ms");
        }
    }

    internal void InvalidateSubscriptionSession(Exception cause, CancellationToken session) =>
        ScheduleConnectionLossForSession(new ConnectionException("The broker subscription state could not be confirmed.", cause), session);

    internal void InvalidateRpcCleanupSession(Exception cause, CancellationToken session) =>
        ScheduleConnectionLossForSession(new ConnectionException("The RPC worker could not acknowledge cleanup.", cause), session);

    void ScheduleConnectionLossForSession(Exception cause, CancellationToken session)
    {
        ITransport? transport;
        lock (_gate)
        {
            if (_connectionClosedToken != session || session.IsCancellationRequested)
                return;

            transport = _transport;
        }

        if (transport is not null)
            ScheduleConnectionLoss(cause, transport);
    }

    // The configured timeout plus time the broker is known to hold the request. A longer time than
    // a timer accepts counts as infinite.
    TimeSpan ResponseTimeout(TimeSpan extra)
    {
        var timeout = Timeout;
        return timeout == System.Threading.Timeout.InfiniteTimeSpan || extra > MaxTimerDelay - timeout
            ? System.Threading.Timeout.InfiniteTimeSpan
            : timeout + extra;
    }

    /// <summary>Whether the client is being closed, which ends every subscription normally.</summary>
    internal bool IsClosing => _closeRequested;

    internal int SubscriptionBufferCapacity => _config.ResolvedAsyncHandlers.SubscriptionBufferCapacity;
    // Read from a field rather than through the source: a retired source is disposed once
    // cancelled, and CancellationTokenSource.Token throws after disposal.
    internal CancellationToken ConnectionClosedToken => !Volatile.Read(ref _disposed)
        ? _connectionClosedToken
        : ClosedConnectionToken;

    internal bool TryDispatchAsyncHandler(
        string domain,
        Func<CancellationToken, ValueTask> handler,
        Action<Exception>? onRejected = null,
        int? defaultMaxConcurrency = null
    )
    {
        AsyncHandlerDispatcher dispatcher;
        lock (_gate)
        {
            if (_closeRequested || Volatile.Read(ref _disposed))
            {
                return false;
            }

            if (!_asyncHandlerDispatchers.TryGetValue(domain, out dispatcher!))
            {
                dispatcher = new AsyncHandlerDispatcher(
                    _config.ResolvedAsyncHandlers.MaxConcurrency ?? defaultMaxConcurrency,
                    _config.ResolvedAsyncHandlers.Timeout ?? System.Threading.Timeout.InfiniteTimeSpan,
                    Math.Max(_config.ResolvedAsyncHandlers.QueueCapacity, 0),
                    _telemetry.HandlerFailed,
                    onMetricsChanged: _telemetry.HandlerMetricsChanged(domain),
                    onSaturated: _telemetry.HandlerSaturated,
                    timeProvider: Time);
                _asyncHandlerDispatchers.Add(domain, dispatcher);
            }
        }

        return dispatcher.TryDispatch(handler, onRejected);
    }

    internal void ReportAsyncHandlerError(Exception exception) => _telemetry.HandlerFailed(exception);

    internal void ReportAsyncHandlerSaturated(int activeCount, int queuedCount) => _telemetry.HandlerSaturated(activeCount, queuedCount);

    /// <summary>Sends a request, retrying it under <paramref name="operation"/>'s retry policy.</summary>
    internal ValueTask<ReadOnlyMemory<byte>> RequestWithRetryAsync(
        RetryOperation operation,
        ushort messageType,
        ReadOnlyMemory<byte> payload,
        CancellationToken ct
    ) =>
        ExecuteWithRetryAsync(operation, (Connection: this, messageType, payload),
            static (request, token) => request.Connection.RequestAsync(request.messageType, request.payload, token), ct);

    internal ValueTask<ReadOnlyMemory<byte>> RequestOnSessionWithRetryAsync(
        RetryOperation operation,
        ushort messageType,
        ReadOnlyMemory<byte> payload,
        CancellationToken session,
        CancellationToken ct
    ) =>
        ExecuteWithRetryAsync(operation, (Connection: this, messageType, payload, session),
            static (request, token) => request.Connection.RequestOnSessionAsync(request.messageType, request.payload, request.session, token), ct);

    internal ValueTask<T> ExecuteWithRetryAsync<T>(
        RetryOperation operation,
        Func<CancellationToken, ValueTask<T>> task,
        CancellationToken ct = default
    ) => ExecuteWithRetryAsync(operation, task, requireDeadline: false, ct);

    internal async ValueTask<T> ExecuteWithRetryAsync<T>(
        RetryOperation operation,
        Func<CancellationToken, ValueTask<T>> task,
        bool requireDeadline,
        CancellationToken ct
    )
    {
        ArgumentNullException.ThrowIfNull(operation);
        ArgumentNullException.ThrowIfNull(task);
        return await ExecuteWithRetryAsync(operation, task, static (action, token) => action(token), ct, requireDeadline).ConfigureAwait(false);
    }

    async ValueTask<T> ExecuteWithRetryAsync<TState, T>(
        RetryOperation operation,
        TState state,
        Func<TState, CancellationToken, ValueTask<T>> task,
        CancellationToken ct,
        bool requireDeadline = false
    )
    {
        ArgumentNullException.ThrowIfNull(operation);

        var retry = _config.ResolvedRetry;
        var mayRetry = retry.Enabled && operation.RetryClass != RetryClass.WaitOnly;

        if (!mayRetry && !requireDeadline)
        {
            return await task(state, ct).ConfigureAwait(false);
        }


        // Ends at the deadline or with the caller, whichever comes first.
        using var deadline = new CancellationTokenSource(ResponseTimeout(TimeSpan.Zero), Time);
        using var cancellation = ct.UnsafeRegister(static state => ((CancellationTokenSource)state!).Cancel(), deadline);
        var attempts = 0;
        var backoff = new ExponentialBackoff(retry.Backoff ?? DefaultRetryBackoff, retry.MaxBackoff ?? DefaultRetryMaxBackoff);

        while (true)
        {
            ct.ThrowIfCancellationRequested();
            attempts++;

            try
            {
                return await StartAttempt(state, task, deadline.Token, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (RequestTimeoutException) when (deadline.IsCancellationRequested)
            {
                // The request noticed the deadline first and has reported it.
                throw;
            }
            catch (OperationCanceledException ex) when (deadline.IsCancellationRequested)
            {
                throw DeadlineExceeded(operation, ex);
            }
            catch (Exception ex) when (mayRetry && operation.ShouldRetry(ex) && attempts < retry.MaxAttempts)
            {
                var retryDelay = backoff.Next();
                FitzOperation.Current?.AddRetry();
                _telemetry.Retrying(operation, attempts, retryDelay, ex);

                try
                {
                    await Task.Delay(retryDelay, Time, deadline.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    throw;
                }
                catch (OperationCanceledException)
                {
                    throw DeadlineExceeded(operation, ex);
                }
            }
            catch (Exception ex) when (mayRetry && operation.ShouldRetry(ex))
            {
                _telemetry.RetryExhausted(operation, attempts, ex);
                throw;
            }
        }
    }

    // Set while a retried attempt starts, so that its request can tell the operation's deadline from
    // its caller. Both end the attempt's token.
    [ThreadStatic]
    static RetryAttempt CurrentAttempt;

    readonly record struct RetryAttempt(CancellationToken Token, CancellationToken Caller);

    static ValueTask<T> StartAttempt<TState, T>(
        TState state,
        Func<TState, CancellationToken, ValueTask<T>> task,
        CancellationToken attempt,
        CancellationToken caller
    )
    {
        CurrentAttempt = new RetryAttempt(attempt, caller);

        try
        {
            return task(state, attempt);
        }
        finally
        {
            CurrentAttempt = default;
        }
    }

    RequestTimeoutException DeadlineExceeded(RetryOperation operation, Exception cause)
    {
        _telemetry.OperationTimedOut(operation, Timeout);
        return new RequestTimeoutException($"{operation.Domain} {operation.Operation} exceeded the {Timeout} operation deadline", cause);
    }

    /// <summary>Connects and authenticates, restoring registrations on a reconnect.</summary>
    /// <param name="ct">Cancellation token for the attempt.</param>
    /// <returns>A task that completes once the session is authenticated.</returns>
    public async Task ConnectAsync(CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();

        while (true)
        {
            Task? connectTask;
            TaskCompletionSource? claimed = null;
            var isReconnect = false;
            CancellationTokenSource? attemptCts = null;
            lock (_gate)
            {
                if (_closeRequested || State == ConnectionState.Closed)
                {
                    throw new ConnectionException("Connection closed");
                }

                // A reconnect can publish an authenticated session while this caller is entering
                // the lock. Check readiness and claim a connect attempt under the same lock.
                if (State == ConnectionState.Authenticated)
                {
                    return;
                }

                connectTask = _connectTask;

                if (connectTask is null && !CanWaitForReconnectUnsafe())
                {
                    claimed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    connectTask = _connectTask = claimed.Task;
                    attemptCts = _connectCts = new CancellationTokenSource();
                    isReconnect = _hasEstablishedSession;
                    SetState(isReconnect ? ConnectionState.Reconnecting : ConnectionState.Connecting);
                }
            }

            // Outside the lock, because an attempt runs caller callbacks. Every other caller already
            // shares the claimed attempt.
            if (claimed is not null && attemptCts is not null)
            {
                _ = RunConnectAttemptAsync(claimed, isReconnect, attemptCts);
            }

            if (connectTask is not null)
            {
                await connectTask.WaitAsync(ct).ConfigureAwait(false);
                return;
            }

            try
            {
                await WaitUntilReadyAsync(Timeout, ct).ConfigureAwait(false);
                return;
            }
            catch (ConnectionException) when (_reconnectExhausted && State == ConnectionState.Disconnected)
            {
                // Reconnect gave up while this caller waited for it, so dial instead.
            }
        }
    }

    internal Task<CancellationToken> WaitUntilReadyAsync(TimeSpan waitTimeout, CancellationToken ct = default) =>
        WaitUntilReadyAsync(waitTimeout, priority: false, ct);

    async Task<CancellationToken> WaitUntilReadyAsync(TimeSpan waitTimeout, bool priority, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();

        using var releaseWaiter = TryAcquireReadyWaitSlot(priority);
        var deadline = waitTimeout == System.Threading.Timeout.InfiniteTimeSpan
            ? DateTimeOffset.MaxValue
            : Time.GetUtcNow() + waitTimeout;

        if (releaseWaiter is not null)
            _requestMetrics?.AdmissionChanged();

        while (true)
        {
            ct.ThrowIfCancellationRequested();

            // SetState publishes the state and swaps the signal under _gate, so reading both
            // here under the same lock cannot miss a transition between check and wait.
            Exception? failure;
            Task waitTask;
            lock (_gate)
            {
                if (State == ConnectionState.Authenticated && _transport is not null && !_connectionClosedToken.IsCancellationRequested)
                {
                    return _connectionClosedToken;
                }

                failure = GetReadyFailure();
                waitTask = _stateChanged.Task;
            }

            if (failure is not null)
            {
                throw failure;
            }

            if (waitTimeout == System.Threading.Timeout.InfiniteTimeSpan)
            {
                await waitTask.WaitAsync(ct).ConfigureAwait(false);
                continue;
            }

            var remaining = deadline - Time.GetUtcNow();

            if (remaining <= TimeSpan.Zero)
            {
                throw ConnectionException.BeforeSend("Timed out waiting for connection to become ready");
            }


            try
            {
                await waitTask.WaitAsync(remaining, Time, ct).ConfigureAwait(false);
            }
            catch (TimeoutException error)
            {
                FitzRequestOutcome.MarkNotSent(error);
                throw;
            }
        }
    }

    /// <summary>Sends a request and awaits its correlated response.</summary>
    public ValueTask<ReadOnlyMemory<byte>> RequestAsync(
        ushort messageType,
        ReadOnlyMemory<byte> payload,
        CancellationToken ct = default
    ) => RequestWithFlagsAsync(messageType, payload, 0, ct);

    /// <summary>Sends a request with Wire 3 frame flags and awaits its correlated response.</summary>
    internal async ValueTask<ReadOnlyMemory<byte>> RequestWithFlagsAsync(
        ushort messageType,
        ReadOnlyMemory<byte> payload,
        byte flags,
        CancellationToken ct = default
    ) =>
        (await RequestInSessionCoreAsync(messageType, payload, flags, expectedSession: null, TimeSpan.Zero, onReady: null, onWriteAttempt: null, ct).ConfigureAwait(false)).Payload;

    internal ValueTask<SessionResponse> RequestInSessionAsync(
        ushort messageType,
        ReadOnlyMemory<byte> payload,
        TimeSpan extraResponseTime = default,
        CancellationToken ct = default
    ) =>
        RequestInSessionAsync(messageType, payload, extraResponseTime, onReady: null, ct);

    internal ValueTask<SessionResponse> RequestInSessionAsync(
        ushort messageType,
        ReadOnlyMemory<byte> payload,
        TimeSpan extraResponseTime,
        Action? onReady,
        CancellationToken ct
    ) =>
        RequestInSessionCoreAsync(messageType, payload, 0, expectedSession: null, extraResponseTime, onReady, onWriteAttempt: null, ct);

    internal async ValueTask<ReadOnlyMemory<byte>> RequestOnSessionAsync(
        ushort messageType,
        ReadOnlyMemory<byte> payload,
        CancellationToken session,
        CancellationToken ct,
        Action? onWriteAttempt = null,
        CancellationToken? callerToken = null
    ) =>
        (await RequestInSessionCoreAsync(messageType, payload, 0, session, TimeSpan.Zero, onReady: null, onWriteAttempt, ct,
            callerToken: callerToken).ConfigureAwait(false)).Payload;

    internal async ValueTask<ReadOnlyMemory<byte>> RequestOnSessionTrackedAsync(
        ushort messageType,
        ReadOnlyMemory<byte> payload,
        RequestSettlement settlement,
        CancellationToken session,
        CancellationToken ct,
        CancellationToken? callerToken = null
    )
    {
        try
        {
            return (await RequestInSessionCoreAsync(messageType, payload, 0, session, TimeSpan.Zero,
                onReady: null, onWriteAttempt: null, ct, settlement, callerToken).ConfigureAwait(false)).Payload;
        }
        finally
        {
            settlement.EndIfUnattached();
        }
    }

    ValueTask<SessionResponse> RequestInSessionCoreAsync(
        ushort messageType,
        ReadOnlyMemory<byte> payload,
        byte flags,
        CancellationToken? expectedSession,
        TimeSpan extraResponseTime,
        Action? onReady,
        Action? onWriteAttempt,
        CancellationToken ct,
        RequestSettlement? settlement = null,
        CancellationToken? callerToken = null
    )
    {
        var caller = callerToken ?? (CurrentAttempt.Token == ct ? CurrentAttempt.Caller : ct);
        return _requestMetrics is { } metrics
            ? MeasureRequestAsync(metrics, messageType, payload, flags, expectedSession, extraResponseTime, onReady, onWriteAttempt, settlement, caller, ct)
            : ExecuteRequestAsync(messageType, payload, flags, expectedSession, extraResponseTime, onReady, onWriteAttempt, settlement, caller, ct);
    }

    async ValueTask<SessionResponse> MeasureRequestAsync(
        RequestMetrics metrics,
        ushort messageType,
        ReadOnlyMemory<byte> payload,
        byte flags,
        CancellationToken? expectedSession,
        TimeSpan extraResponseTime,
        Action? onReady,
        Action? onWriteAttempt,
        RequestSettlement? settlement,
        CancellationToken caller,
        CancellationToken ct
    )
    {
        var started = metrics.Start();

        try
        {
            var response = await ExecuteRequestAsync(
                messageType, payload, flags, expectedSession, extraResponseTime, onReady, onWriteAttempt, settlement, caller, ct).ConfigureAwait(false);
            metrics.CompleteResponse(messageType, started, response.Payload);
            return response;
        }
        catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
        {
            metrics.CompleteFailure(messageType, started, error);
            throw;
        }
        finally
        {
            _requestMetrics?.AdmissionChanged();
        }
    }

    async ValueTask<SessionResponse> ExecuteRequestAsync(
        ushort messageType,
        ReadOnlyMemory<byte> payload,
        byte flags,
        CancellationToken? expectedSession,
        TimeSpan extraResponseTime,
        Action? onReady,
        Action? onWriteAttempt,
        RequestSettlement? settlement,
        CancellationToken caller,
        CancellationToken ct
    )
    {
        Admission admission;

        try
        {
            if (expectedSession.HasValue)
                _ = CaptureTransportSession(expectedSession);
            else
                await WaitForRequestReadyAsync(LaneOf(messageType) == RequestLane.Renewal, ct).ConfigureAwait(false);

            onReady?.Invoke();
            admission = await AcquireRequestSlotAsync(
                messageType, caller == ct ? SlotTimeout(extraResponseTime) : System.Threading.Timeout.InfiniteTimeSpan, ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested && !caller.IsCancellationRequested)
        {
            throw TimedOutBeforeSend(messageType);
        }

        ITransport requestTransport;
        CancellationToken session;
        ulong correlationId;
        int frameLimit;
        byte[] frame;
        BufferBudget.Credit frameCredit;

        try
        {
            (requestTransport, session, frameLimit) = CaptureTransportSession(expectedSession);
            correlationId = NextCorrelationId();
            (frame, frameCredit) = EncodeRequestFrame(messageType, payload.Span, flags, correlationId, frameLimit, UsesControlBudget(messageType));
        }
        catch
        {
            admission.Slot.Dispose();
            throw;
        }

        try
        {
            var response = await _multiplexer.RequestAsync(
                messageType,
                frame,
                requestTransport,
                admission.Slot,
                new RequestDeadline(ResponseTimeout(extraResponseTime), admission.Waited, BrokerHold(extraResponseTime), caller),
                correlationId,
                onWriteAttempt,
                settlement,
                frameCredit,
                session,
                ct).ConfigureAwait(false);

            return new SessionResponse(response, session);
        }
        catch (TransportSendCanceledException exception)
        {
            ScheduleConnectionLoss(exception, requestTransport);
            throw;
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (RequestTimeoutException)
        {
            _telemetry.RequestTimedOut(messageType, Timeout);
            throw;
        }
        catch (RequestQueueFullException)
        {
            throw;
        }
        catch (ConnectionException ex)
        {
            ScheduleConnectionLoss(ex, requestTransport);
            throw;
        }
        catch (Exception ex)
        {
            ScheduleConnectionLoss(ex, requestTransport);
            throw new ConnectionException($"Request failed for message type {messageType}: {ex.Message}", ex);
        }
    }

    /// <summary>Sends a frame without awaiting a response.</summary>
    public async ValueTask SendAsync(
        ushort messageType,
        ReadOnlyMemory<byte> payload,
        CancellationToken ct = default
    ) =>
        _ = await SendInSessionAsync(messageType, payload, correlate: false, ct).ConfigureAwait(false);

    internal ValueTask<CancellationToken> SendInSessionAsync(
        ushort messageType,
        ReadOnlyMemory<byte> payload,
        bool correlate,
        CancellationToken ct,
        CancellationToken? expectedSession = null,
        Action? onWriteAttempt = null,
        OneWayAdmission? oneWay = null,
        Action<CancellationToken>? onSession = null,
        bool cancelBeforeWriteOnly = false
    )
        => _requestMetrics is { } metrics
            ? MeasureSendAsync(metrics, messageType, payload, correlate, expectedSession, onWriteAttempt, oneWay, onSession, cancelBeforeWriteOnly, ct)
            : ExecuteSendAsync(messageType, payload, correlate, expectedSession, onWriteAttempt, oneWay, onSession, cancelBeforeWriteOnly, ct);

    async ValueTask<CancellationToken> MeasureSendAsync(
        RequestMetrics metrics,
        ushort messageType,
        ReadOnlyMemory<byte> payload,
        bool correlate,
        CancellationToken? expectedSession,
        Action? onWriteAttempt,
        OneWayAdmission? oneWay,
        Action<CancellationToken>? onSession,
        bool cancelBeforeWriteOnly,
        CancellationToken ct
    )
    {
        var started = metrics.Start();

        try
        {
            var session = await ExecuteSendAsync(messageType, payload, correlate, expectedSession, onWriteAttempt, oneWay, onSession,
                cancelBeforeWriteOnly, ct).ConfigureAwait(false);
            metrics.Complete(messageType, started, "sent");
            return session;
        }
        catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
        {
            metrics.CompleteFailure(messageType, started, error);
            throw;
        }
        finally
        {
            _requestMetrics?.AdmissionChanged();
        }
    }

    async ValueTask<CancellationToken> ExecuteSendAsync(
        ushort messageType,
        ReadOnlyMemory<byte> payload,
        bool correlate,
        CancellationToken? expectedSession,
        Action? onWriteAttempt,
        OneWayAdmission? oneWay,
        Action<CancellationToken>? onSession,
        bool cancelBeforeWriteOnly,
        CancellationToken ct
    )
    {
        var acquired = !correlate && oneWay is null ? AdmitOneWay(UsesControlBudget(messageType), ct) : null;

        try
        {
            oneWay ??= acquired;

            if (expectedSession.HasValue)
                _ = CaptureTransportSession(expectedSession);
            else
                await WaitForRequestReadyAsync(LaneOf(messageType) == RequestLane.Renewal, ct).ConfigureAwait(false);

            // The broker counts only requests it answers, so a one-way frame never waits for one of them.

            var slot = correlate
                ? (await AcquireRequestSlotAsync(messageType, SlotTimeout(TimeSpan.Zero), ct).ConfigureAwait(false)).Slot
                : default;
            var (transport, session, frame, rpc, credit) = PrepareSend(messageType, payload, correlate, expectedSession, slot, oneWay);
            oneWay?.Retain();
            var send = SendFrameAsync(transport, frame, rpc, slot, onWriteAttempt, credit, oneWay, onSession, session, ct,
                cancelBeforeWriteOnly);

            try
            {
                // The RPC caller needs its write outcome. The worker waits for a started final
                // reply to settle before acknowledging cleanup.
                await (onWriteAttempt is null && !cancelBeforeWriteOnly ? send.WaitAsync(ct) : send).ConfigureAwait(false);
                return session;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                // The write may outlive this caller. SendFrameAsync reports its failure to the connection.
                _ = send.ContinueWith(
                    static abandoned => _ = abandoned.Exception,
                    CancellationToken.None,
                    TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
                    TaskScheduler.Default);
                throw;
            }
            catch (OperationCanceledException error) when (session.IsCancellationRequested)
            {
                throw new ConnectionException("The owning connection session has ended.", error);
            }
            catch (Exception error) when (error is not FitzException and not OperationCanceledException &&
                !FitzRequestOutcome.WasNotSent(error) && ExceptionPolicy.IsRecoverable(error))
            {
                // Reported like a failed request. Part of the frame may have gone out.
                throw new ConnectionException($"Sending message type {messageType} failed: {error.Message}", error);
            }
        }
        finally
        {
            acquired?.Dispose();
        }
    }

    // Gives the slot back if there is nothing to send.
    (ITransport Transport, CancellationToken Session, byte[] Frame, RpcSlot? Rpc, BufferBudget.Credit Credit) PrepareSend(
        ushort messageType,
        ReadOnlyMemory<byte> payload,
        bool correlate,
        CancellationToken? expectedSession,
        RequestGate.Releaser slot,
        OneWayAdmission? oneWay
    )
    {
        try
        {
            var (transport, session, frameLimit) = CaptureTransportSession(expectedSession);
            var span = payload.Span;
            RpcSlot? rpc = correlate ? RpcSlot.TakenBy(messageType, span) : null;
            var (frame, credit) = EncodeRequestFrame(messageType, span, 0, correlate ? NextCorrelationId() : 0UL, frameLimit,
                oneWay?.Control == true || UsesControlBudget(messageType));
            return (transport, session, frame, rpc, credit);
        }
        catch
        {
            slot.Dispose();
            throw;
        }
    }

    // A cleanup acknowledgment is owed to the broker even when the one-way send queue is full.
    internal async Task SendRpcCleanupAckAsync(ReadOnlyMemory<byte> correlationId, CancellationToken session, IWriteObserver? observer = null)
    {
        ArgumentOutOfRangeException.ThrowIfNotEqual(correlationId.Length, RpcWire.CorrelationIdLength);
        var started = _requestMetrics?.Start() ?? 0;
        var (transport, _, frameLimit) = CaptureTransportSession(session);
        Span<byte> payload = stackalloc byte[1 + RpcWire.CorrelationIdLength];
        payload[0] = 3;
        correlationId.Span.CopyTo(payload[1..]);
        var charge = BufferBudget.FrameCharge(ValidateFramePayload(payload.Length, frameLimit));
        var (credit, sharedAdmission) = AdmitRpcCleanup(charge, session);
        byte[] frame;

        try
        {
            frame = FrameCodec.Encode(MessageTypes.RpcCancel, payload, flags: 0, correlationId: 0, frameLimit);
        }
        catch
        {
            credit.Dispose();
            sharedAdmission?.Dispose();
            throw;
        }

        try
        {
            await SendFrameAsync(transport, frame, rpc: null, slot: default, onWriteAttempt: null, credit,
                oneWay: sharedAdmission, onSession: null, session, ct: session, writeObserver: observer).ConfigureAwait(false);
            _requestMetrics?.Complete(MessageTypes.RpcCancel, started, "sent");
        }
        catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
        {
            _requestMetrics?.CompleteFailure(MessageTypes.RpcCancel, started, error);
            throw;
        }
    }

    (BufferBudget.Credit Credit, OneWayAdmission? SharedAdmission) AdmitRpcCleanup(long charge, CancellationToken session)
    {
        if (_rpcCleanupBudget.TryTake(charge, control: false, out var reserved))
        {
            return (reserved, null);
        }

        var admission = AdmitOneWay(control: true, session);

        try
        {
            return (_sendBudget.Take(charge, control: true), admission);
        }
        catch
        {
            admission.Dispose();
            throw;
        }
    }

    // Takes over the slot, which an RPC frame keeps until the broker answers it.
    async Task SendFrameAsync(
        ITransport transport,
        byte[] frame,
        RpcSlot? rpc,
        RequestGate.Releaser slot,
        Action? onWriteAttempt,
        BufferBudget.Credit credit,
        OneWayAdmission? oneWay,
        Action<CancellationToken>? onSession,
        CancellationToken session,
        CancellationToken ct,
        bool cancelBeforeWriteOnly = false,
        IWriteObserver? writeObserver = null
    )
    {
        using var frameCredit = credit;
        using var admission = oneWay;
        // Before the write, because the answer can arrive before the write returns.
        if (rpc is { } held)
            _multiplexer.HoldRpcSlot(held, slot, session);

        var writeCancellation = ct;

        try
        {
            onSession?.Invoke(session);

            if (transport is ITrackedTransport tracked)
            {
                var observer = writeObserver ?? (onWriteAttempt is null ? WriteObserver.None : new WriteObserver(onWriteAttempt));
                await tracked.SendAsync(frame, observer, session, ct).ConfigureAwait(false);
            }
            else
            {
                ct.ThrowIfCancellationRequested();
                onWriteAttempt?.Invoke();
                writeObserver?.WriteStarted();
                writeCancellation = cancelBeforeWriteOnly ? session : ct;
                await transport.SendAsync(frame, writeCancellation).ConfigureAwait(false);
            }
        }
        catch (Exception error)
        {
            if (rpc is { } unsent)
                _multiplexer.ReleaseRpcSlot(unsent);

            if (error is TransportSendCanceledException or not OperationCanceledException
                || !(writeCancellation.IsCancellationRequested || session.IsCancellationRequested))
            {
                ScheduleConnectionLoss(error, transport);
            }

            throw;
        }
    }

    // Adds the caller's trace context when the broker negotiated trace_context. A context that does
    // not fit is left off rather than failing the request.
    (byte[] Frame, BufferBudget.Credit Credit) EncodeRequestFrame(
        ushort messageType,
        ReadOnlySpan<byte> payload,
        byte flags,
        ulong correlationId,
        int frameLimit,
        bool control
    )
    {
        var length = ValidateFramePayload(payload.Length, frameLimit);

        if (Capabilities.SupportsCapability(TraceContextWire.Capability) && Activity.Current is { } activity &&
            TraceContextWire.TryEncodeFrame(messageType, payload, flags, correlationId, activity, frameLimit,
                _sendBudget, control, out var traceCredit) is { } traced)
        {
            return (traced, traceCredit);
        }


        var credit = _sendBudget.Take(BufferBudget.FrameCharge(length), control);

        try
        {
            return (FrameCodec.Encode(messageType, payload, flags, correlationId, frameLimit), credit);
        }
        catch
        {
            credit.Dispose();
            throw;
        }
    }

    internal BinaryBufferWriter CreateWriter(bool control = false) =>
        new(OutboundFrameLimit - FrameCodec.MaxHeaderSize, _sendBudget, control);

    int OutboundFrameLimit => IsRequestSessionReady && !_connectionClosedToken.IsCancellationRequested
        ? EffectiveFrameLimit : _config.MaxFrameSize;

    internal bool TryReserveSendBuffer(long bytes, out BufferBudget.Credit credit) =>
        _sendBudget.TryTake(bytes, control: false, out credit);

    internal BufferBudget.Credit ReserveSendCopy(int payloadBytes, bool control = false)
    {
        ValidateFramePayload(payloadBytes, OutboundFrameLimit);
        return _sendBudget.Take(payloadBytes, control);
    }

    static int ValidateFramePayload(int payloadBytes, int frameLimit)
    {
        var length = FrameCodec.MaxEncodedSize(payloadBytes);

        if (length > frameLimit)
            throw ProtocolException.BeforeSend($"Encoded frame length {length} exceeds the configured or negotiated frame limit.");


        return length;
    }

    internal OneWayAdmission AdmitOneWay(bool control, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        return new OneWayAdmission(_oneWayBudget.Take(1, control), control);
    }

    internal sealed class OneWayAdmission(BufferBudget.Credit credit, bool control) : IDisposable
    {
        int _owners = 1;
        internal bool Control => control;

        internal void Retain() => Interlocked.Increment(ref _owners);

        public void Dispose()
        {
            if (Interlocked.Decrement(ref _owners) == 0)
                credit.Dispose();
        }
    }

    static bool UsesControlBudget(ushort messageType) =>
        LaneOf(messageType) is RequestLane.Renewal or RequestLane.Cancellation or RequestLane.Settlement ||
        messageType is MessageTypes.KvCommit or MessageTypes.KvRollback or MessageTypes.StreamCommit or MessageTypes.StreamRollback
            or MessageTypes.RpcUnsubscribeWorker or MessageTypes.StreamUnsubscribe or MessageTypes.StreamReleaseReadFilter
             or MessageTypes.KvUnsubscribe or MessageTypes.LeaseUnsubscribe
            or MessageTypes.ScheduleUnsubscribe or MessageTypes.NoticeUnsubscribe or MessageTypes.NoticeUnsubscribeAll or MessageTypes.QueueUnsubscribe;

    internal int EffectiveFrameLimit
    {
        get
        {
            var capabilities = Capabilities;
            return capabilities.ProtocolVersion >= 2
                ? (int)Math.Min((uint)_config.MaxFrameSize, capabilities.MaxMessageBytes)
                : _config.MaxFrameSize;
        }
    }

    /// <summary>Routes broker-originated frames of one message type to a handler.</summary>
    /// <param name="messageType">Opcode from <see cref="Protocol.MessageTypes"/>.</param>
    /// <param name="handler">
    /// Receives each matching frame's payload. The memory is a copy the handler owns and may retain.
    /// </param>
    /// <returns>A registration that stops delivery when disposed.</returns>
    internal IDisposable RegisterNotificationHandler(ushort messageType, Action<ReadOnlyMemory<byte>> handler) =>
        _multiplexer.RegisterNotificationHandler(messageType, handler);

    internal IDisposable RegisterReceiveHandler(ushort messageType, Action<ReadOnlyMemory<byte>> handler) =>
        _multiplexer.RegisterReceiveHandler(messageType, handler);

    internal IDisposable RegisterSessionNotificationHandler(ushort messageType, Action<ReadOnlyMemory<byte>, NotificationSession> handler) =>
        _multiplexer.RegisterSessionNotificationHandler(messageType, handler);

    /// <summary>Registers a listener invoked after each successful reconnect.</summary>
    /// <param name="listener">Invoked once the session is authenticated again.</param>
    /// <returns>A registration that stops delivery when disposed.</returns>
    public IDisposable OnReconnect(Func<CancellationToken, ValueTask> listener) => _reconnectListeners.Add(listener);

    /// <summary>Registers a listener invoked when the connection is lost.</summary>
    /// <param name="listener">Invoked on disconnect.</param>
    /// <returns>A registration that stops delivery when disposed.</returns>
    public IDisposable OnDisconnect(Action listener) => _disconnectListeners.Add(listener);

    /// <summary>Closes the connection and fails every pending request.</summary>
    /// <param name="ct">Cancellation token bounding the close.</param>
    /// <returns>A task that completes once the connection is closed.</returns>
    public async Task CloseAsync(CancellationToken ct = default)
    {
        _closeRequested = true;
        ReleaseCloseFromAttempt();
        Task? connectTask;
        Task? reconnectTask;
        Task? connectionLossTask;
        CancellationTokenSource? reconnectCts;
        CancellationTokenSource? connectCts;
        lock (_gate)
        {
            connectTask = _connectTask;
            reconnectTask = _reconnectTask;
            connectionLossTask = _connectionLossTask;
            reconnectCts = _reconnectCts;
            connectCts = _connectCts;
        }
        await TryCancelAsync(reconnectCts).ConfigureAwait(false);
        await TryCancelAsync(connectCts).ConfigureAwait(false);
        var handlerDispatchers = SnapshotAsyncHandlerDispatchers();
        SetState(ConnectionState.Closed);
        NotifyDisconnect();

        foreach (var dispatcher in handlerDispatchers)
        {
            dispatcher.Close();
        }

        SignalConnectionClosed();
        _authFailure?.TrySetException(new ConnectionException("Connection closed"));
        _requestGate.Close();
        _multiplexer.SetDisconnected();

        if (_receiveLoopCts is not null)
        {
            await _receiveLoopCts.CancelAsync().ConfigureAwait(false);
        }


        var transport = DetachTransport();

        if (transport is not null)
        {
            try
            {
                await transport.CloseAsync(ct).WaitAsync(Timeout, Time, ct).ConfigureAwait(false);
            }
            catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
            {
            }
        }


        if (_receiveLoop is not null)
        {
            try
            {
                await _receiveLoop.WaitAsync(Timeout, Time, ct).ConfigureAwait(false);
            }
            catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
            {
            }

            _receiveLoop = null;
        }

        await WaitForAttemptAsync(connectTask, ct).ConfigureAwait(false);
        await WaitForAttemptAsync(reconnectTask, ct).ConfigureAwait(false);

        if (connectionLossTask is not null && connectionLossTask.Id != Task.CurrentId)
        {
            try
            {
                await connectionLossTask.WaitAsync(Timeout, Time, ct).ConfigureAwait(false);
            }
            catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
            {
            }
        }

        // Read after every connect attempt and the loss handler ended, because all of them retire transports.
        Task transportCleanup;
        lock (_gate)
        {
            transportCleanup = _transportCleanup;
        }

        try
        {
            await transportCleanup.WaitAsync(Timeout, Time, ct).ConfigureAwait(false);
        }
        catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
        {
        }

        try
        {
            await _multiplexer.CompleteNotificationDispatchAsync(Timeout, ct).ConfigureAwait(false);
        }
        catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
        {
        }

        if (transport is not null)
        {
            await DisposeTransportAsync(transport, ct).ConfigureAwait(false);
        }


        try
        {
            var drainTasks = new Task[handlerDispatchers.Length];

            for (var i = 0; i < handlerDispatchers.Length; i++)
            {
                drainTasks[i] = handlerDispatchers[i].DrainAsync();
            }


            await Task.WhenAll(drainTasks)
                .WaitAsync(Timeout, Time, ct)
                .ConfigureAwait(false);
        }
        catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
        {
        }

        _telemetry.LifecycleEvent("closed");
    }

    /// <summary>
    /// Lets closing go on without waiting for the running connect attempt if this is called from inside
    /// that attempt. Its callback is about to wait for the close, so neither would end.
    /// </summary>
    internal void ReleaseCloseFromAttempt()
    {
        if (_insideAttempt.Value is not { } inside)
            return;

        lock (_gate)
        {
            if (inside != _connectCts && inside != _reconnectCts)
                return;
        }

        _attemptWaitsForClose.TrySetResult();
    }

    // An attempt runs caller callbacks, which may ignore their token. Closing must end even without a
    // request timeout.
    async Task WaitForAttemptAsync(Task? attempt, CancellationToken ct)
    {
        if (attempt is null)
            return;

        try
        {
            var limit = Timeout == System.Threading.Timeout.InfiniteTimeSpan ? DefaultTimeout : Timeout;
            await Task.WhenAny(attempt, _attemptWaitsForClose.Task).WaitAsync(limit, Time, ct).ConfigureAwait(false);
        }
        catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
        {
        }
    }

    /// <summary>Closes the connection and releases transport resources.</summary>
    /// <returns>A task that completes once cleanup finishes.</returns>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, true))
        {
            return;
        }

        await CloseAsync().ConfigureAwait(false);
        _receiveLoopCts?.Dispose();
        _connectCts?.Dispose();
        _reconnectCts?.Dispose();
        _connectionClosedCts.Dispose();
        _multiplexer.Dispose();
    }

    async Task RunConnectAttemptAsync(TaskCompletionSource attempt, bool isReconnect, CancellationTokenSource attemptCts)
    {
        _insideAttempt.Value = attemptCts;
        Exception? failure = null;

        try
        {
            await OpenAndAuthenticateAsync(isReconnect, attemptCts.Token).ConfigureAwait(false);
        }
        catch (Exception ex) when (ExceptionPolicy.IsRecoverable(ex))
        {
            failure = ex;
        }
        finally
        {
            // Before the outcome is published, so a caller that connects again starts a new attempt
            // instead of joining this one.
            lock (_gate)
            {
                _connectTask = null;
                _connectCts?.Dispose();
                _connectCts = null;
            }
        }

        if (failure is null)
        {
            attempt.SetResult();
        }
        else
        {
            attempt.SetException(failure);

            // Reading it marks it as observed: every caller may have stopped waiting for this attempt.
            _ = attempt.Task.Exception;
        }
    }

    /// <summary>Waits until a request can be sent, for at most <see cref="Timeout"/>.</summary>
    /// <param name="priority">Whether the request may use a wait slot kept for lease renewals.</param>
    /// <param name="ct">Ends the wait.</param>
    /// <returns>A task that completes once the session is ready.</returns>
    async Task WaitForRequestReadyAsync(bool priority, CancellationToken ct)
    {
        if (State == ConnectionState.Authenticated ||
            (_restoreRequestDepth.Value > 0 && State == ConnectionState.Reconnecting))
        {
            return;
        }

        await WaitUntilReadyAsync(Timeout, priority, ct).ConfigureAwait(false);
        EnsureAuthenticated();
    }

    async Task OpenAndAuthenticateAsync(bool isReconnect, CancellationToken ct)
    {
        _brokerRefusedAttempt = false;
        ct.ThrowIfCancellationRequested();

        // A lost session is torn down outside the connection lock, because teardown runs caller
        // callbacks. Nothing else orders that teardown before the next session, so wait for it
        // here; otherwise its remaining steps would land on the session this attempt establishes.
        await PendingConnectionLoss().WaitAsync(ct).ConfigureAwait(false);

        if (_authRejected)
        {
            throw AuthenticationException.BeforeSend(AuthenticationRejected);
        }

        Interlocked.Exchange(ref _requestGate, CreateRequestGate()).Close();
        SetState(isReconnect ? ConnectionState.Reconnecting : ConnectionState.Connecting);
        _telemetry.LifecycleEvent(isReconnect ? "reconnect_start" : "connect_start");

        var authentication = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        ITransport? transport = null;
        var sessionOpened = false;
        IFitzSpan? customSpan = null;
        using var activity = FitzDiagnostics.ActivitySource.StartActivity(
            isReconnect ? "fitz.reconnect" : "fitz.connect",
            ActivityKind.Client);

        try
        {
            transport = _transportFactory();
            ITransport? previousTransport;
            lock (_gate)
            {
                Volatile.Write(ref _capabilities, null);
                _authFailure = authentication;
                _goAwayTransport = null;
                previousTransport = Interlocked.Exchange(ref _transport, transport);
            }

            if (previousTransport is not null && !ReferenceEquals(previousTransport, transport))
            {
                RetireTransport(previousTransport);
            }

            ConnectionTelemetry.SetEndpointTags(activity, transport);
            customSpan = _telemetry.StartSpan(isReconnect ? "fitz.reconnect" : "fitz.connect", transport);

            // The client may have been closed while the factory ran.
            ct.ThrowIfCancellationRequested();

            // Before the transport opens, because the broker closes a connection that takes too
            // long to send CONNECT.
            var tokenProvider = _config.TokenProvider;
            var token = tokenProvider is null
                ? string.Empty
                : await tokenProvider(ct).ConfigureAwait(false);

            // Closing has already disposed the transport, and a custom one might still open.
            ct.ThrowIfCancellationRequested();
            await transport.ConnectAsync(ct).ConfigureAwait(false);
            SetState(ConnectionState.Connected);
            Interlocked.Exchange(ref _nextCorrelationId, 0);
            SetState(ConnectionState.Authenticating);
            var receiveLoop = StartReceiveLoop(transport);
            {
                var writer = CreateWriter(control: true);
                byte[] frame;
                BufferBudget.Credit frameCredit;

                try
                {
                    writer.WriteU32(0); // Extension envelope's core length.
                    writer.WriteU16(3);
                    writer.WriteU16(3);
                    writer.WriteU32(0);
                    writer.WriteString(token);
                    writer.WriteString(_config.ServiceName?.Trim() ?? string.Empty);
                    writer.WriteString("fitz-dotnet/" + FitzBuild.Version);
                    writer.FinishLengthPrefixed(0);
                    writer.WriteU16(1);
                    writer.WriteLengthPrefixed(ExtensionCodec.ClientCapabilities);
                    (frame, frameCredit) = EncodeRequestFrame(
                        MessageTypes.Connect, writer.WrittenSpan, ExtensionCodec.PresentFlag, 0, _config.MaxFrameSize, control: true);
                }
                finally
                {
                    writer.Dispose();
                }


                using var credit = frameCredit;

                try
                {
                    if (transport is ITrackedTransport tracked)
                    {
                        await tracked.SendAsync(frame, WriteObserver.None, ct, ct).ConfigureAwait(false);
                    }
                    else
                    {
                        await transport.SendAsync(frame, ct).ConfigureAwait(false);
                    }
                }
                finally
                {
                    CryptographicOperations.ZeroMemory(frame);
                }
            }


            await WaitForAuthSettlementAsync(authentication.Task, ct).ConfigureAwait(false);
            await ThrowIfAttemptFailedAsync(authentication.Task, transport).ConfigureAwait(false);

            if (isReconnect)
            {
                SetState(ConnectionState.Reconnecting);
            }

            RenewConnectionClosedToken();
            sessionOpened = true;

            if (isReconnect)
            {
                _multiplexer.BeginNotificationRestore();
            }


            var notificationSession = new NotificationSession(receiveLoop, ConnectionClosedToken);
            _multiplexer.SetConnected(notificationSession);

            if (isReconnect)
            {
                await RestoreReconnectStateAsync(ct).ConfigureAwait(false);
            }

            await ThrowIfAttemptFailedAsync(authentication.Task, transport).ConfigureAwait(false);

            CommitSession(transport, notificationSession);
            _telemetry.LifecycleEvent(isReconnect ? "reconnect_succeeded" : "connect_succeeded");
        }
        catch (Exception ex) when (ExceptionPolicy.IsRecoverable(ex))
        {
            // Losing the connection can also fail the CONNECT write. The loss is the reason to report.
            var failure = authentication.Task.Exception?.InnerException ?? ex;
            _multiplexer.AbortNotificationRestore();
            // The type only: a message can carry broker text, including routes.
            activity?.SetTag("error.type", failure.GetType().Name);
            activity?.SetStatus(ActivityStatusCode.Error, failure.GetType().Name);
            ConnectionTelemetry.RecordSpanException(customSpan, failure);
            _requestGate.Close();
            _multiplexer.SetDisconnected();

            // Whatever was restored on this session is gone, so nobody may keep waiting to use or clean it up.
            if (sessionOpened)
                SignalConnectionClosed();

            // Only the broker's answer is final. A TokenProvider can fail with the same types, and may
            // well succeed on the next attempt.
            var answer = authentication.Task.Exception?.InnerException;
            var rejected = answer is AuthenticationException;
            _brokerRefusedAttempt = answer is AuthenticationException or ProtocolException { RejectionCode: not null };

            if (rejected)
            {
                _authRejected = true;
            }

            PublishSessionEnd();

            if (rejected)
            {
                _telemetry.LifecycleEvent("auth_rejected", failure);
            }
            else if (!_closeRequested)
            {
                _telemetry.LifecycleEvent(isReconnect ? "reconnect_failed" : "connect_failed", failure);
            }

            if (transport is not null && TryDetachTransport(transport))
            {
                RetireTransport(transport);
            }

            if (ex is OperationCanceledException && ct.IsCancellationRequested)
            {
                throw;
            }

            throw failure;
        }
        finally
        {
            ConnectionTelemetry.FinishSpan(customSpan);
            // Reconnect may already have replaced a session that was lost right after its commit, so
            // this clears only what the attempt itself published.
            Interlocked.CompareExchange(ref _authFailure, null, authentication);
        }
    }

    async Task WaitForAuthSettlementAsync(Task authentication, CancellationToken ct)
    {
        try
        {
            await authentication.WaitAsync(Timeout, Time, ct).ConfigureAwait(false);
        }
        catch (TimeoutException exception)
        {
            throw new RequestTimeoutException("Timed out waiting for the broker HELLO.", exception);
        }
    }

    async Task ThrowIfAttemptFailedAsync(Task authentication, ITransport transport)
    {
        if (authentication.IsCompleted)
        {
            await authentication.ConfigureAwait(false);
        }

        if (!ReferenceEquals(Volatile.Read(ref _transport), transport))
        {
            throw new ConnectionException(SessionLostWhileEstablishing);
        }
    }

    // Publishes the session only while its transport is still the current one. The check and the
    // state change share one lock section, and a loss handler publishes its own state through the
    // same lock after detaching the transport. So a loss either makes this throw, or is handled
    // after the session became visible. The connection is never authenticated without a transport.
    void CommitSession(ITransport transport, NotificationSession notificationSession)
    {
        lock (_gate)
        {
            if (_closeRequested || _connectionLossTask is { IsCompleted: false } ||
                !ReferenceEquals(Volatile.Read(ref _transport), transport))
            {
                throw new ConnectionException(SessionLostWhileEstablishing);
            }

            _multiplexer.CompleteNotificationRestore(notificationSession);
            _hasEstablishedSession = true;
            _reconnectExhausted = false;
            SetState(ConnectionState.Authenticated);
        }
    }

    // Loss handling never waits on a session attempt or on closing the lost transport, so an attempt
    // may wait on loss handling.
    Task PendingConnectionLoss() => Volatile.Read(ref _connectionLossTask) ?? Task.CompletedTask;

    CancellationToken StartReceiveLoop(ITransport receiveTransport)
    {
        _receiveLoopCts?.Cancel();
        _receiveLoopCts = new CancellationTokenSource();
        var token = _receiveLoopCts.Token;

        _receiveLoop = BackgroundLoop.Run(async () =>
        {
            while (!token.IsCancellationRequested && !_closeRequested)
            {
                try
                {
                    using var data = await receiveTransport.ReceiveAsync(token).ConfigureAwait(false);

                    if (data.IsClosed)
                    {
                        throw new ConnectionException("Transport closed.");
                    }


                    if (!ReferenceEquals(Volatile.Read(ref _transport), receiveTransport))
                    {
                        return;
                    }

                    var frameBytes = data.Memory;

                    if (!frameBytes.IsEmpty)
                    {
                        var frameLimit = EffectiveFrameLimit;

                        if (frameBytes.Length > frameLimit)
                        {
                            throw new ProtocolException($"Received frame length {frameBytes.Length} exceeds configured or negotiated limit {frameLimit}.");
                        }

                        var frame = FrameCodec.DecodeStrict(frameBytes);
                        await DispatchFrameAsync(frame, receiveTransport, token).ConfigureAwait(false);
                    }
                }
                catch (OperationCanceledException) when (token.IsCancellationRequested || _closeRequested)
                {
                    return;
                }
                catch (Exception ex) when (ExceptionPolicy.IsRecoverable(ex))
                {
                    ScheduleConnectionLoss(ex, receiveTransport);
                    return;
                }
            }
        });
        return token;
    }

    ValueTask DispatchFrameAsync(Frame frame, ITransport sessionTransport, CancellationToken ct)
    {
        var decoded = ExtensionCodec.Decode(frame);
        frame = frame with { Payload = decoded.Core };

        if (frame.MessageType is MessageTypes.Hello or MessageTypes.ConnectRejected or MessageTypes.GoAway)
        {
            if (frame.CorrelationId != 0 || (frame.Flags & ~ExtensionCodec.PresentFlag) != 0)
            {
                throw new ProtocolException("Wire 3 control frames must have zero flags and correlation.");
            }

            if (frame.MessageType == MessageTypes.Hello)
            {
                return ApplyHelloAsync(frame.Payload, decoded.CapabilityMask, decoded.ServerLimits, sessionTransport);
            }

            if (frame.MessageType == MessageTypes.ConnectRejected)
            {
                var rejected = new BinaryBufferReader(frame.Payload);
                var code = rejected.ReadU16();
                var message = rejected.ReadString();

                if (!rejected.IsEof)
                {
                    throw new ProtocolException("CONNECT_REJECTED contains trailing bytes.");
                }

                throw code switch
                {
                    UnauthorizedCode => new AuthenticationException($"Broker rejected CONNECT ({code}): {message}", code),
                    VersionMismatchCode => new ProtocolException($"Wire version mismatch ({code}): {message}", code),
                    _ => new ProtocolException($"Broker rejected CONNECT ({code}): {message}", code),
                };
            }

            var goAway = new BinaryBufferReader(frame.Payload);
            var goAwayCode = goAway.ReadU16();
            var graceMs = goAway.ReadU32();
            var reason = goAway.ReadString();

            if (!goAway.IsEof)
            {
                throw new ProtocolException("GOAWAY contains trailing bytes.");
            }

            _telemetry.Log(FitzLogLevel.Info, "fitz.connection.goaway", new Dictionary<string, object?>
            {
                ["code"] = goAwayCode,
                ["grace_ms"] = graceMs,
                ["reason"] = reason,
            });
            _telemetry.LifecycleEvent("goaway", code: goAwayCode, graceMs: graceMs);
            var startGoAway = false;
            lock (_gate)
            {
                if (!ReferenceEquals(_goAwayTransport, sessionTransport))
                {
                    _goAwayTransport = sessionTransport;
                    startGoAway = true;
                }
            }

            if (startGoAway && (goAwayCode == 55 || graceMs == 0))
            {
                ScheduleConnectionLoss(new ConnectionException($"Broker sent GOAWAY ({goAwayCode}): {reason}"), sessionTransport);
            }
            else if (startGoAway)
            {
                var drainToken = _receiveLoopCts?.Token ?? CancellationToken.None;
                _ = EndAfterGoAwayGraceAsync(sessionTransport, graceMs, goAwayCode, reason, drainToken);
            }

            return ValueTask.CompletedTask;
        }


        if (frame.CorrelationId != 0)
        {
            _multiplexer.DispatchCorrelated(
                frame.CorrelationId,
                frame.Payload,
                (frame.Flags & FrameCodec.ResponseFinalFlag) != 0,
                ct);
            return ValueTask.CompletedTask;
        }

        var traceContext = !decoded.TraceContext.IsEmpty && Capabilities.SupportsCapability(TraceContextWire.Capability)
            ? TraceContextWire.Decode(decoded.TraceContext.Span)
            : default;
        _multiplexer.DispatchNotification(frame.MessageType, frame.Payload, traceContext, ct);
        return ValueTask.CompletedTask;
    }

    async Task EndAfterGoAwayGraceAsync(ITransport sessionTransport, uint graceMs, ushort code, string reason, CancellationToken ct)
    {
        try
        {
            await Task.Delay(TimeSpan.FromMilliseconds(graceMs), Time, ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            return;
        }

        ScheduleConnectionLoss(new ConnectionException($"Broker sent GOAWAY ({code}): {reason}"), sessionTransport);
    }

    void ScheduleConnectionLoss(Exception exception, ITransport? failedTransport = null)
    {
        if (_closeRequested)
        {
            return;
        }

        TaskCompletionSource lossCompletion;
        lock (_gate)
        {
            if (_closeRequested || State is not ConnectionState.Authenticated and not ConnectionState.Authenticating and not ConnectionState.Reconnecting)
            {
                return;
            }

            if (failedTransport is not null && !ReferenceEquals(Volatile.Read(ref _transport), failedTransport))
            {
                return;
            }

            if (_connectionLossTask is { IsCompleted: false })
            {
                return;
            }

            lossCompletion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _connectionLossTask = lossCompletion.Task;
        }

        // Teardown cancels session tokens and notifies disconnect listeners synchronously.
        // Those are caller callbacks, so they must not run while _gate is held. The lock therefore
        // no longer keeps teardown ahead of the next session; OpenAndAuthenticateAsync does, by
        // waiting on _connectionLossTask before it starts.
        HandleConnectionLossSafely(exception, failedTransport, lossCompletion);
    }

    void HandleConnectionLossSafely(Exception exception, ITransport? failedTransport, TaskCompletionSource completion)
    {
        try
        {
            HandleConnectionLoss(exception, failedTransport, completion);
        }
        catch (Exception cleanupError) when (ExceptionPolicy.IsRecoverable(cleanupError))
        {
            _telemetry.Log(FitzLogLevel.Warn, "fitz.connection.loss_cleanup_failed", new Dictionary<string, object?>
            {
                ["error"] = cleanupError.Message,
                ["error_detail"] = cleanupError.ToString(),
            });
        }
        finally
        {
            completion.TrySetResult();
        }
    }

    void HandleConnectionLoss(Exception exception, ITransport? failedTransport, TaskCompletionSource handled)
    {
        if (failedTransport is not null && !TryDetachTransport(failedTransport))
        {
            return;
        }

        var transport = failedTransport ?? DetachTransport();

        SignalConnectionClosed();
        NotifyDisconnect();
        _requestGate.Close();
        _multiplexer.SetDisconnected();

        // Only CONNECT_REJECTED answers CONNECT, so only it reaches the caller as it is. Any other
        // loss is a transport failure, and connecting again may succeed.
        var rejection = exception is AuthenticationException or ProtocolException { RejectionCode: not null }
            ? exception
            : null;

        if (rejection is AuthenticationException)
        {
            _authRejected = true;
        }

        _authFailure?.TrySetException(rejection ?? new ConnectionException(DescribeConnectionLoss(exception), exception));
        PublishSessionEnd();

        if (transport is not null)
        {
            RetireTransport(transport);
        }

        if (_closeRequested)
        {
            return;
        }

        if (_authRejected)
        {
            _telemetry.LifecycleEvent("auth_rejected", exception);
            return;
        }

        _telemetry.LifecycleEvent("connection_lost", exception);

        var reconnect = _config.ResolvedReconnect;

        if (!reconnect.Enabled || !_hasEstablishedSession)
        {
            return;
        }


        EnsureReconnectLoop(handled);
    }

    async Task ReconnectLoopAsync(CancellationTokenSource loopCts, CancellationToken ct)
    {
        _insideAttempt.Value = loopCts;
        var reconnect = _config.ResolvedReconnect;
        var backoff = new ExponentialBackoff(reconnect.Backoff ?? DefaultReconnectBackoff, reconnect.MaxBackoff ?? DefaultReconnectMaxBackoff);
        var attempts = 0;

        try
        {
            while (!_closeRequested && attempts < reconnect.MaxAttempts && !_authRejected)
            {
                attempts++;
                SetState(ConnectionState.Reconnecting);

                try
                {
                    await Task.Delay(backoff.Next(), Time, ct).ConfigureAwait(false);

                    if (_closeRequested)
                    {
                        return;
                    }


                    await OpenAndAuthenticateAsync(isReconnect: true, ct).ConfigureAwait(false);
                    return;
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception error) when (_brokerRefusedAttempt && ExceptionPolicy.IsRecoverable(error))
                {
                    break;
                }
                catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
                {
                    // Try again after the next backoff delay, unless the client closed or the
                    // broker rejected the token.
                }
            }

            // Together, so this state cannot overwrite that of a manual attempt that saw the loop stop.
            lock (_gate)
            {
                _reconnectExhausted = true;
                PublishSessionEnd();
            }
        }
        finally
        {
            lock (_gate)
            {
                _reconnectTask = null;
            }

            if (State == ConnectionState.Disconnected)
            {
                EnsureReconnectLoop();
            }
        }
    }

    // `handledLoss` is the loss whose handling ends by starting this loop. It is marked complete
    // under the lock that starts the loop: the loop's first attempt does not wait on the handler
    // that started it, and no other attempt can begin between the two steps.
    void EnsureReconnectLoop(TaskCompletionSource? handledLoss = null)
    {
        lock (_gate)
        {
            handledLoss?.TrySetResult();

            if (_reconnectTask is not null || !CanWaitForReconnectUnsafe())
            {
                return;
            }


            _reconnectCts?.Dispose();
            var loopCts = _reconnectCts = new CancellationTokenSource();
            var ct = loopCts.Token;
            // Queued, not started here: the loop runs caller callbacks, which must not run under _gate.
            _reconnectTask = BackgroundLoop.Run(() => ReconnectLoopAsync(loopCts, ct));
        }
    }

    async Task RestoreReconnectStateAsync(CancellationToken ct)
    {
        var listeners = _reconnectListeners.Snapshot();
        List<Exception>? failures = null;

        _restoreRequestDepth.Value++;

        try
        {
            foreach (var listener in listeners)
            {
                try
                {
                    await listener(ct).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception exception) when (ExceptionPolicy.IsRecoverable(exception))
                {
                    _telemetry.Log(FitzLogLevel.Warn, "fitz.connection.reconnect_listener_failed", new Dictionary<string, object?>
                    {
                        ["error"] = exception.Message,
                        ["error_detail"] = exception.ToString(),
                    });
                    failures ??= [];
                    failures.Add(exception);
                }
            }
        }
        finally
        {
            _restoreRequestDepth.Value--;
        }


        if (failures is not null)
        {
            throw new AggregateException("One or more reconnect listeners failed to restore session state.", failures);
        }
    }

    void RenewConnectionClosedToken()
    {
        CancellationTokenSource? previous;
        lock (_gate)
        {
            previous = _connectionClosedCts;
            _connectionClosedCts = new CancellationTokenSource();
            _connectionClosedToken = _connectionClosedCts.Token;
        }

        CancelConnectionToken(previous);
        previous.Dispose();
    }

    void SignalConnectionClosed()
    {
        CancellationTokenSource current;
        lock (_gate)
        {
            current = _connectionClosedCts;
        }

        CancelConnectionToken(current);
    }

    void CancelConnectionToken(CancellationTokenSource source)
    {
        try
        {
            source.Cancel();
        }
        catch (ObjectDisposedException)
        {
        }
        catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
        {
            _telemetry.HandlerFailed(error);
        }
    }

    void NotifyDisconnect()
    {
        foreach (var listener in _disconnectListeners.Snapshot())
        {
            try
            {
                listener();
            }
            catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
            {
            }
        }
    }

    ITransport? DetachTransport() => Interlocked.Exchange(ref _transport, null);

    // Whoever detaches a transport closes it, so no other session's transport is ever closed.
    bool TryDetachTransport(ITransport transport) =>
        ReferenceEquals(Interlocked.CompareExchange(ref _transport, null, transport), transport);

    (ITransport Transport, CancellationToken Session, int FrameLimit) CaptureTransportSession(CancellationToken? expectedSession)
    {
        lock (_gate)
        {
            EnsureSessionReady();
            var transport = Volatile.Read(ref _transport) ?? throw ConnectionException.BeforeSend("No active transport");
            var session = _connectionClosedToken;

            if (session.IsCancellationRequested || (expectedSession is { } expected && expected != session))
                throw ConnectionException.BeforeSend("The owning connection session has ended.");

            return (transport, session, EffectiveFrameLimit);
        }
    }

    void EnsureSessionReady()
    {
        if (!IsRequestSessionReady)
            throw ConnectionException.BeforeSend("The connection session changed while waiting to send.");
    }

    bool IsRequestSessionReady => !_closeRequested && (State == ConnectionState.Authenticated ||
        (_restoreRequestDepth.Value > 0 && State == ConnectionState.Reconnecting));

    // Also true while the session is being restored, when only the restore itself may send requests.
    internal bool IsSessionOpen(CancellationToken session)
    {
        lock (_gate)
        {
            return !_closeRequested && _connectionClosedToken == session && !session.IsCancellationRequested;
        }
    }

    internal bool IsRequestSessionCurrent(CancellationToken session)
    {
        lock (_gate)
        {
            return IsRequestSessionReady && _transport is not null &&
                _connectionClosedToken == session && !session.IsCancellationRequested;
        }
    }

    void EnsureAuthenticated()
    {
        if (_closeRequested || State != ConnectionState.Authenticated)
        {
            throw ConnectionException.BeforeSend($"Cannot use connection while state is {ConnectionTelemetry.Describe(State)}");
        }
    }

    static RequestLane LaneOf(ushort type) => type switch
    {
        MessageTypes.LeaseRenew or MessageTypes.LeaseRelease => RequestLane.Renewal,
        MessageTypes.QueueComplete or MessageTypes.QueueNack or MessageTypes.QueueExtend => RequestLane.Settlement,
        MessageTypes.RpcCancel => RequestLane.Cancellation,
        MessageTypes.QueueReserve or MessageTypes.LeaseAcquire or MessageTypes.RpcRequest => RequestLane.LongWait,
        _ => RequestLane.Ordinary,
    };

    RequestGate CreateRequestGate() =>
        new(Math.Max(1, _config.MaxInFlightRequests), _config.ResolvedMaxRequestQueueSize, reservePriority: true, Time);

    // A slot, and how long the request waited for it.
    readonly record struct Admission(RequestGate.Releaser Slot, TimeSpan Waited);

    ValueTask<Admission> AcquireRequestSlotAsync(ushort messageType, TimeSpan limit, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        var lane = LaneOf(messageType);
        var gate = Volatile.Read(ref _requestGate);

        if (!gate.TryAcquire(lane, out var slot))
            return WaitForRequestSlotAsync(gate, lane, messageType, limit, ct);

        _requestMetrics?.AdmissionChanged();
        return new ValueTask<Admission>(new Admission(slot, TimeSpan.Zero));
    }

    // A separate method, so that only a request that has to wait pays for a deadline here.
    async ValueTask<Admission> WaitForRequestSlotAsync(
        RequestGate gate,
        RequestLane lane,
        ushort messageType,
        TimeSpan limit,
        CancellationToken ct
    )
    {
        var started = Time.GetTimestamp();
        var waiting = false;
        using var deadline = new CancellationTokenSource(limit, Time);
        using var cancellation = ct.UnsafeRegister(static state => ((CancellationTokenSource)state!).Cancel(), deadline);

        try
        {
            var pending = gate.AcquireAsync(lane, deadline.Token);
            waiting = true;
            _requestMetrics?.AdmissionChanged();
            var slot = await pending.ConfigureAwait(false);
            _requestMetrics?.AdmissionChanged();
            return new Admission(slot, Time.GetElapsedTime(started));
        }
        catch (RequestQueueFullException)
        {
            _telemetry.RequestQueueFull();
            throw;
        }
        catch (OperationCanceledException)
        {
            EndStalledSession(gate, lane);
            ct.ThrowIfCancellationRequested();
            throw TimedOutBeforeSend(messageType);
        }
        finally
        {
            if (waiting)
                FitzOperation.Current?.AddGateWait(Time.GetElapsedTime(started));
        }
    }

    // A long poll is not worth sending once a whole timeout has passed without a slot for it. A
    // caller that asks for unlimited response time limits the wait for a slot itself.
    TimeSpan SlotTimeout(TimeSpan extra) =>
        extra == TimeSpan.MaxValue ? System.Threading.Timeout.InfiniteTimeSpan : ResponseTimeout(TimeSpan.Zero);

    // How long the broker may hold a request on purpose before it answers. A caller that asks for
    // unlimited response time gives up only once that time and a whole timeout have passed, so the
    // answer is overdue right away.
    TimeSpan BrokerHold(TimeSpan extra) => extra == TimeSpan.MaxValue ? -ResponseTimeout(TimeSpan.Zero) : extra;

    RequestTimeoutException TimedOutBeforeSend(ushort messageType)
    {
        _telemetry.RequestTimedOut(messageType, Timeout);
        return RequestTimeoutException.BeforeSend(
            $"Request timeout for message type {messageType} after {Timeout.TotalMilliseconds}ms, before it was sent");
    }

    // An abandoned request keeps its slot until the broker answers it. If such answers are overdue
    // and no request like this one got a slot for a whole timeout, only a new session frees them.
    void EndStalledSession(RequestGate gate, RequestLane lane)
    {
        var timeout = ResponseTimeout(TimeSpan.Zero);

        if (timeout != System.Threading.Timeout.InfiniteTimeSpan && gate.BlockedFor(lane) >= timeout &&
            _multiplexer.FindOverdueSession(timeout) is { } session)
        {
            ScheduleConnectionLossForSession(
                new ConnectionException("The broker did not answer abandoned requests, which still hold their slots."), session);
        }
    }

    (int InFlight, int Queued, int WaitingForConnection) ReadAdmission()
    {
        var (inFlight, queued) = Volatile.Read(ref _requestGate).Snapshot();
        return (inFlight, queued, Volatile.Read(ref _readyWaiterCount));
    }

    internal bool HasNotificationMetrics => _requestMetrics is not null;

    internal void RecordNotificationDrop(ushort messageType, string reason, long count = 1) =>
        _requestMetrics?.NotificationDropped(messageType, reason, count);

    ReadyWaitRegistration? TryAcquireReadyWaitSlot(bool priority)
    {
        lock (_gate)
        {
            if (State == ConnectionState.Authenticated || GetReadyFailure() is not null)
                return null;

            var maximum = _config.ResolvedMaxRequestQueueSize;

            if (_readyWaiterCount < maximum &&
                (priority || _readyWaiterCount - _priorityReadyWaiterCount < RequestGate.BulkCapacity(maximum)))
            {
                _readyWaiterCount++;

                if (priority)
                    _priorityReadyWaiterCount++;

                return new ReadyWaitRegistration(this, priority);
            }
        }

        _telemetry.RequestQueueFull();
        throw new RequestQueueFullException("The Fitz connection wait queue is full.");
    }

    void ReleaseReadyWaitSlot(bool priority)
    {
        lock (_gate)
        {
            _readyWaiterCount--;

            if (priority)
                _priorityReadyWaiterCount--;
        }

        _requestMetrics?.AdmissionChanged();
    }

    Exception? GetReadyFailure()
    {
        if (State == ConnectionState.Authenticated)
        {
            return null;
        }

        if (_authRejected)
        {
            return AuthenticationException.BeforeSend(AuthenticationRejected);
        }

        if (_closeRequested || State == ConnectionState.Closed)
        {
            return ConnectionException.BeforeSend("Connection closed");
        }

        if (State is ConnectionState.Connecting
            or ConnectionState.Connected
            or ConnectionState.Authenticating
            or ConnectionState.Reconnecting)
        {
            return null;
        }

        if (State == ConnectionState.Disconnected && CanWaitForReconnect())
        {
            return null;
        }

        return ConnectionException.BeforeSend($"Cannot use connection while state is {ConnectionTelemetry.Describe(State)}");
    }

    bool CanWaitForReconnect()
    {
        lock (_gate)
        {
            return CanWaitForReconnectUnsafe();
        }
    }

    bool CanWaitForReconnectUnsafe()
    {
        var reconnect = _config.ResolvedReconnect;
        return reconnect.Enabled
            && _hasEstablishedSession
            && !_reconnectExhausted
            && !_authRejected
            && !_closeRequested;
    }

    void SetState(ConnectionState next)
    {
        TaskCompletionSource<bool> previous;
        lock (_gate)
        {
            _state = next;
            previous = _stateChanged;
            _stateChanged = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        }

        previous.TrySetResult(true);
    }

    // Publishes the state of a connection without a session. A close and a rejected token are both
    // final, so they are read under the lock that publishes the state: whichever of the loss
    // handler, the attempt and the reconnect loop comes last, a final state stays.
    void PublishSessionEnd()
    {
        lock (_gate)
        {
            SetState(_closeRequested || _authRejected ? ConnectionState.Closed : ConnectionState.Disconnected);
        }
    }

    AsyncHandlerDispatcher[] SnapshotAsyncHandlerDispatchers()
    {
        lock (_gate)
        {
            return [.. _asyncHandlerDispatchers.Values];
        }
    }

    void OnMultiplexerError(Exception exception, NotificationSession session)
    {
        if (!session.IsCurrent)
        {
            return;
        }

        _telemetry.Log(FitzLogLevel.Warn, "fitz.connection.notification_dispatch_failed", new Dictionary<string, object?>
        {
            ["error"] = exception.Message,
        });

        if (exception is SubscriptionBackpressureException)
        {
            if (NotificationDeliveryFailed is { } listeners)
            {
                foreach (Action<Exception, CancellationToken> listener in listeners.GetInvocationList())
                {
                    try
                    {
                        listener(exception, session.Closed);
                    }
                    catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
                    {
                    }
                }
            }

            ScheduleConnectionLossForSession(exception, session.Closed);
        }
    }

    static string DescribeConnectionLoss(Exception exception)
    {
        return exception.Message.Length > 0
            ? exception.Message
            : "connection closed during CONNECT";
    }


    static TimeSpan Min(TimeSpan left, TimeSpan right) => left <= right ? left : right;

    async Task TryCancelAsync(CancellationTokenSource? source)
    {
        if (source is null)
        {
            return;
        }

        try
        {
            await source.CancelAsync().WaitAsync(Timeout, Time, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
        {
        }
    }

    // Closing can wait on a peer that has gone silent, so nothing that leads to the next session waits
    // for it. CloseAsync does, so a closed client leaves no transport behind.
    void RetireTransport(ITransport transport)
    {
        var cleanup = CloseAndDisposeTransportAsync(transport);
        lock (_gate)
        {
            _transportCleanup = _transportCleanup.IsCompleted ? cleanup : Task.WhenAll(_transportCleanup, cleanup);
        }
    }

    async Task CloseAndDisposeTransportAsync(ITransport transport)
    {
        try
        {
            await transport.CloseAsync().WaitAsync(Timeout, Time).ConfigureAwait(false);
        }
        catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
        {
        }

        await DisposeTransportAsync(transport, CancellationToken.None).ConfigureAwait(false);
    }

    async Task DisposeTransportAsync(ITransport transport, CancellationToken ct)
    {
        try
        {
            await transport.DisposeAsync().AsTask().WaitAsync(Timeout, Time, ct).ConfigureAwait(false);
        }
        catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
        {
        }
    }

    static TaskCompletionSource<bool> CreateCompletedStateSignal()
    {
        var completed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        completed.TrySetResult(true);
        return completed;
    }

    sealed class ReadyWaitRegistration(FitzConnection owner, bool priority) : IDisposable
    {
        bool _disposed;

        public void Dispose()
        {
            if (!Interlocked.Exchange(ref _disposed, true))
                owner.ReleaseReadyWaitSlot(priority);
        }
    }
}
