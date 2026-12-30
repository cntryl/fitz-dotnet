using System.Runtime.CompilerServices;
using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Observability;
using Cntryl.Fitz.Protocol;
using Cntryl.Fitz.Runtime;

namespace Cntryl.Fitz.Domains.Rpc;

/// <summary>
/// The default <see cref="IRpcClient"/>: RPC calls and worker registrations.
/// </summary>
/// <remarks>
/// This class owns the caller side (calls, response streams, cancellation) and routes the
/// worker side to <see cref="RpcWorkerHost"/>; <see cref="RpcWire"/> holds the wire format.
/// Obtained from <see cref="FitzClient"/> rather than constructed directly. The public
/// constructors exist for testing against a transport delegate.
/// </remarks>
sealed class RpcClient : IRpcClient, IDisposable
{
    readonly FitzConnection? _connection;
    readonly Func<ushort, ReadOnlyMemory<byte>, CancellationToken, ValueTask> _send;
    readonly RpcSessionSend _sendOnSession;
    readonly Func<ushort, ReadOnlyMemory<byte>, Action, CancellationToken, ValueTask<CancellationToken>> _sendInSession;
    readonly Func<ushort, Action<ReadOnlyMemory<byte>>, IDisposable>? _registerNotificationHandler;
    readonly Func<CancellationToken>? _getConnectionClosedToken;
    readonly RpcWorkerHost? _workers;
    static readonly TimeSpan DefaultResponseTimeout = TimeSpan.FromSeconds(30);

    // How long a cancellation waits for the broker's acknowledgement before it is reported as unconfirmed.
    static readonly TimeSpan CancellationConfirmationWindow = TimeSpan.FromSeconds(5);

    readonly TimeSpan _responseTimeout;
    readonly int _responseBufferCapacity;
    readonly TimeProvider _time;
    readonly FitzObservabilityOptions? _observability;
    readonly Lock _responseSync = new();
    readonly Dictionary<Guid, RpcCallState> _calls = [];
    readonly Dictionary<Guid, PendingCancellation> _pendingCancellations = [];

    bool _disposed;
    IDisposable? _rpcResponseRegistration;
    IDisposable? _rpcLifecycleRegistration;

    internal RpcClient(FitzConnection connection)
        : this(
            connection.RequestAsync,
            connection.SendAsync,
            // Responses must reach their call before the client sees the connection close behind them.
            (type, handler) => type == MessageTypes.RpcResponse
                ? connection.RegisterReceiveHandler(type, handler)
                : connection.RegisterNotificationHandler(type, handler),
            connection.OnReconnect,
            () => connection.ConnectionClosedToken,
            // Each worker's own limit bounds its handlers, so the shared dispatcher adds none by default.
            // A handler waiting for a call to another worker here must not block that worker.
            (handler, rejected) => connection.TryDispatchAsyncHandler("rpc", handler, rejected, defaultMaxConcurrency: int.MaxValue),
            connectionTimeout: connection.Timeout,
            onWorkerError: connection.ReportAsyncHandlerError,
            onWorkerSaturated: connection.ReportAsyncHandlerSaturated,
            sendInSession: (type, payload, onWrite, ct) => connection.SendInSessionAsync(type, payload, correlate: true, ct, onWriteAttempt: onWrite),
            timeProvider: connection.Time,
            observability: connection.Observability,
            connection: connection,
            responseBufferCapacity: connection.SubscriptionBufferCapacity,
            sendOnSession: async (type, payload, session, ct) =>
            {
                var correlate = RpcWire.UsesRequestCorrelation(type, payload.Span);
                _ = await connection.SendInSessionAsync(type, payload, correlate, ct, session).ConfigureAwait(false);
            })
    {
    }

    /// <summary>
    /// Creates a domain client over a request delegate, for testing without a broker.
    /// </summary>
    public RpcClient(
        Func<ushort, byte[], CancellationToken, Task<byte[]>> request,
        Func<ushort, byte[], CancellationToken, Task>? send = null,
        Func<ushort, Action<byte[]>, IDisposable>? registerNotificationHandler = null,
        Func<Func<CancellationToken, ValueTask>, IDisposable>? onReconnect = null,
        Func<CancellationToken>? getConnectionClosedToken = null,
        Func<Func<CancellationToken, ValueTask>, bool>? dispatchAsyncHandler = null,
        TimeSpan? connectionTimeout = null
    )
        : this(
            async (messageType, payload, ct) => new ReadOnlyMemory<byte>(await request(messageType, payload.ToArray(), ct).ConfigureAwait(false)),
            AdaptSend(request, send),
            NotificationRegistrationAdapter.Adapt(registerNotificationHandler),
            onReconnect,
            getConnectionClosedToken,
            dispatchAsyncHandler is null
                ? null
                : (handler, _) => dispatchAsyncHandler(handler),
            connectionTimeout,
            onWorkerError: null)
    {
        ArgumentNullException.ThrowIfNull(request);
    }

    // Without a send delegate, fire-and-forget frames go through the request delegate.
    static Func<ushort, ReadOnlyMemory<byte>, CancellationToken, ValueTask> AdaptSend(
        Func<ushort, byte[], CancellationToken, Task<byte[]>> request,
        Func<ushort, byte[], CancellationToken, Task>? send
    )
    {
        if (send is null)
            return async (messageType, payload, ct) => _ = await request(messageType, payload.ToArray(), ct).ConfigureAwait(false);

        return async (messageType, payload, ct) => await send(messageType, payload.ToArray(), ct).ConfigureAwait(false);
    }

    internal RpcClient(
        Func<ushort, ReadOnlyMemory<byte>, CancellationToken, ValueTask<ReadOnlyMemory<byte>>> request,
        Func<ushort, ReadOnlyMemory<byte>, CancellationToken, ValueTask> send,
        Func<ushort, Action<ReadOnlyMemory<byte>>, IDisposable>? registerNotificationHandler = null,
        Func<Func<CancellationToken, ValueTask>, IDisposable>? onReconnect = null,
        Func<CancellationToken>? getConnectionClosedToken = null,
        AsyncHandlerDispatch? dispatchAsyncHandler = null,
        TimeSpan? connectionTimeout = null,
        Action<Exception>? onWorkerError = null,
        Func<ushort, ReadOnlyMemory<byte>, Action, CancellationToken, ValueTask<CancellationToken>>? sendInSession = null,
        TimeProvider? timeProvider = null,
        RpcSessionSend? sendOnSession = null,
        FitzObservabilityOptions? observability = null,
        FitzConnection? connection = null,
        int responseBufferCapacity = SubscriptionRegistration<RpcResponseFrame>.DefaultCapacity,
        Action<int, int>? onWorkerSaturated = null
    )
    {
        _connection = connection;
        _observability = observability;
        _time = timeProvider ?? TimeProvider.System;
        _send = send;
        _sendOnSession = sendOnSession ?? ((type, payload, _, ct) => send(type, payload, ct));
        _sendInSession = sendInSession ?? SendWithCapturedSessionAsync;
        _registerNotificationHandler = registerNotificationHandler;
        _getConnectionClosedToken = getConnectionClosedToken;
        _responseTimeout = connectionTimeout ?? DefaultResponseTimeout;
        _responseBufferCapacity = responseBufferCapacity;
        _workers = registerNotificationHandler is null
            ? null
            : new RpcWorkerHost(
                this,
                request,
                _sendOnSession,
                registerNotificationHandler,
                EnsureRpcLifecycleHandlerInitialized,
                onReconnect,
                getConnectionClosedToken,
                dispatchAsyncHandler,
                onWorkerError,
                onWorkerSaturated,
                _time,
                observability,
                connection);
    }

    async ValueTask<CancellationToken> SendWithCapturedSessionAsync(
        ushort messageType,
        ReadOnlyMemory<byte> payload,
        Action onWrite,
        CancellationToken ct
    )
    {
        // Delegate-backed test clients have no transport-generation API. Capture their
        // supplied lifetime before sending; real connections return the actual lifetime.
        var session = _getConnectionClosedToken?.Invoke() ?? CancellationToken.None;
        onWrite();
        await _send(messageType, payload, ct).ConfigureAwait(false);
        return session;
    }

    /// <inheritdoc />
    public RpcCall CallStreamingAsync(
        string route,
        ReadOnlyMemory<byte> body,
        CancellationToken ct = default
    ) => CallStreamingAsync(route, body, null, ct);

    /// <inheritdoc />
    public RpcCall CallStreamingAsync(
        string route,
        ReadOnlyMemory<byte> body,
        TimeSpan? timeout,
        CancellationToken ct = default
    )
    {
        ThrowIfDisposed();

        if (!RouteValidation.IsConcreteRoute(route, "rpc"))
        {
            throw new ArgumentException($"route '{route}' must be a concrete rpc route", nameof(route));
        }


        if (_registerNotificationHandler == null)
        {
            throw new InvalidOperationException("Notification handlers not configured for RPC streaming");
        }


        if (timeout is { } requestedTimeout && requestedTimeout < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(timeout), "RPC timeout cannot be negative.");
        }

        if (timeout is { } boundedTimeout && boundedTimeout > RpcWire.MaxCallBudget)
        {
            throw new ArgumentOutOfRangeException(nameof(timeout), "RPC timeout cannot exceed one day.");
        }

        var cancellation = new TaskCompletionSource<RpcCancellationOutcome>(TaskCreationOptions.RunContinuationsAsynchronously);
        var frames = Operations.RpcCall.IsEnabled
            ? ObserveCallAsync(route, body, timeout, cancellation, ct)
            : CallCoreAsync(route, body, timeout, cancellation, ct);
        return new RpcCall(frames, cancellation.Task);
    }

    // One span covers the whole call. An async iterator loses ambient values at every yield, so the
    // operation is made current again before each step of the inner sequence.
    async IAsyncEnumerable<RpcResponseFrame> ObserveCallAsync(
        string route,
        ReadOnlyMemory<byte> body,
        TimeSpan? timeout,
        TaskCompletionSource<RpcCancellationOutcome> cancellation,
        [EnumeratorCancellation] CancellationToken ct
    )
    {
        using var operation = FitzOperation.Start(Operations.RpcCall, _observability, route);
        var frames = CallCoreAsync(route, body, timeout, cancellation, ct).GetAsyncEnumerator(ct);

        try
        {
            while (true)
            {
                operation.Enter();

                try
                {
                    if (!await frames.MoveNextAsync().ConfigureAwait(false))
                        break;
                }
                catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
                {
                    operation.Fail(error);
                    throw;
                }

                yield return frames.Current;
            }
        }
        finally
        {
            operation.Enter();
            await frames.DisposeAsync().ConfigureAwait(false);
        }
    }

    async IAsyncEnumerable<RpcResponseFrame> CallCoreAsync(
        string route,
        ReadOnlyMemory<byte> body,
        TimeSpan? timeout,
        TaskCompletionSource<RpcCancellationOutcome> cancellation,
        [EnumeratorCancellation] CancellationToken ct
    )
    {
        var budgetStartedAt = _time.GetTimestamp();
        var deadline = new CallDeadline(timeout, _time, ct);
        var callToken = deadline.Token;
        // An explicit budget bounds the whole call, so a slow first frame within it is not an
        // error. Without one, each frame must arrive within the connection's response timeout.
        var frameTimeout = timeout is null ? _responseTimeout : Timeout.InfiniteTimeSpan;
        var correlationId = Guid.NewGuid();
        var correlationBytes = RpcWire.GuidToNetworkBytes(correlationId);
        var channel = new SubscriptionChannel<RpcResponseFrame>(_responseBufferCapacity, _connection?.ReceiveBudget);
        var call = new RpcCallState(this, correlationId, channel, cancellation, deadline);
        Task<CancellationToken>? canceledSend = null;
        var connectionClosedToken = CancellationToken.None;
        byte cancellationReason = 1;

        if (_connection is not null)
            channel.SetReclaimHandler(call.OnReclaimed);

        try
        {
            callToken.ThrowIfCancellationRequested();
            lock (_responseSync)
            {
                EnsureRpcResponseHandlerInitializedLocked();
                _calls.Add(correlationId, call);
            }

            if (callToken.CanBeCanceled)
            {
                var consumer = new WeakReference<RpcCallState>(call);
                deadline.Attach(callToken.UnsafeRegister((_, _) =>
                {
                    if (!consumer.TryGetTarget(out var canceled))
                        return;

                    var wasRouted = Detach(correlationId, canceled, terminal: false);
                    canceled.Channel.Dispose();

                    if (wasRouted && canceled.WasSent)
                    {
                        _ = FinishCallAsync(correlationId, correlationBytes, canceled, canceled.CancellationReason, canceled.Session);
                    }
                }, null));
            }

            var send = SendRequestAsync(
                route, body, correlationId, correlationBytes, timeout - _time.GetElapsedTime(budgetStartedAt), call, callToken);

            if (send.IsCompleted || !callToken.CanBeCanceled)
            {
                connectionClosedToken = await send.ConfigureAwait(false);
            }
            else
            {
                // A started WebSocket write can finish after the caller's local deadline.
                // SendRequestAsync owns its buffer until that write settles.
                var pending = send.AsTask();

                try
                {
                    connectionClosedToken = await pending.WaitAsync(callToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (callToken.IsCancellationRequested)
                {
                    canceledSend = pending;
                    cancellationReason = deadline.CancellationReason;
                    throw;
                }
            }

            call.MarkSent();
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed), this);

            if (call.NeedsCancellation || callToken.IsCancellationRequested)
            {
                _ = FinishCallAsync(correlationId, correlationBytes, call, deadline.CancellationReason, connectionClosedToken);
            }

            while (true)
            {
                SubscriptionReadResult<RpcResponseFrame> result;

                try
                {
                    result = await channel.ReadAsync(callToken).AsTask().WaitAsync(frameTimeout, _time, callToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (callToken.IsCancellationRequested)
                {
                    cancellationReason = deadline.CancellationReason;
                    throw;
                }
                catch (TimeoutException)
                {
                    cancellationReason = 2;
                    throw new RequestTimeoutException($"RPC stream timed out after {frameTimeout.TotalMilliseconds}ms without a response frame");
                }

                if (!result.HasItem)
                {
                    break;
                }

                yield return result.Item;
            }
        }
        finally
        {
            // The broker ended the response stream, even if the caller stopped reading it early.
            if (call.IsTerminal)
                FitzOperation.Performing(Operations.RpcCall)?.Succeed();

            Detach(correlationId, call, terminal: false);
            channel.Dispose();

            if (canceledSend is not null)
            {
                _ = FinishCancellationAfterSendAsync(
                    canceledSend, correlationId, correlationBytes, call, cancellationReason, deadline).AsTask();
            }
            else
            {
                var canceled = callToken.IsCancellationRequested;
                deadline.Dispose();
                var finish = FinishCallAsync(correlationId, correlationBytes, call, cancellationReason, connectionClosedToken);

                if (!canceled)
                    await finish.ConfigureAwait(false);
            }
        }
    }

    async ValueTask<CancellationToken> SendRequestAsync(
        string route,
        ReadOnlyMemory<byte> body,
        Guid id,
        byte[] correlationBytes,
        TimeSpan? remainingBudget,
        RpcCallState call,
        CancellationToken ct
    )
    {
        using var writer = RpcWire.EncodeRequest(correlationBytes, route, body.Span, remainingBudget, _connection);

        try
        {
            if (_connection is not null)
            {
                return await _connection.SendInSessionAsync(MessageTypes.RpcRequest, writer.WrittenMemory,
                    correlate: true, ct, onWriteAttempt: call.MarkWriteAttempted,
                    onSession: session => BindSession(id, call, session)).ConfigureAwait(false);
            }

            var session = await _sendInSession(MessageTypes.RpcRequest, writer.WrittenMemory, call.MarkWriteAttempted, ct).ConfigureAwait(false);
            BindSession(id, call, session);
            return session;
        }
        catch (Exception error) when (FitzRequestOutcome.WasNotSent(error))
        {
            call.ClearWriteAttempt();
            throw;
        }
    }

    void BindSession(Guid id, RpcCallState call, CancellationToken session)
    {
        call.Session = session;

        if (session.CanBeCanceled)
        {
            call.AttachSessionRegistration(session.UnsafeRegister((_, _) =>
            {
                if (Detach(id, call, terminal: false))
                {
                    call.Channel.Complete(new ConnectionException("Connection closed or reset"));

                    if (call.WasSent || call.WriteAttempted)
                    {
                        call.Cancellation.TrySetResult(RpcCancellationOutcome.ConnectionClosed);
                    }
                }
            }, null));
        }
    }

    async ValueTask FinishCancellationAfterSendAsync(
        Task<CancellationToken> send,
        Guid correlationId,
        byte[] correlationBytes,
        RpcCallState call,
        byte reason,
        CallDeadline deadline
    )
    {
        var session = CancellationToken.None;

        try
        {
            session = await send.ConfigureAwait(false);
            call.MarkSent();
        }
        catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
        {
            // The local wait has already ended. Report the write outcome through RpcCall.Cancellation.
        }
        finally
        {
            deadline.Dispose();
        }

        await FinishCallAsync(correlationId, correlationBytes, call, reason, session).ConfigureAwait(false);
    }

    Task FinishCallAsync(
        Guid correlationId,
        byte[] correlationBytes,
        RpcCallState call,
        byte reason,
        CancellationToken session
    )
    {
        if (!call.TryFinish())
        {
            return Task.CompletedTask;
        }

        if (call.IsTerminal)
            call.Cancellation.TrySetResult(RpcCancellationOutcome.NotRequested);
        else if (!call.WasSent)
            call.Cancellation.TrySetResult(call.WriteAttempted ? RpcCancellationOutcome.Unconfirmed : RpcCancellationOutcome.RequestNotSent);
        else if (session.IsCancellationRequested || Volatile.Read(ref _disposed))
            call.Cancellation.TrySetResult(RpcCancellationOutcome.ConnectionClosed);
        else
            return RequestCancellationAsync(correlationId, correlationBytes, call, reason, session);

        return Task.CompletedTask;
    }

    void HandleRpcResponse(ReadOnlyMemory<byte> payload)
    {
        try
        {
            var reader = new BinaryBufferReader(payload);

            if (reader.RemainingBytes < RpcWire.CorrelationIdLength)
            {
                return;
            }


            var correlationId = RpcWire.GuidFromNetworkBytes(reader.ReadSpan(RpcWire.CorrelationIdLength));
            RpcCallState? call;
            lock (_responseSync)
            {
                _calls.TryGetValue(correlationId, out call);
            }

            if (call is null)
            {
                return;
            }


            var sequence = reader.ReadU64();
            var flags = reader.ReadU8();

            if ((flags & ~RpcWire.ResponseFlagStreamEnd) != 0)
            {
                throw new ProtocolException("RPC response contains unsupported flags.");
            }


            // The receive handler runs directly on the pooled frame. Copy the body
            // before the receive loop returns that frame to the pool.
            var responseBody = reader.ReadMemory(reader.ReadU32());

            if (!reader.IsEof)
            {
                throw new ProtocolException("RPC response contains trailing bytes.");
            }


            var streamEnd = (flags & RpcWire.ResponseFlagStreamEnd) != 0;

            BufferBudget.Credit credit = default;

            try
            {
                var bytes = BufferBudget.FrameCharge(responseBody.Length * (streamEnd ? 2 : 1));

                if (!(streamEnd && responseBody.IsEmpty) && !call.Channel.TryReserve(bytes, out credit))
                {
                    OverflowResponse(correlationId, call, streamEnd);
                    return;
                }


                if (streamEnd && RpcWire.TryDecodeTerminalError(responseBody.Span) is { } rpcError)
                {
                    CompleteRpcCall(correlationId, call, rpcError, ref credit);
                    return;
                }


                if (!call.TryAcceptSequence(sequence))
                {
                    CompleteRpcCall(correlationId, call,
                        new RpcException($"RPC response sequence {sequence} is out of order", "INVALID_SEQUENCE", domainCode: FitzErrorCodes.RpcInvalidSequence));
                    return;
                }

                if (!streamEnd)
                {
                    var frame = new RpcResponseFrame(responseBody.IsEmpty ? [] : responseBody.ToArray(), sequence);

                    if (!call.Channel.PostNotification(frame, isLast: false, ref credit))
                    {
                        OverflowResponse(correlationId, call, streamEnd: false);
                    }
                }
                else if (Detach(correlationId, call, terminal: true))
                {
                    if (!responseBody.IsEmpty)
                    {
                        call.Channel.PostNotification(new RpcResponseFrame(responseBody.ToArray(), sequence), isLast: true, ref credit);
                    }
                    else
                    {
                        call.Channel.Complete();
                    }

                    call.Cancellation.TrySetResult(RpcCancellationOutcome.NotRequested);
                }
            }
            finally
            {
                credit.Dispose();
            }
        }
        catch (FitzException exception) when (RpcWire.PeekCorrelationId(payload) is { } failedId)
        {
            RpcCallState? call;
            lock (_responseSync)
            {
                _calls.TryGetValue(failedId, out call);
            }

            if (call is not null)
            {
                CompleteRpcCall(failedId, call, exception);
            }
        }
    }

    void EnsureRpcResponseHandlerInitializedLocked()
    {
        ThrowIfDisposed();
        _rpcResponseRegistration ??= _registerNotificationHandler!(MessageTypes.RpcResponse, HandleRpcResponse);
        EnsureRpcLifecycleHandlerInitializedLocked();
    }

    void EnsureRpcLifecycleHandlerInitializedLocked() =>
        _rpcLifecycleRegistration ??= _registerNotificationHandler!(MessageTypes.RpcLifecycle, HandleRpcLifecycle);

    void CompleteRpcCall(Guid correlationId, RpcCallState call, Exception exception)
    {
        BufferBudget.Credit credit = default;
        CompleteRpcCall(correlationId, call, exception, ref credit);
    }

    void CompleteRpcCall(Guid correlationId, RpcCallState call, Exception exception, ref BufferBudget.Credit credit)
    {
        if (!Detach(correlationId, call, terminal: true))
            return;

        call.Channel.Complete(exception, ref credit);
        call.Cancellation.TrySetResult(RpcCancellationOutcome.NotRequested);
    }

    void OverflowResponse(Guid id, RpcCallState call, bool streamEnd)
    {
        if (!Detach(id, call, terminal: streamEnd))
        {
            return;
        }

        call.Channel.Complete(new SubscriptionBackpressureException("The local RPC response buffer or receive budget is full."));

        if (streamEnd)
        {
            call.Cancellation.TrySetResult(RpcCancellationOutcome.NotRequested);
        }
        else
        {
            call.NeedsCancellation = true;

            if (call.WasSent)
            {
                _ = FinishCallAsync(id, RpcWire.GuidToNetworkBytes(id), call, 1, call.Session);
            }
        }
    }

    // Detach from the routing map independently of the consumer draining its accepted frames.
    bool Detach(Guid id, RpcCallState call, bool terminal)
    {
        lock (_responseSync)
        {
            if (!_calls.TryGetValue(id, out var registered) || !ReferenceEquals(registered, call))
            {
                return false;
            }

            if (terminal)
            {
                call.MarkTerminal();
            }

            _calls.Remove(id);
        }

        call.ReleaseSessionRegistration();
        return true;
    }

    async Task RequestCancellationAsync(
        Guid correlationId,
        byte[] correlationBytes,
        RpcCallState call,
        byte reason,
        CancellationToken session
    )
    {
        var pending = new PendingCancellation(call.Cancellation);
        lock (_responseSync)
        {
            if (Volatile.Read(ref _disposed))
            {
                pending.Result.TrySetResult(RpcCancellationOutcome.ConnectionClosed);
                return;
            }

            if (_pendingCancellations.ContainsKey(correlationId))
            {
                return;
            }

            _pendingCancellations.Add(correlationId, pending);
        }
        _ = ExpireCancellationAsync(correlationId, pending, session);

        using var budget = new CancellationTokenSource(CancellationConfirmationWindow, _time);
        using var cleanup = CancellationTokenSource.CreateLinkedTokenSource(session, budget.Token);

        try
        {
            using var writer = _connection?.CreateWriter(control: true) ?? new BinaryBufferWriter();
            writer.WriteU8(RpcWire.CancelRequest);
            writer.WriteBytes(correlationBytes);
            writer.WriteU8(reason);
            await _sendOnSession(MessageTypes.RpcCancel, writer.WrittenMemory, session, cleanup.Token).ConfigureAwait(false);
        }
        catch (Exception exception) when (ExceptionPolicy.IsRecoverable(exception))
        {
            CompleteCancellation(
                correlationId,
                pending,
                session.IsCancellationRequested || exception is ConnectionException or ObjectDisposedException
                    ? RpcCancellationOutcome.ConnectionClosed
                    : RpcCancellationOutcome.Unconfirmed);
        }
    }

    async Task ExpireCancellationAsync(Guid correlationId, PendingCancellation pending, CancellationToken session)
    {
        try
        {
            await pending.Result.Task.WaitAsync(CancellationConfirmationWindow, _time, session).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            CompleteCancellation(correlationId, pending, RpcCancellationOutcome.Unconfirmed);
        }
        catch (OperationCanceledException) when (session.IsCancellationRequested)
        {
            CompleteCancellation(correlationId, pending, RpcCancellationOutcome.ConnectionClosed);
        }
    }

    void CompleteCancellation(
        Guid correlationId,
        PendingCancellation pending,
        RpcCancellationOutcome outcome
    )
    {
        lock (_responseSync)
        {
            if (!_pendingCancellations.TryGetValue(correlationId, out var registered) || !ReferenceEquals(registered, pending))
            {
                return;
            }

            _pendingCancellations.Remove(correlationId);
        }
        pending.Result.TrySetResult(outcome);
    }

    void HandleRpcLifecycle(ReadOnlyMemory<byte> payload)
    {
        if (payload.Length != 18)
        {
            return;
        }

        var correlationId = RpcWire.GuidFromNetworkBytes(payload.Span.Slice(1, RpcWire.CorrelationIdLength));

        if (payload.Span[0] == 2 && payload.Span[17] is >= 1 and <= 4)
        {
            _workers?.Cancel(correlationId);
            return;
        }


        if (payload.Span[0] != 4 || RpcWire.MapCancellationStatus(payload.Span[17]) is not { } outcome)
        {
            return;
        }

        PendingCancellation? pending;
        lock (_responseSync)
        {
            _pendingCancellations.TryGetValue(correlationId, out pending);
        }

        if (pending is not null)
        {
            CompleteCancellation(correlationId, pending, outcome);
        }
    }

    void EnsureRpcLifecycleHandlerInitialized()
    {
        if (_registerNotificationHandler is null)
        {
            return;
        }

        lock (_responseSync)
        {
            ThrowIfDisposed();
            EnsureRpcLifecycleHandlerInitializedLocked();
        }
    }

    /// <inheritdoc />
    public Task<RpcWorkerRegistration> RegisterWorkerAsync(
        string pattern,
        Func<RpcRequest, IRpcResponseWriter, CancellationToken, ValueTask> handler,
        RpcWorkerOptions? options = null,
        CancellationToken ct = default
    )
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(handler);

        if (!RouteValidation.IsRegistrationPattern(pattern, "rpc"))
        {
            throw new ArgumentException($"pattern '{pattern}' must use whole-segment * or ** wildcards", nameof(pattern));
        }


        if (_workers is null)
        {
            throw new InvalidOperationException("Notification handlers not configured for worker registration");
        }

        var maxConcurrency = options?.MaxConcurrency ?? 1;

        if (maxConcurrency is < 1 or > 1024)
        {
            throw new ArgumentOutOfRangeException(nameof(options), "MaxConcurrency must be between 1 and 1024.");
        }


        return _workers.RegisterAsync(pattern, handler, maxConcurrency, ct);
    }

    /// <summary>Releases local resources and ends any registrations this client owns.</summary>
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, true))
        {
            return;
        }

        RpcCallState[] calls;
        PendingCancellation[] pendingCancellations;
        lock (_responseSync)
        {
            _rpcResponseRegistration?.Dispose();
            _rpcResponseRegistration = null;
            _rpcLifecycleRegistration?.Dispose();
            _rpcLifecycleRegistration = null;
            calls = [.. _calls.Values];
            _calls.Clear();
            pendingCancellations = [.. _pendingCancellations.Values];
            _pendingCancellations.Clear();
        }

        foreach (var call in calls)
        {
            call.ReleaseSessionRegistration();
            call.Channel.Complete(new ObjectDisposedException(nameof(RpcClient)));
            // A send still in progress settles its own outcome when the write returns.
            if (call.WasSent)
                call.Cancellation.TrySetResult(RpcCancellationOutcome.ConnectionClosed);
        }

        foreach (var pending in pendingCancellations)
        {
            pending.Result.TrySetResult(RpcCancellationOutcome.ConnectionClosed);
        }

        _workers?.Dispose();
    }

    void ThrowIfDisposed() => FitzRequestOutcome.ThrowIfDisposed(Volatile.Read(ref _disposed), this);

    readonly struct CallDeadline : IDisposable
    {
        readonly CancellationScope? _scope;

        internal CallDeadline(TimeSpan? timeout, TimeProvider time, CancellationToken caller)
        {
            _scope = timeout.HasValue || caller.CanBeCanceled ? new CancellationScope(timeout, time, caller) : null;
        }

        internal CancellationToken Token => _scope?.Token ?? CancellationToken.None;
        internal byte CancellationReason => _scope?.TimedOut == true ? (byte)2 : (byte)1;

        internal void Attach(CancellationTokenRegistration registration) => _scope!.Registration = registration;

        public void Dispose() => _scope?.Dispose();

        // The cancellation callback refers weakly to the consumer. After routing ends, losing
        // the enumerator can collect this scope and remove its link to a long-lived caller token.
        sealed class CancellationScope : IDisposable
        {
            readonly CancellationTokenSource? _timeout;
            readonly CancellationTokenSource? _linked;
            bool _disposed;

            internal CancellationScope(TimeSpan? timeout, TimeProvider time, CancellationToken caller)
            {
                _timeout = timeout is { } duration ? new CancellationTokenSource(duration, time) : null;
                _linked = _timeout is not null
                    ? CancellationTokenSource.CreateLinkedTokenSource(caller, _timeout.Token)
                    : CancellationTokenSource.CreateLinkedTokenSource(caller);
            }

            internal CancellationToken Token => _linked!.Token;
            internal bool TimedOut => _timeout?.IsCancellationRequested == true;
            internal CancellationTokenRegistration Registration { get; set; }

            ~CancellationScope() => Dispose();

            public void Dispose()
            {
                if (Interlocked.Exchange(ref _disposed, true))
                    return;

                _ = Registration.Unregister();
                _linked?.Dispose();
                _timeout?.Dispose();
                GC.SuppressFinalize(this);
            }
        }
    }

    sealed class RpcCallState(
        RpcClient owner,
        Guid correlationId,
        SubscriptionChannel<RpcResponseFrame> channel,
        TaskCompletionSource<RpcCancellationOutcome> cancellation,
        CallDeadline deadline
    )
    {
        readonly Lock _gate = new();
        ulong _nextSequence;
        bool _terminal;
        bool _sent;
        bool _detached;
        bool _needsCancellation;
        int _finished;
        CancellationTokenRegistration _sessionRegistration;

        internal CancellationToken Session { get; set; }
        internal byte CancellationReason => deadline.CancellationReason;
        internal bool NeedsCancellation
        {
            get => Volatile.Read(ref _needsCancellation);
            set => Volatile.Write(ref _needsCancellation, value);
        }

        internal bool TryFinish() => Interlocked.Exchange(ref _finished, 1) == 0;

        internal void OnReclaimed(Exception error) => _ = BackgroundLoop.Run(CancelReclaimedCall);

        Task CancelReclaimedCall()
        {
            // Reclamation holds the budget lock. Do routing and cancellation on a separate worker.
            owner.OverflowResponse(correlationId, this, streamEnd: false);
            return Task.CompletedTask;
        }

        internal void AttachSessionRegistration(CancellationTokenRegistration registration)
        {
            lock (_gate)
            {
                if (_detached)
                {
                    _ = registration.Unregister();
                }
                else
                {
                    _sessionRegistration = registration;
                }
            }
        }

        internal void ReleaseSessionRegistration()
        {
            Channel.SetReclaimHandler(null);

            lock (_gate)
            {
                _detached = true;
                _ = _sessionRegistration.Unregister();
                _sessionRegistration = default;
            }
        }

        internal bool WriteAttempted { get; private set; }
        internal void MarkWriteAttempted() => WriteAttempted = true;
        internal void ClearWriteAttempt() => WriteAttempted = false;

        internal bool WasSent => Volatile.Read(ref _sent);
        internal void MarkSent() => Volatile.Write(ref _sent, true);

        internal SubscriptionChannel<RpcResponseFrame> Channel { get; } = channel;
        internal TaskCompletionSource<RpcCancellationOutcome> Cancellation { get; } = cancellation;
        internal bool IsTerminal
        {
            get
            {
                lock (_gate)
                {
                    return _terminal;
                }
            }
        }

        internal void MarkTerminal()
        {
            lock (_gate)
            {
                _terminal = true;
            }
        }

        internal bool TryAcceptSequence(ulong sequence)
        {
            lock (_gate)
            {
                if (sequence != _nextSequence)
                {
                    return false;
                }

                _nextSequence++;
                return true;
            }
        }
    }

    sealed class PendingCancellation(TaskCompletionSource<RpcCancellationOutcome> result)
    {
        internal TaskCompletionSource<RpcCancellationOutcome> Result { get; } = result;
    }
}
