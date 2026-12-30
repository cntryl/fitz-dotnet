using System.Diagnostics;
using System.Threading.Channels;
using Cntryl.Fitz.Observability;
using Cntryl.Fitz.Protocol;
using Cntryl.Fitz.Runtime;

namespace Cntryl.Fitz.Connection;

/// <summary>
/// Routes correlated responses to the requests waiting on them and notification frames to the
/// handlers registered for their message type.
/// </summary>
/// <remarks>
/// Every request carries a non-zero correlation identifier that the broker echoes on its
/// response, so any number of requests of the same message type may be in flight at once.
/// Notifications are copied out of the transport buffer once and fanned out on a dedicated
/// pump, so a slow handler never stalls the receive loop.
/// </remarks>
sealed class Multiplexer : IDisposable
{
    /// <summary>Canceled-request identifiers retained before the session is reset instead.</summary>
    internal const int DefaultMaxCorrelationTombstones = 1024;

    /// <summary>Notification frames queued for the dispatch pump before delivery fails.</summary>
    internal const int NotificationQueueCapacity = 1024;

    // Set by the pump around each handler call, so decoders can read it without a signature change.
    [ThreadStatic]
    static ActivityContext CurrentDelivery;

    /// <summary>The sender's trace context of the notification being handled on this thread.</summary>
    internal static ActivityContext DeliveryTraceContext => CurrentDelivery;

    readonly Lock _gate = new();
    readonly Dictionary<ulong, PendingRequest> _correlated = [];
    // A canceled or timed-out request's identifier is remembered until its late response
    // arrives, so that response is recognised and dropped rather than treated as a protocol error.
    // It keeps its slot for as long, because the broker still counts the request.
    readonly Dictionary<ulong, HeldSlot> _correlationTombstones = [];
    readonly Dictionary<RpcSlot, HeldSlot> _rpcSlots = [];
    readonly int _maxCorrelationTombstones;
    readonly Dictionary<ushort, Dictionary<long, Action<ReadOnlyMemory<byte>, NotificationSession>>> _notificationHandlers = [];
    // Registration is rare and dispatch is per frame, so the fan-out array is rebuilt on
    // registration changes rather than on every notification.
    readonly Dictionary<ushort, Action<ReadOnlyMemory<byte>, NotificationSession>[]> _notificationHandlerSnapshots = [];
    // Types whose handlers run on the receive loop instead of the notification queue. Guarded by _gate.
    readonly HashSet<ushort> _receiveTypes = [];
    readonly Action<Exception, NotificationSession> _onDispatchError;
    readonly Action<Exception> _onSessionReset;
    readonly Action<Exception, ITransport> _onAbandonedSendFailed;
    readonly Channel<NotificationDispatch> _notificationQueue;
    readonly BufferBudget? _receiveBudget;
    readonly Task _notificationPump;
    readonly TimeProvider _time;
    readonly RequestMetrics? _metrics;
    NotificationSession? _notificationSession;
    long _nextHandlerId;
    NotificationRestore? _notificationRestore;
    bool _disposed;

    /// <summary>Creates a multiplexer.</summary>
    /// <param name="onDispatchError">
    /// Receives a notification handler's failure, or a delivery failure. Must not throw.
    /// </param>
    /// <param name="onSessionReset">
    /// Invoked when the multiplexer abandons the session, so the owner can reconnect. Must not throw.
    /// </param>
    /// <param name="maxCorrelationTombstones">Maximum canceled request identifiers retained before resetting the session.</param>
    /// <param name="timeProvider">The clock that times out requests; the system clock by default.</param>
    /// <param name="metrics">Receives subscription notification counts when configured.</param>
    /// <param name="onAbandonedSendFailed">
    /// Receives the transport failure of a send whose request has already ended, so no caller is
    /// left to report it. Must not throw.
    /// </param>
    /// <param name="receiveBudget">The connection-wide receive buffer allowance.</param>
    public Multiplexer(
        Action<Exception, NotificationSession>? onDispatchError = null,
        Action<Exception>? onSessionReset = null,
        int maxCorrelationTombstones = DefaultMaxCorrelationTombstones,
        TimeProvider? timeProvider = null,
        RequestMetrics? metrics = null,
        Action<Exception, ITransport>? onAbandonedSendFailed = null,
        BufferBudget? receiveBudget = null
    )
    {
        _time = timeProvider ?? TimeProvider.System;
        _metrics = metrics;
        _receiveBudget = receiveBudget;
        ArgumentOutOfRangeException.ThrowIfNegative(maxCorrelationTombstones);
        _maxCorrelationTombstones = maxCorrelationTombstones;
        _onDispatchError = onDispatchError ?? (static (_, _) => { });
        _onSessionReset = onSessionReset ?? (static _ => { });
        _onAbandonedSendFailed = onAbandonedSendFailed ?? (static (_, _) => { });
        // Writers use TryWrite, so a full queue fails delivery instead of blocking the receive loop.
        _notificationQueue = Channel.CreateBounded<NotificationDispatch>(new BoundedChannelOptions(NotificationQueueCapacity)
        {
            // Session reset also drains old frames while the dispatch pump is running.
            SingleReader = false,
            SingleWriter = false,
        });
        _notificationPump = BackgroundLoop.Run(PumpNotificationsAsync);
    }

    /// <summary>Marks the session authenticated, so requests and frames are accepted.</summary>
    /// <param name="session">The authenticated receive loop and connection lifetime.</param>
    public void SetConnected(NotificationSession? session = null)
    {
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            _notificationSession?.Retire();
            _notificationSession = session ?? new NotificationSession(default, default);
        }
    }

    /// <summary>
    /// Buffers notifications until reconnect listeners have atomically installed their new-session state.
    /// </summary>
    internal void BeginNotificationRestore()
    {
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            AbortRestoreUnsafe();
            _notificationRestore = new NotificationRestore();
        }
    }

    /// <summary>
    /// Publishes notifications received while reconnect listeners were restoring new-session state.
    /// </summary>
    /// <param name="expectedSession">The session whose restore is being committed.</param>
    /// <exception cref="SubscriptionBackpressureException">
    /// The bounded notification queue overflowed during restore, so notifications were lost.
    /// </exception>
    internal void CompleteNotificationRestore(NotificationSession? expectedSession = null)
    {
        Exception? failure;
        lock (_gate)
        {
            if (expectedSession is not null &&
                (!ReferenceEquals(_notificationSession, expectedSession) || !expectedSession.IsCurrent))
            {
                throw new ConnectionException("The notification session ended before it could be committed.");
            }

            if (_notificationRestore is not { } restore)
            {
                return;
            }

            failure = restore.Failure;
            _notificationRestore = null;
            restore.Completion.SetResult(failure is null);
        }

        if (failure is not null)
        {
            throw failure;
        }
    }

    /// <summary>Discards notifications owned by an unsuccessful reconnect attempt.</summary>
    internal void AbortNotificationRestore()
    {
        lock (_gate)
        {
            AbortRestoreUnsafe();
        }
    }

    /// <summary>Marks the session lost and fails every pending request.</summary>
    public void SetDisconnected()
    {
        EndedSession ended;
        lock (_gate)
        {
            ended = ResetSessionUnsafe();
        }

        Retire(ended, new ConnectionException("Connection closed or reset"));
    }

    /// <summary>Registers a handler for one notification message type.</summary>
    /// <param name="messageType">Notification message type to receive.</param>
    /// <param name="handler">
    /// Receives each payload. The memory is a copy owned by the handler, so it may be retained.
    /// </param>
    /// <returns>A registration that stops delivery when disposed.</returns>
    public IDisposable RegisterNotificationHandler(ushort messageType, Action<ReadOnlyMemory<byte>> handler)
    {
        ArgumentNullException.ThrowIfNull(handler);
        return RegisterSessionNotificationHandler(messageType, (payload, _) => handler(payload));
    }

    /// <summary>
    /// Registers a handler that runs on the receive loop, before the next frame is read. It sees every
    /// frame that arrived before the connection closed, and holds up all other frames while it runs.
    /// </summary>
    /// <param name="messageType">Message type to receive.</param>
    /// <param name="handler">Receives each payload. It must not block, nor keep the memory, which is not a copy.</param>
    /// <returns>A registration that stops delivery when disposed.</returns>
    internal IDisposable RegisterReceiveHandler(ushort messageType, Action<ReadOnlyMemory<byte>> handler)
    {
        lock (_gate)
        {
            _receiveTypes.Add(messageType);
        }

        return RegisterNotificationHandler(messageType, handler);
    }

    internal IDisposable RegisterSessionNotificationHandler(ushort messageType, Action<ReadOnlyMemory<byte>, NotificationSession> handler)
    {
        ArgumentNullException.ThrowIfNull(handler);

        long handlerId;
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            handlerId = ++_nextHandlerId;

            if (!_notificationHandlers.TryGetValue(messageType, out var registrations))
            {
                registrations = [];
                _notificationHandlers[messageType] = registrations;
            }


            registrations[handlerId] = handler;
            RebuildHandlerSnapshotUnsafe(messageType, registrations);
        }

        return new NotificationRegistration(this, messageType, handlerId);
    }

    /// <summary>Completes the request waiting on a correlated response frame.</summary>
    /// <param name="correlationId">Identifier echoed from the request header.</param>
    /// <param name="payload">Response payload; copied before the request observes it.</param>
    /// <param name="responseFinal">
    /// Whether this is the terminal frame for the identifier. Earlier frames are consumed
    /// without completing the request.
    /// </param>
    /// <param name="ct">The receive loop's lifetime, which identifies the source of the frame.</param>
    /// <exception cref="ProtocolException">
    /// No request is waiting on the identifier and it was never canceled locally, so the broker
    /// answered something this session did not ask.
    /// </exception>
    public void DispatchCorrelated(ulong correlationId, ReadOnlyMemory<byte> payload, bool responseFinal = true, CancellationToken ct = default)
    {
        PendingRequest? pending;
        RequestGate.Releaser slot;
        RequestSettlement? settlement;
        NotificationSession owningSession;
        lock (_gate)
        {
            if (ct.IsCancellationRequested)
            {
                return;
            }

            if (_notificationSession is not { } session)
            {
                throw new ProtocolException($"Unexpected response correlation {correlationId}.");
            }

            if (session.ReceiveLoop != ct || !session.IsCurrent)
            {
                return;
            }

            owningSession = session;

            if (!_correlated.TryGetValue(correlationId, out pending))
            {
                if (!_correlationTombstones.TryGetValue(correlationId, out var held))
                {
                    throw new ProtocolException($"Unexpected response correlation {correlationId}.");
                }

                if (!responseFinal)
                {
                    return;
                }

                _correlationTombstones.Remove(correlationId);
                slot = held.Slot;
                settlement = held.Settlement;
            }
            else if (!responseFinal)
            {
                // Wire 3 deferred response: the broker accepted the request and owes a final
                // frame on this correlation, so the response timeout no longer applies.
                pending.Acknowledge();
                return;
            }
            else
            {
                _correlated.Remove(correlationId);
                slot = pending.Slot;
                settlement = pending.Settlement;
            }
        }

        slot.Dispose();
        settlement?.End(payload);

        if (pending is null)
        {
            _metrics?.AdmissionChanged();
        }
        else
        {
            BufferBudget.Credit credit = default;

            if (_receiveBudget is not null && !_receiveBudget.TryTake(BufferBudget.FrameCharge(payload.Length), true, out credit))
            {
                var error = new ConnectionException("The Fitz receive budget could not retain a correlated reply.");
                pending.FailConnection(error);
                _onDispatchError(error, owningSession);
                return;
            }


            try
            {
                if (pending.CompleteResponse(new BufferedReply(payload.IsEmpty ? [] : payload.ToArray(), credit)))
                    credit = default;
            }
            finally
            {
                credit.Dispose();
            }
        }
    }

    /// <summary>
    /// Keeps the slot of an RPC call or cancellation until the broker answers it or the session ends.
    /// </summary>
    /// <param name="rpc">What the slot is held for.</param>
    /// <param name="slot">The slot, which this call takes over even when it throws.</param>
    /// <param name="session">The session the frame will be sent on.</param>
    /// <exception cref="ConnectionException">The session has ended; nothing was sent.</exception>
    internal void HoldRpcSlot(RpcSlot rpc, RequestGate.Releaser slot, CancellationToken session)
    {
        // A call may run for as long as its caller lets it, but a cancellation is answered at once.
        var held = new HeldSlot(slot, _time.GetTimestamp(), rpc.IsCancellation ? TimeSpan.Zero : TimeSpan.MaxValue);
        lock (_gate)
        {
            if (_notificationSession is { IsCurrent: true } current && current.Closed == session && _rpcSlots.TryAdd(rpc, held))
            {
                return;
            }
        }

        slot.Dispose();
        throw ConnectionException.BeforeSend("Connection closed or reset");
    }

    /// <summary>Gives back the slot of an RPC frame the broker will not answer, if it is still held.</summary>
    /// <param name="rpc">What the slot was held for.</param>
    internal void ReleaseRpcSlot(RpcSlot rpc)
    {
        HeldSlot held;
        lock (_gate)
        {
            if (!_rpcSlots.Remove(rpc, out held))
                return;
        }

        held.Slot.Dispose();
        _metrics?.AdmissionChanged();
    }

    /// <summary>
    /// Finds the current session if the broker still owes it an answer to something its caller has
    /// given up on, long after that answer was due.
    /// </summary>
    /// <param name="timeout">How long the broker may take, besides any time it holds the request on purpose.</param>
    /// <returns>The token of that session, or <see langword="null"/>.</returns>
    internal CancellationToken? FindOverdueSession(TimeSpan timeout)
    {
        lock (_gate)
        {
            return _notificationSession is { IsCurrent: true } session &&
                (_correlationTombstones.Values.Any(IsOverdue) || _rpcSlots.Values.Any(IsOverdue))
                ? session.Closed
                : null;
        }

        bool IsOverdue(HeldSlot held) => _time.GetElapsedTime(held.Since) - held.BrokerHold >= timeout;
    }

    void ReleaseAnsweredRpcSlots(ushort messageType, ReadOnlySpan<byte> payload)
    {
        if (RpcSlot.EndsCall(messageType, payload, out var call))
        {
            ReleaseRpcSlot(new RpcSlot(call, IsCancellation: false));
        }
        else if (RpcSlot.EndsCancellation(messageType, payload, out call, out var endsCall))
        {
            ReleaseRpcSlot(new RpcSlot(call, IsCancellation: true));

            if (endsCall)
                ReleaseRpcSlot(new RpcSlot(call, IsCancellation: false));
        }
    }

    /// <summary>Queues a notification frame for every handler registered for its message type.</summary>
    /// <param name="messageType">Notification message type.</param>
    /// <param name="payload">Frame payload; copied once before queuing.</param>
    /// <param name="ct">The receive loop's lifetime, which identifies the source of the frame.</param>
    public void DispatchNotification(ushort messageType, ReadOnlyMemory<byte> payload, CancellationToken ct = default) =>
        DispatchNotification(messageType, payload, default, ct);

    /// <summary>Queues a notification frame together with the trace context it carried.</summary>
    /// <param name="messageType">Notification message type.</param>
    /// <param name="payload">Frame payload; copied once before queuing.</param>
    /// <param name="traceContext">The sender's trace context, when the frame carried one.</param>
    /// <param name="ct">The receive loop's lifetime, which identifies the source of the frame.</param>
    internal void DispatchNotification(ushort messageType, ReadOnlyMemory<byte> payload, ActivityContext traceContext, CancellationToken ct)
    {
        ReleaseAnsweredRpcSlots(messageType, payload.Span);
        _metrics?.NotificationReceived(messageType);
        var dropReason = EnqueueNotification(messageType, payload, traceContext, ct);

        if (dropReason is not null)
            _metrics?.NotificationDropped(messageType, dropReason);
    }

    string? EnqueueNotification(ushort messageType, ReadOnlyMemory<byte> payload, ActivityContext traceContext, CancellationToken ct)
    {
        NotificationSession session;
        Action<ReadOnlyMemory<byte>, NotificationSession>[]? handlers;
        bool onReceive;
        NotificationRestore? restore;
        lock (_gate)
        {
            if (_notificationSession is not { } current || current.ReceiveLoop != ct || !current.IsCurrent)
                return "session_ended";

            if (!_notificationHandlerSnapshots.TryGetValue(messageType, out handlers))
                return "no_handler";

            session = current;
            onReceive = _receiveTypes.Contains(messageType);
            restore = _notificationRestore;

            // Record an overflow before a concurrent commit can publish the buffered prefix.
            if (!onReceive && restore is { IsFull: true })
                return restore.Overflow();
        }

        if (onReceive)
        {
            foreach (var handler in handlers)
                Deliver(handler, messageType, payload, session, traceContext);

            return null;
        }

        // The receive loop owns the frame until this method returns. Copy it without
        // making request admission and correlated responses wait for the payload.
        BufferBudget.Credit credit = default;
        var control = messageType is MessageTypes.RpcLifecycle or MessageTypes.RpcCancel;
        var bytes = BufferBudget.FrameCharge(payload.Length) + 2L * (traceContext.TraceState?.Length ?? 0);
        var admitted = _receiveBudget is null || _receiveBudget.TryTake(bytes, control, out credit);

        try
        {
            var owned = admitted ? payload.IsEmpty ? [] : payload.ToArray() : null;
            lock (_gate)
            {
                if (!session.IsCurrent)
                    return "session_ended";

                if (restore is not null && restore != _notificationRestore && !restore.Completion.Task.Result)
                    return "restore_failed";

                if (owned is not null && TryEnqueueUnsafe(messageType, handlers, owned, traceContext, session, credit, out var dropReason))
                {
                    if (dropReason is null)
                        credit = default;

                    return dropReason;
                }

                if (!admitted && _notificationRestore is { } restoring)
                    return restoring.Overflow();
            }
        }
        finally
        {
            credit.Dispose();
        }


        _onDispatchError(new SubscriptionBackpressureException(
            "The multiplexer notification dispatch queue or byte budget is full."), session);
        return "dispatch_overflow";
    }

    // False when the queue is full outside a restore, which the caller reports outside the lock.
    bool TryEnqueueUnsafe(
        ushort messageType,
        Action<ReadOnlyMemory<byte>, NotificationSession>[] handlers,
        byte[] payload,
        ActivityContext traceContext,
        NotificationSession session,
        BufferBudget.Credit credit,
        out string? dropReason
    )
    {
        dropReason = null;
        var restore = _notificationRestore;

        // Stage restore notifications in the same FIFO that delivers ordinary frames. The
        // pump waits for the attempt's outcome, so a failed restore publishes no prefix.
        if (restore is null || !restore.IsFull)
        {
            var dispatch = new NotificationDispatch(messageType, handlers, payload, session, restore, traceContext, credit);

            if (_notificationQueue.Writer.TryWrite(dispatch))
            {
                if (restore is not null)
                    restore.Count++;

                return true;
            }
        }

        if (restore is null)
            return false;

        dropReason = restore.Overflow();
        return true;
    }

    /// <summary>Sends a correlated request frame and awaits its response.</summary>
    /// <param name="messageType">Request message type, used in diagnostics.</param>
    /// <param name="frameData">The encoded frame, already carrying <paramref name="correlationId"/>.</param>
    /// <param name="send">
    /// Writes the frame. An <see cref="OperationCanceledException"/> means that nothing was written.
    /// </param>
    /// <param name="timeout">
    /// Deadline for the first response frame, or <see cref="Timeout.InfiniteTimeSpan"/>. Once a
    /// non-final frame arrives, only <paramref name="ct"/> and connection loss end the wait.
    /// </param>
    /// <param name="correlationId">Non-zero identifier the broker echoes on the response.</param>
    /// <param name="expectedSession">The transport session on which this request will be sent.</param>
    /// <param name="ct">Cancellation token for the request.</param>
    /// <returns>The response payload.</returns>
    public Task<byte[]> RequestAsync(
        ushort messageType,
        byte[] frameData,
        Func<ReadOnlyMemory<byte>, CancellationToken, Task> send,
        TimeSpan timeout,
        ulong correlationId,
        CancellationToken? expectedSession = null,
        CancellationToken ct = default
    )
    {
        ArgumentNullException.ThrowIfNull(send);
        var deadline = new RequestDeadline(timeout, TimeSpan.Zero, TimeSpan.Zero, ct);
        return RequestCoreAsync(
            new PendingRequest(this, messageType, correlationId, deadline, null, default, null, null, ct), frameData, send, deadline, expectedSession, default, ct);
    }

    /// <summary>Sends a correlated request frame on a transport and awaits its response.</summary>
    /// <param name="messageType">Request message type, used in diagnostics.</param>
    /// <param name="frameData">The encoded frame, already carrying <paramref name="correlationId"/>.</param>
    /// <param name="transport">Carries the frame.</param>
    /// <param name="slot">
    /// The request's in-flight slot, which this call takes over. It is given back once the broker
    /// has answered or cannot answer any more, which may be after the returned task has completed.
    /// </param>
    /// <param name="deadline">
    /// Limits the wait to send and the wait for the first response frame. It never stops a write
    /// that has started.
    /// </param>
    /// <param name="correlationId">Non-zero identifier the broker echoes on the response.</param>
    /// <param name="onWriteStarted">Runs when the frame starts to write, on any thread. Must not throw.</param>
    /// <param name="settlement">An optional observer of final wire settlement.</param>
    /// <param name="session">The session that owns <paramref name="transport"/>.</param>
    /// <param name="frameCredit">The allowance held until the transport settles the frame.</param>
    /// <param name="ct">Cancellation token for the request.</param>
    /// <returns>The response payload.</returns>
    internal Task<byte[]> RequestAsync(
        ushort messageType,
        byte[] frameData,
        ITransport transport,
        RequestGate.Releaser slot,
        RequestDeadline deadline,
        ulong correlationId,
        Action? onWriteStarted,
        RequestSettlement? settlement,
        BufferBudget.Credit frameCredit,
        CancellationToken session,
        CancellationToken ct
    ) =>
        RequestCoreAsync(
            new PendingRequest(this, messageType, correlationId, deadline, transport, slot, onWriteStarted, settlement, ct), frameData, null, deadline, session, frameCredit, ct);

    async Task<byte[]> RequestCoreAsync(
        PendingRequest request,
        byte[] frameData,
        Func<ReadOnlyMemory<byte>, CancellationToken, Task>? send,
        RequestDeadline deadline,
        CancellationToken? expectedSession,
        BufferBudget.Credit frameCredit,
        CancellationToken ct
    )
    {
        var response = request.Response;

        try
        {
            Register(request, expectedSession);
        }
        catch
        {
            request.Slot.Dispose();
            frameCredit.Dispose();
            throw;
        }


        using var timer = StartTimer(deadline, ct);
        request.Timer = timer;
        using var cancellationRegistration = ct.CanBeCanceled
            ? ct.Register(static state => ((PendingRequest)state!).End(), request)
            : default;
        using var timeoutRegistration = timer?.Token.Register(static state => ((PendingRequest)state!).Expire(evenIfAcknowledged: false), request) ?? default;

        // The request ends without waiting for its send, because a caller that gives up must not
        // wait for a stalled write that others still need to finish.
        _ = SendAsync(request, frameData, send, frameCredit, expectedSession ?? CancellationToken.None, timer?.Token ?? ct);
        var reply = await response.ConfigureAwait(false);
        reply.Credit.Dispose();
        return reply.Payload;
    }

    CancellationTokenSource? StartTimer(RequestDeadline deadline, CancellationToken ct)
    {
        if (deadline.Timeout == Timeout.InfiniteTimeSpan || deadline.Caller != ct)
            return null;

        var remaining = deadline.Timeout - deadline.Waited;
        return new CancellationTokenSource(remaining > TimeSpan.Zero ? remaining : TimeSpan.Zero, _time);
    }

    void Register(PendingRequest request, CancellationToken? expectedSession)
    {
        var correlationId = request.CorrelationId;
        ArgumentOutOfRangeException.ThrowIfZero(correlationId);
        lock (_gate)
        {
            if (_disposed || _notificationSession is not { IsCurrent: true } session ||
                (expectedSession is { } expected && session.Closed != expected))
            {
                throw ConnectionException.BeforeSend("Connection closed or reset");
            }

            if (_correlationTombstones.ContainsKey(correlationId) || !_correlated.TryAdd(correlationId, request))
            {
                throw new ProtocolException(
                    $"Correlation identifier {correlationId} is already in flight on this connection.");
            }

            request.Settlement?.Attach();
        }
    }

    static async Task SendAsync(
        PendingRequest request,
        byte[] frameData,
        Func<ReadOnlyMemory<byte>, CancellationToken, Task>? send,
        BufferBudget.Credit frameCredit,
        CancellationToken session,
        CancellationToken admission
    )
    {
        using var credit = frameCredit;

        try
        {
            admission.ThrowIfCancellationRequested();
            await request.WriteAsync(frameData, send, session, admission).ConfigureAwait(false);
            request.CompleteSend();
        }
        catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
        {
            request.FailSend(error);
        }
    }

    /// <summary>Fails every pending request and releases dispatch resources.</summary>
    public void Dispose()
    {
        SetDisconnected();
        _notificationQueue.Writer.TryComplete();

        lock (_gate)
        {
            _disposed = true;
            _notificationHandlers.Clear();
            _notificationHandlerSnapshots.Clear();
        }
    }

    internal async Task CompleteNotificationDispatchAsync(TimeSpan timeout, CancellationToken ct)
    {
        _notificationQueue.Writer.TryComplete();
        await _notificationPump.WaitAsync(timeout, _time, ct).ConfigureAwait(false);
    }

    async Task PumpNotificationsAsync()
    {
        await foreach (var notification in _notificationQueue.Reader.ReadAllAsync().ConfigureAwait(false))
        {
            using var credit = notification.Credit;

            if (notification.Restore is { } restore && !await restore.Completion.Task.ConfigureAwait(false))
            {
                _metrics?.NotificationDropped(notification.MessageType, "restore_failed");
                continue;
            }


            foreach (var handler in notification.Handlers)
            {
                if (!notification.Session.IsCurrent)
                {
                    _metrics?.NotificationDropped(notification.MessageType, "session_ended");
                    break;
                }

                Deliver(handler, notification.MessageType, notification.Payload, notification.Session, notification.TraceContext);
            }
        }
    }

    void Deliver(
        Action<ReadOnlyMemory<byte>, NotificationSession> handler,
        ushort messageType,
        ReadOnlyMemory<byte> payload,
        NotificationSession session,
        ActivityContext traceContext
    )
    {
        try
        {
            CurrentDelivery = traceContext;
            handler(payload, session);
        }
        catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
        {
            // Isolation boundary: one failing subscriber must not stop delivery to the
            // others, nor end delivery of every later frame.
            _metrics?.NotificationDropped(messageType, "handler_error");
            _onDispatchError(error, session);
        }
        finally
        {
            CurrentDelivery = default;
        }
    }

    // Called when the caller gives up and again when the send ends. Only both together decide
    // whether the broker may still answer.
    void ForgetRequest(PendingRequest request)
    {
        EndedSession? ended = null;
        lock (_gate)
        {
            // Only drop the entry if it is still this request's: a late duplicate response must
            // not evict a newer request that reused the identifier.
            if (!request.HasEnded || !_correlated.TryGetValue(request.CorrelationId, out var registered) || !ReferenceEquals(registered, request))
            {
                return;
            }

            _correlated.Remove(request.CorrelationId);

            if (request.WasSent || request.RetainSettlement)
            {
                if (_correlationTombstones.Count < _maxCorrelationTombstones)
                {
                    _correlationTombstones.Add(
                        request.CorrelationId, new HeldSlot(request.Slot, _time.GetTimestamp(), request.BrokerHold, request.Settlement));
                    return;
                }

                // Evicting an arbitrary identifier could turn a valid late reply into an unknown
                // response, so reset the session rather than keep unbounded cancellation history.
                ended = ResetSessionUnsafe();
            }
        }

        request.Slot.Dispose();
        request.Settlement?.End(null);
        _metrics?.AdmissionChanged();

        if (ended is null)
            return;

        var failure = new ConnectionException("The canceled-request correlation history is full; the connection was reset.");
        Retire(ended, failure);
        _onSessionReset(failure);
    }

    EndedSession ResetSessionUnsafe()
    {
        _notificationSession?.Retire();
        _notificationSession = null;
        AbortRestoreUnsafe();

        Dictionary<ushort, int>? dropped = null;

        while (_notificationQueue.Reader.TryRead(out var frame))
        {
            frame.Credit.Dispose();

            if (_metrics is not null)
            {
                dropped ??= [];
                dropped[frame.MessageType] = dropped.GetValueOrDefault(frame.MessageType) + 1;
            }
        }

        var ended = new EndedSession(
            [.. _correlated.Values],
            [
                .. _correlated.Values.Select(static request => request.Slot),
                .. _correlationTombstones.Values.Select(static held => held.Slot),
                .. _rpcSlots.Values.Select(static held => held.Slot),
            ],
            dropped,
            [.. _correlationTombstones.Values.Select(static item => item.Settlement).OfType<RequestSettlement>()]);
        _correlated.Clear();
        _correlationTombstones.Clear();
        _rpcSlots.Clear();
        return ended;
    }

    void Retire(EndedSession ended, ConnectionException failure)
    {
        foreach (var slot in ended.Slots)
            slot.Dispose();

        foreach (var request in ended.Requests)
        {
            request.Settlement?.End(null);
            request.FailConnection(failure);
        }

        foreach (var settlement in ended.Settlements)
        {
            settlement.End(null);
        }

        if (_metrics is null)
            return;

        if (ended.DroppedNotifications is { } dropped)
        {
            foreach (var (messageType, count) in dropped)
                _metrics.NotificationDropped(messageType, "session_ended", count);
        }

        if (ended.Slots.Count > 0)
            _metrics.AdmissionChanged();
    }

    void AbortRestoreUnsafe()
    {
        _notificationRestore?.Completion.SetResult(false);
        _notificationRestore = null;
    }

    void RebuildHandlerSnapshotUnsafe(ushort messageType, Dictionary<long, Action<ReadOnlyMemory<byte>, NotificationSession>> registrations)
    {
        if (registrations.Count == 0)
        {
            _notificationHandlers.Remove(messageType);
            _notificationHandlerSnapshots.Remove(messageType);
            return;
        }

        _notificationHandlerSnapshots[messageType] = [.. registrations.Values];
    }

    void RemoveNotificationHandler(ushort messageType, long handlerId)
    {
        lock (_gate)
        {
            if (_notificationHandlers.TryGetValue(messageType, out var handlers) && handlers.Remove(handlerId))
            {
                RebuildHandlerSnapshotUnsafe(messageType, handlers);
            }
        }
    }

    sealed class PendingRequest : IWriteObserver
    {
        enum CompletionKind
        {
            Active,
            Response,
            Canceled,
            TimedOut,
            SendFailed,
            ConnectionFailed,
        }

        enum SendPhase
        {
            Waiting,
            Writing,
            Sent,
            Failed,
        }

        readonly Lock _stateGate = new();
        readonly Multiplexer _owner;
        readonly ushort _messageType;
        readonly ITransport? _transport;
        readonly Action? _onWriteStarted;
        bool _uncertainWrite;
        readonly CancellationToken _cancellationToken;
        readonly CancellationToken _caller;
        readonly TimeSpan _timeout;
        TaskCompletionSource<BufferedReply>? _promise = new(TaskCreationOptions.RunContinuationsAsynchronously);
        CompletionKind _completionKind;
        SendPhase _sendPhase;
        bool _acknowledged;

        internal PendingRequest(
            Multiplexer owner,
            ushort messageType,
            ulong correlationId,
            RequestDeadline deadline,
            ITransport? transport,
            RequestGate.Releaser slot,
            Action? onWriteStarted,
            RequestSettlement? settlement,
            CancellationToken ct
        )
        {
            _owner = owner;
            _messageType = messageType;
            CorrelationId = correlationId;
            _timeout = deadline.Timeout;
            _caller = deadline.Caller;
            BrokerHold = deadline.BrokerHold;
            _transport = transport;
            Slot = slot;
            _onWriteStarted = onWriteStarted;
            Settlement = settlement;
            _cancellationToken = ct;
        }

        internal RequestSettlement? Settlement { get; }

        internal bool RetainSettlement => Settlement is not null && Volatile.Read(ref _uncertainWrite);

        internal ulong CorrelationId { get; }

        internal TimeSpan BrokerHold { get; }

        /// <summary>Ends at the request's own deadline. It also ends the wait to send when the caller gives up.</summary>
        internal CancellationTokenSource? Timer { get; set; }

        /// <summary>Given back by whoever removes the request, or its remembered identifier, from the session.</summary>
        internal RequestGate.Releaser Slot { get; }

        internal Task<BufferedReply> Response => _promise!.Task;

        TaskCompletionSource<BufferedReply> TakePromise() => Interlocked.Exchange(ref _promise, null)!;

        /// <summary>Whether neither the caller nor the send needs the request any more.</summary>
        internal bool HasEnded
        {
            get
            {
                lock (_stateGate)
                {
                    return _completionKind != CompletionKind.Active && _sendPhase is SendPhase.Sent or SendPhase.Failed;
                }
            }
        }

        // Asks the tokens, because the callback that reports the deadline can run after the send it stops.
        bool DeadlinePassed => !_caller.IsCancellationRequested &&
            (_cancellationToken.IsCancellationRequested || Timer is { IsCancellationRequested: true });

        /// <summary>
        /// The broker may still answer a request abandoned after it was sent, so its identifier
        /// must be remembered.
        /// </summary>
        internal bool WasSent
        {
            get
            {
                lock (_stateGate)
                {
                    return _sendPhase == SendPhase.Sent;
                }
            }
        }

        internal Task WriteAsync(
            byte[] frame,
            Func<ReadOnlyMemory<byte>, CancellationToken, Task>? send,
            CancellationToken session,
            CancellationToken admission
        )
        {
            if (_transport is ITrackedTransport tracked)
                return tracked.SendAsync(frame, this, session, admission);

            // Nothing else can say when its write starts, so assume that it starts now. The deadline
            // must not stop a started write, so only the request's own token goes along.
            ((IWriteObserver)this).WriteStarted();
            return send is null ? _transport!.SendAsync(frame, _cancellationToken) : send(frame, _cancellationToken);
        }

        void IWriteObserver.WriteStarted()
        {
            SetSendPhase(SendPhase.Writing);
            _onWriteStarted?.Invoke();

            // The write won a race with the deadline, which had left the request to the send.
            if (DeadlinePassed)
                TimeOut(sent: true);
        }

        internal void CompleteSend()
        {
            SetSendPhase(SendPhase.Sent);

            if (HasEnded)
                _owner.ForgetRequest(this);
        }

        /// <summary>Ends the request because its token has ended.</summary>
        internal void End()
        {
            if (_caller.IsCancellationRequested)
                Cancel();
            else
                Expire(evenIfAcknowledged: true);
        }

        void Cancel()
        {
            if (TryComplete(CompletionKind.Canceled))
            {
                _owner.ForgetRequest(this);
                TakePromise().TrySetCanceled(_cancellationToken);
            }

            Timer?.Cancel();
        }

        // A non-final frame arrived; the final one may legitimately take longer than the timeout.
        internal void Acknowledge()
        {
            lock (_stateGate)
            {
                _acknowledged = true;
            }
        }

        /// <summary>Ends the request because a deadline has passed.</summary>
        /// <param name="evenIfAcknowledged">Whether the deadline also covers a request the broker has acknowledged.</param>
        internal void Expire(bool evenIfAcknowledged)
        {
            lock (_stateGate)
            {
                if (_acknowledged && !evenIfAcknowledged)
                    return;

                // Only the send knows whether the frame can still be withdrawn, so it ends the request.
                if (_sendPhase == SendPhase.Waiting)
                    return;
            }

            TimeOut(sent: true);
        }

        void TimeOut(bool sent)
        {
            if (!TryComplete(CompletionKind.TimedOut))
                return;

            _owner.ForgetRequest(this);
            var message = $"Request timeout for message type {_messageType} after {_timeout.TotalMilliseconds}ms";
            TakePromise().TrySetException(sent ? new RequestTimeoutException(message) : RequestTimeoutException.BeforeSend(message));
        }

        internal bool CompleteResponse(BufferedReply reply) =>
            TryComplete(CompletionKind.Response) && TakePromise().TrySetResult(reply);

        internal void FailSend(Exception error)
        {
            var withdrawn = error is OperationCanceledException and not TransportSendCanceledException;

            lock (_stateGate)
            {
                _uncertainWrite = _sendPhase == SendPhase.Writing &&
                    (!withdrawn || _transport is not ITrackedTransport) &&
                    !FitzRequestOutcome.WasNotSent(error);
                _sendPhase = SendPhase.Failed;
            }

            if (withdrawn && DeadlinePassed)
                TimeOut(sent: false);

            var callerWaits = TryComplete(CompletionKind.SendFailed);
            _owner.ForgetRequest(this);

            if (callerWaits)
                TakePromise().TrySetException(error);
            else if (_transport is not null && !withdrawn)
                _owner._onAbandonedSendFailed(error, _transport);
        }

        internal void FailConnection(ConnectionException failure)
        {
            if (TryComplete(CompletionKind.ConnectionFailed))
            {
                TakePromise().TrySetException(failure);
            }
        }

        void SetSendPhase(SendPhase phase)
        {
            lock (_stateGate)
            {
                _sendPhase = phase;
            }
        }

        bool TryComplete(CompletionKind kind)
        {
            lock (_stateGate)
            {
                if (_completionKind != CompletionKind.Active)
                {
                    return false;
                }

                _completionKind = kind;
                return true;
            }
        }
    }

    /// <summary>
    /// One received notification frame and the handlers it fans out to. Queuing per frame rather
    /// than per handler keeps the pump queue's capacity a count of frames, so a burst to many
    /// subscribers does not consume capacity proportional to the subscriber count.
    /// </summary>
    readonly record struct NotificationDispatch(
        ushort MessageType, Action<ReadOnlyMemory<byte>, NotificationSession>[] Handlers, byte[] Payload, NotificationSession Session, NotificationRestore? Restore, ActivityContext TraceContext, BufferBudget.Credit Credit);

    readonly record struct BufferedReply(byte[] Payload, BufferBudget.Credit Credit);

    /// <summary>A slot that only an answer from the broker, or the end of the session, gives back.</summary>
    /// <param name="Slot">The slot.</param>
    /// <param name="Since">When the wait for that answer began.</param>
    /// <param name="BrokerHold">How long the broker may hold the request on purpose before it answers.</param>
    /// <param name="Settlement">An optional observer receiving the final response.</param>
    readonly record struct HeldSlot(RequestGate.Releaser Slot, long Since, TimeSpan BrokerHold, RequestSettlement? Settlement = null);

    /// <summary>What a session leaves behind, for release outside the lock.</summary>
    sealed record EndedSession(
        List<PendingRequest> Requests, List<RequestGate.Releaser> Slots, Dictionary<ushort, int>? DroppedNotifications, List<RequestSettlement> Settlements);

    sealed class NotificationRestore
    {
        internal TaskCompletionSource<bool> Completion { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal int Count { get; set; }
        internal SubscriptionBackpressureException? Failure { get; private set; }
        internal bool IsFull => Failure is not null || Count >= NotificationQueueCapacity;

        internal string Overflow()
        {
            Failure ??= new SubscriptionBackpressureException("The reconnect notification buffer is full.");
            return "restore_overflow";
        }
    }

    sealed class NotificationRegistration(Multiplexer owner, ushort messageType, long handlerId) : IDisposable
    {
        bool _disposed;

        public void Dispose()
        {
            if (!Interlocked.Exchange(ref _disposed, true))
            {
                owner.RemoveNotificationHandler(messageType, handlerId);
            }
        }
    }
}

// A notification can be decoding while the connection replaces its subscription ID map.
sealed class NotificationSession(CancellationToken receiveLoop, CancellationToken closed)
{
    bool _retired;

    internal CancellationToken ReceiveLoop { get; } = receiveLoop;
    internal CancellationToken Closed { get; } = closed;
    internal bool IsCurrent => !Volatile.Read(ref _retired) && !Closed.IsCancellationRequested && !ReceiveLoop.IsCancellationRequested;

    internal void Retire() => Volatile.Write(ref _retired, true);
}
