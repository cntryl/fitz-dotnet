using System.Buffers.Binary;
using System.Runtime.ExceptionServices;
using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Observability;

namespace Cntryl.Fitz.Runtime;

readonly record struct SubscriptionAck(ulong Id, bool TrackSequence = false, ulong? NextSequence = null);

delegate Task<SubscriptionAck> SubscribeSequencedWire(string pattern, SubscriptionSession session, CancellationToken ct);

/// <summary>Registers a pattern with the broker and returns its subscription identifier.</summary>
/// <param name="pattern">The route or pattern to subscribe.</param>
/// <param name="session">The session that owns this change, when connected to a broker.</param>
/// <param name="ct">Cancellation token for the request.</param>
/// <returns>The broker-assigned subscription identifier.</returns>
delegate Task<ulong> SubscribeWire(string pattern, SubscriptionSession session, CancellationToken ct);

/// <summary>Withdraws a broker subscription.</summary>
/// <param name="pattern">The route or pattern that was subscribed.</param>
/// <param name="subscriptionId">The identifier the broker assigned to it.</param>
/// <param name="session">The session that owns this change, when connected to a broker.</param>
/// <param name="ct">Cancellation token for the request.</param>
/// <returns>A task that completes once the broker accepts the unsubscribe.</returns>
delegate Task UnsubscribeWire(string pattern, ulong subscriptionId, SubscriptionSession session, CancellationToken ct);

/// <summary>The broker session a subscription change belongs to.</summary>
/// <param name="Connection">The connection, or <see langword="null"/> when requests use a plain delegate.</param>
/// <param name="Closed">Identifies the session, and is canceled when it ends.</param>
/// <param name="OnSending">Runs just before a request is written to <paramref name="Connection"/>.</param>
readonly record struct SubscriptionSession(FitzConnection? Connection, CancellationToken Closed, Action? OnSending = null)
{
    static readonly TimeSpan WithdrawalRetryDelay = TimeSpan.FromMilliseconds(250);

    /// <summary>Whether the caller can send requests on the session now.</summary>
    internal bool IsCurrent => Connection?.IsRequestSessionCurrent(Closed) ?? true;

    /// <summary>Whether the session has not ended, even if it cannot take the caller's requests yet.</summary>
    bool IsOpen => Connection?.IsSessionOpen(Closed) ?? true;

    internal ValueTask<ReadOnlyMemory<byte>> RequestAsync(
        Func<ushort, ReadOnlyMemory<byte>, CancellationToken, ValueTask<ReadOnlyMemory<byte>>> request,
        ushort messageType,
        ReadOnlyMemory<byte> payload,
        CancellationToken ct
    ) =>
        Connection is { } connection
            ? connection.RequestOnSessionAsync(messageType, payload, Closed, ct, OnSending)
            : request(messageType, payload, ct);

    /// <summary>
    /// Withdraws something the broker still holds and nobody uses any more. Ends the session if the
    /// broker does not confirm. A request that could not even be sent is tried again instead: the
    /// connection is only busy or still being restored, and everyone else who shares it still needs it.
    /// </summary>
    /// <param name="request">Sends the withdrawal on the session it receives.</param>
    /// <param name="budget">How long one attempt may take.</param>
    /// <param name="time">Clock for the budget and the time between attempts.</param>
    /// <param name="closing">Ends the attempts when the client closes.</param>
    /// <returns>A task that completes once nothing is left to withdraw.</returns>
    internal async Task WithdrawAsync(
        Func<SubscriptionSession, CancellationToken, Task> request,
        TimeSpan budget,
        TimeProvider time,
        CancellationToken closing
    )
    {
        while (IsOpen && !closing.IsCancellationRequested)
        {
            var sent = Connection is null;

            try
            {
                using var attempt = new CancellationTokenSource(budget, time);
                await request(this with { OnSending = () => sent = true }, attempt.Token).ConfigureAwait(false);
                return;
            }
            catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
            {
                if (sent)
                {
                    Connection?.InvalidateSubscriptionSession(error, Closed);
                    return;
                }
            }

            await Task.Delay(WithdrawalRetryDelay, time, closing).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
    }
}

/// <summary>Decodes one NOTIFY frame for a domain.</summary>
/// <typeparam name="TNotification">The domain's notification type.</typeparam>
/// <param name="payload">The NOTIFY payload.</param>
/// <returns>
/// The decoded notification, or <see langword="null"/> when the frame is malformed and must be dropped.
/// </returns>
/// <remarks>A decoder may also throw <see cref="FitzException"/> for a malformed frame.</remarks>
delegate DecodedNotification<TNotification>? NotificationDecoder<TNotification>(ReadOnlyMemory<byte> payload);

/// <summary>A decoded NOTIFY frame.</summary>
/// <typeparam name="TNotification">The domain's notification type.</typeparam>
/// <param name="SubscriptionId">The broker subscription the frame was delivered for.</param>
/// <param name="Route">The concrete route the notification describes.</param>
/// <param name="Value">The notification delivered to handlers.</param>
readonly record struct DecodedNotification<TNotification>(ulong SubscriptionId, string Route, TNotification Value);

/// <summary>Builds a domain's public subscription handle around a buffered notification stream.</summary>
/// <typeparam name="TNotification">The domain's notification type.</typeparam>
/// <typeparam name="TSubscription">The domain's subscription handle type.</typeparam>
delegate TSubscription BufferedSubscriptionFactory<TNotification, TSubscription>(
    string pattern,
    IAsyncEnumerable<TNotification> notifications,
    Func<CancellationToken, ValueTask> unsubscribe,
    Task completion,
    TimeProvider time
);

/// <summary>
/// The subscription bookkeeping every notification domain shares: one broker subscription per
/// pattern, any number of local handles on it, routing of NOTIFY frames to those handles,
/// restoration after reconnect, and ordered shutdown.
/// </summary>
/// <typeparam name="TNotification">The domain's notification type.</typeparam>
/// <remarks>
/// Domains own only what differs between them: pattern validation, the wire encoding of
/// SUBSCRIBE and UNSUBSCRIBE, and the NOTIFY decoder. Changes to a single pattern are ordered,
/// and the broker subscription is withdrawn only when the last local handle leaves. A failed
/// wire unsubscribe keeps the handle registered so the caller can retry. A handle that was
/// disposed or that faulted has no caller to retry: it always leaves, and the table settles the
/// broker subscription it leaves behind.
/// </remarks>
sealed class SubscriptionTable<TNotification> : IAsyncDisposable
{
    // Upper bound for patterns restored at once, before the request limit is applied.
    const int MaxConcurrentRestores = 16;

    // The token SubscriptionHandle passes when it was disposed but could not unsubscribe.
    static readonly CancellationToken Abandoned = new(canceled: true);

    static readonly TimeSpan WithdrawalBudget = TimeSpan.FromSeconds(5);

    readonly object _owner;
    readonly string _domain;
    readonly ushort _notifyMessageType;
    readonly Func<ushort, Action<ReadOnlyMemory<byte>>, IDisposable>? _registerNotificationHandler;
    readonly AsyncHandlerDispatch? _dispatchAsyncHandler;
    readonly TimeProvider _time;
    readonly SubscribeWire? _subscribe;
    readonly SubscribeSequencedWire? _subscribeSequenced;
    readonly UnsubscribeWire _unsubscribe;
    readonly NotificationDecoder<TNotification> _decode;
    readonly NotificationActivationBuffer<TNotification> _activationBuffer;
    readonly int _maxConcurrentChanges;
    readonly SemaphoreSlim _exclusiveGate = new(1, 1);
    readonly HashSet<Task<Exception?>> _changes = [];
    // Dropped subscriptions are withdrawn one at a time, so that ending many handles at once does
    // not flood the connection. Its queue holds at most the subscriptions the broker accepted.
    readonly RequestGate _withdrawGate = new(1, int.MaxValue);
    RequestGate _wireGate;
    CancellationToken? _configuredSession;
    TaskCompletionSource? _paused;
    (CancellationToken Session, Exception Error)? _deliveryFailure;
    readonly CancellationTokenSource _closing = new();
    readonly CancellationToken _closingToken;
    readonly Lock _gate = new();
    readonly Dictionary<string, PatternSubscription> _byPattern = [with(StringComparer.Ordinal)];
    readonly Dictionary<ulong, PatternSubscription> _byId = [];
    FitzConnection? _connection;
    IDisposable? _notificationRegistration;
    long _nextHandleId;
    bool _disposed;

    /// <summary>Creates the table.</summary>
    /// <param name="owner">The domain client, named in <see cref="ObjectDisposedException"/>.</param>
    /// <param name="domain">Domain name used in diagnostics and overflow errors.</param>
    /// <param name="notifyMessageType">The domain's NOTIFY message type.</param>
    /// <param name="registerNotificationHandler">Connection hook for NOTIFY frames, or <see langword="null"/> when subscriptions are unsupported.</param>
    /// <param name="dispatchAsyncHandler">Shared callback dispatcher, or <see langword="null"/> to run handlers inline.</param>
    /// <param name="bufferCapacity">Per-handle notification buffer size.</param>
    /// <param name="subscribe">Encodes SUBSCRIBE and returns the subscription identifier.</param>
    /// <param name="unsubscribe">Encodes UNSUBSCRIBE.</param>
    /// <param name="decode">Decodes NOTIFY frames.</param>
    /// <param name="timeProvider">The clock for overflow cleanup budgets; the system clock by default.</param>
    /// <param name="maxConcurrentChanges">Upper bound for distinct patterns changing concurrently.</param>
    /// <param name="subscribeSequenced">Subscribes and returns optional sequence information.</param>
    internal SubscriptionTable(
        object owner,
        string domain,
        ushort notifyMessageType,
        Func<ushort, Action<ReadOnlyMemory<byte>>, IDisposable>? registerNotificationHandler,
        AsyncHandlerDispatch? dispatchAsyncHandler,
        int bufferCapacity,
        SubscribeWire? subscribe,
        UnsubscribeWire unsubscribe,
        NotificationDecoder<TNotification> decode,
        TimeProvider? timeProvider = null,
        int maxConcurrentChanges = 1,
        SubscribeSequencedWire? subscribeSequenced = null
    )
    {
        _owner = owner;
        _time = timeProvider ?? TimeProvider.System;
        _domain = domain;
        _notifyMessageType = notifyMessageType;
        _registerNotificationHandler = registerNotificationHandler;
        _dispatchAsyncHandler = dispatchAsyncHandler;
        BufferCapacity = bufferCapacity;
        _subscribe = subscribe;
        _subscribeSequenced = subscribeSequenced;
        _unsubscribe = unsubscribe;
        _decode = decode;
        _maxConcurrentChanges = maxConcurrentChanges;
        _wireGate = new RequestGate(maxConcurrentChanges, ClientConfig.DefaultRequestQueueSize);
        _activationBuffer = new NotificationActivationBuffer<TNotification>(bufferCapacity, maxConcurrentChanges);
        _closingToken = _closing.Token;
    }

    /// <summary>Per-handle notification buffer size.</summary>
    internal int BufferCapacity { get; }

    /// <summary>
    /// Restores subscriptions when <paramref name="connection"/> reconnects and fails them when it
    /// cannot deliver notifications.
    /// </summary>
    /// <param name="connection">The connection the domain client runs on.</param>
    /// <param name="onReconnect">
    /// Replaces the default reconnect handling (<see cref="RestoreAsync"/>) for domains that do more on reconnect.
    /// </param>
    /// <returns>A binding that detaches both hooks when disposed.</returns>
    internal IDisposable AttachTo(FitzConnection connection, Func<CancellationToken, ValueTask>? onReconnect = null)
    {
        _connection = connection;
        _wireGate = new RequestGate(1, connection.MaxRequestQueueSize);
        return new ConnectionBinding(connection, onReconnect ?? RestoreAsync, Fail);
    }

    /// <summary>
    /// Subscribes and exposes notifications as an asynchronous stream wrapped in the domain's handle.
    /// </summary>
    /// <typeparam name="TSubscription">The domain's subscription handle type.</typeparam>
    /// <param name="pattern">A route or pattern the domain has already validated.</param>
    /// <param name="create">Builds the domain handle.</param>
    /// <param name="preDispatch">Optional receive-path hook; see <see cref="SubscribeAsync"/>.</param>
    /// <param name="ct">Cancellation token for the subscribe request.</param>
    /// <returns>The domain handle.</returns>
    /// <remarks>
    /// The handle reads its own buffer. It does not use the callback dispatcher, so other handles
    /// and handlers in the domain cannot delay it or make it overflow.
    /// </remarks>
    internal async Task<TSubscription> SubscribeBufferedAsync<TSubscription>(
        string pattern,
        BufferedSubscriptionFactory<TNotification, TSubscription> create,
        Action<TNotification>? preDispatch,
        CancellationToken ct
    ) where TSubscription : SubscriptionHandle
    {
        var (binding, reader) = await SubscribeCoreAsync(pattern, handler: null, preDispatch, bestEffort: false, ct).ConfigureAwait(false);
        var handle = create(pattern, reader.ReadAllAsync(CancellationToken.None), binding.Unsubscribe, binding.Completion, _time);
        handle.SetBufferedNotificationCleanup(reader.Discard);
        return handle;
    }

    /// <summary>The clock that bounds subscription cleanup, for handles built outside the table.</summary>
    internal TimeProvider Time => _time;

    internal Task<TSubscription> SubscribeReaderAsync<TSubscription>(
        string pattern,
        BufferedSubscriptionFactory<TNotification, TSubscription> create,
        CancellationToken ct
    ) where TSubscription : SubscriptionHandle =>
        SubscribeBufferedAsync(pattern, create, preDispatch: null, ct);

    /// <summary>Subscribes a callback to a pattern.</summary>
    /// <param name="pattern">A route or pattern the domain has already validated.</param>
    /// <param name="handler">Callback invoked for each notification.</param>
    /// <param name="preDispatch">
    /// Optional synchronous hook run on the receive path before the notification is queued. A
    /// <see cref="FitzException"/> it throws faults only this handle.
    /// </param>
    /// <param name="ct">Cancellation token for the subscribe request.</param>
    /// <param name="bestEffort">Always withdraw the local handle on automatic reader cleanup.</param>
    /// <returns>The handle's unsubscribe callback and completion signal.</returns>
    internal async Task<SubscriptionBinding> SubscribeAsync(
        string pattern,
        Func<TNotification, CancellationToken, ValueTask> handler,
        Action<TNotification>? preDispatch,
        CancellationToken ct,
        bool bestEffort = false
    )
    {
        ArgumentNullException.ThrowIfNull(handler);
        var (binding, _) = await SubscribeCoreAsync(pattern, handler, preDispatch, bestEffort, ct).ConfigureAwait(false);
        return binding;
    }

    async Task<(SubscriptionBinding Binding, BufferedChannel<TNotification> Reader)> SubscribeCoreAsync(
        string pattern,
        Func<TNotification, CancellationToken, ValueTask>? handler,
        Action<TNotification>? preDispatch,
        bool bestEffort,
        CancellationToken ct
    )
    {
        EnsureNotificationHandlerRegistered();

        var handleId = Interlocked.Increment(ref _nextHandleId);
        SubscriptionRegistration<TNotification>? registration = new(
            SubscriptionRegistration<TNotification>.CreateChannel(BufferCapacity),
            _domain,
            pattern,
            token => UnsubscribeAndDropAsync(pattern, handleId, token),
            preDispatch,
            _time,
            directReader: handler is null,
            budget: _connection?.ReceiveBudget);
        ValueTask Unsubscribe(CancellationToken token) => bestEffort || token == Abandoned
            ? UnsubscribeAndDropAsync(pattern, handleId, token)
            : UnsubscribeAsync(pattern, handleId, token);
        var binding = new SubscriptionBinding(Unsubscribe, registration.Completion,
            bestEffort ? registration.CancellationToken : default);

        try
        {
            await AttachHandleAsync(pattern, handleId, registration, ct).ConfigureAwait(false);

            if (handler is not null)
            {
                Action? onDrop = _connection is { HasNotificationMetrics: true }
                    ? () => RecordNotificationDrop("local_delivery", 1)
                    : null;
                Func<bool>? isClosing = _connection is { } connection ? () => connection.IsClosing : null;
                SubscriptionPump.Start(registration, handler, _dispatchAsyncHandler, onDrop, isClosing);
            }

            var reader = registration.Buffer;
            registration = null;
            return (binding, reader);
        }
        finally
        {
            registration?.Dispose();
            registration?.DisposeCancellationSource();
        }
    }

    async Task AttachHandleAsync(
        string pattern,
        long handleId,
        SubscriptionRegistration<TNotification> registration,
        CancellationToken ct
    )
    {
        while (true)
        {
            var session = await WaitForReadySessionAsync(ct).ConfigureAwait(false);
            PatternSubscription? group = null;
            TaskCompletionSource<Exception?>? activation = null;
            Task? wait = null;
            Task? withdrawal = null;
            var start = false;

            lock (_gate)
            {
                ThrowIfDisposed();
                ct.ThrowIfCancellationRequested();

                if (_paused is { } paused)
                {
                    wait = paused.Task;
                }
                else if (session.IsCurrent)
                {
                    if (_deliveryFailure is { } failure && failure.Session == session.Closed)
                        ExceptionDispatchInfo.Throw(failure.Error);

                    if (!_byPattern.TryGetValue(pattern, out group))
                    {
                        ConfigureWireGate(session);
                        group = new PatternSubscription();
                        _byPattern.Add(pattern, group);
                        StartChange(group);
                        start = true;
                    }

                    if (group.SubscriptionId.HasValue && group.Change is { } removing)
                    {
                        withdrawal = removing.Task;
                    }
                    else
                    {
                        group.Add(handleId, registration);
                        activation = group.Change;

                        if (activation is null)
                            return;
                    }
                }
            }

            if (activation is null)
            {
                if (withdrawal is not null)
                    await WaitForWithdrawalAsync(withdrawal, ct).ConfigureAwait(false);
                else if (wait is not null)
                    await wait.WaitAsync(ct).ConfigureAwait(false);

                continue;
            }

            if (start)
                _ = ActivateAsync(pattern, group!, activation, session);

            Exception? error;

            try
            {
                error = await activation.Task.WaitAsync(ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                Task? canceledAdmission = null;
                lock (_gate)
                {
                    // Publication wins a race with cancellation. A pending caller can withdraw
                    // independently while the operation still owns the response and any cleanup.
                    if (activation.Task.IsCompletedSuccessfully && group!.SubscriptionId.HasValue &&
                        group.Failure is null && group.Contains(handleId))
                    {
                        return;
                    }

                    group!.Remove(handleId, out _);

                    if (group.Count == 0 && group.Admission is { } admission)
                    {
                        RemoveGroup(pattern, group);
                        canceledAdmission = admission.CancelAsync();
                    }
                }

                if (canceledAdmission is not null)
                    await canceledAdmission.ConfigureAwait(false);

                throw;
            }


            if (error is not null)
                ExceptionDispatchInfo.Throw(error);

            return;
        }
    }

    async Task ActivateAsync(
        string pattern,
        PatternSubscription group,
        TaskCompletionSource<Exception?> change,
        SubscriptionSession session
    )
    {
        Exception? failure = null;
        var started = false;
        var activationDrops = 0L;
        var deliveryDrops = 0L;
        using var admission = CancellationTokenSource.CreateLinkedTokenSource(_closingToken);

        try
        {
            lock (_gate)
            {
                if (group.Count == 0)
                {
                    RemoveGroup(pattern, group);
                    return;
                }

                group.Admission = admission;
            }

            ulong id;

            using (await _wireGate.AcquireAsync(admission.Token).ConfigureAwait(false))
            {
                lock (_gate)
                {
                    group.Admission = null;
                    EnsureActivationCurrent(group, session);

                    if (group.Count == 0)
                    {
                        RemoveGroup(pattern, group);
                        return;
                    }

                    _activationBuffer.Begin(pattern);
                    started = true;
                }

                var ack = await SubscribeOnWireAsync(pattern, session, _closingToken).ConfigureAwait(false);
                id = ack.Id;

                lock (_gate)
                {
                    EnsureActivationCurrent(group, session);
                    group.Publish(ack, session.Closed);
                    var error = _activationBuffer.Take(id, out var frames);

                    if (group.Count > 0)
                    {
                        _byId.Add(id, group);
                        var handles = group.Snapshot;

                        if (error is not null)
                        {
                            activationDrops += frames?.Count ?? 0;
                            NotificationActivationBuffer<TNotification>.Discard(frames);

                            foreach (var handle in handles)
                                _ = handle.FailAsync(error);
                        }
                        else if (frames is not null)
                        {
                            try
                            {
                                while (frames.TryDequeue(out var frame))
                                {
                                    var credit = frame.Credit;

                                    try
                                    {
                                        group.ObserveSequence(frame.Value);
                                        deliveryDrops += Deliver(handles, frame.Value, frame.Bytes, ref credit);
                                    }
                                    finally
                                    {
                                        credit.Dispose();
                                    }
                                }
                            }
                            finally
                            {
                                NotificationActivationBuffer<TNotification>.Discard(frames);
                            }
                        }

                        activationDrops += _activationBuffer.End(pattern);
                        FinishChange(group, change, error: null);
                        return;
                    }

                    // Nobody wants these frames, so they must not take buffer space from other patterns.
                    activationDrops += (frames?.Count ?? 0) + _activationBuffer.End(pattern);
                    NotificationActivationBuffer<TNotification>.Discard(frames);
                    started = false;
                }
            }

            // A reply can arrive after all callers canceled. Keep the removal in this selector's change
            // so a new caller cannot acquire the ID being withdrawn. It has no limit on a busy
            // connection, so it must not hold the slot that other patterns need.
            using var withdrawal = await _withdrawGate.AcquireAsync(_closingToken).ConfigureAwait(false);
            await WithdrawAbandonedAsync(pattern, id, session).ConfigureAwait(false);
        }
        catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
        {
            if (started && IsUncertain(error))
                session.Connection?.InvalidateSubscriptionSession(error, session.Closed);

            failure = _closingToken.IsCancellationRequested ? new ObjectDisposedException(_owner.GetType().Name) : error;
        }
        finally
        {
            lock (_gate)
            {
                group.Admission = null;

                if (!change.Task.IsCompleted)
                {
                    if (started)
                        activationDrops += _activationBuffer.End(pattern);

                    RemoveGroup(pattern, group);
                    FinishChange(group, change, group.Failure ?? failure);
                }
            }

            RecordNotificationDrop("activation", activationDrops);
            RecordNotificationDrop("local_delivery", deliveryDrops);
        }
    }

    void EnsureActivationCurrent(PatternSubscription group, SubscriptionSession session)
    {
        ThrowIfDisposed();

        if (group.Failure is { } error)
            ExceptionDispatchInfo.Throw(error);

        if (!session.IsCurrent)
            throw new ConnectionException("The subscription response belongs to an ended session.");
    }

    Task WithdrawAbandonedAsync(string pattern, ulong id, SubscriptionSession session) =>
        session.WithdrawAsync((current, ct) => _unsubscribe(pattern, id, current, ct), WithdrawalBudget, _time, _closingToken);

    /// <summary>
    /// Runs a broker request that drops every subscription at once, then ends every local handle.
    /// </summary>
    /// <param name="request">The domain's wire request.</param>
    /// <param name="ct">Cancellation token for the request.</param>
    /// <returns>A task that completes once the broker accepts the request.</returns>
    internal async Task RemoveAllAsync(Func<SubscriptionSession, CancellationToken, Task> request, CancellationToken ct)
    {
        var acquired = await EnterExclusiveOnReadySessionAsync(ct).ConfigureAwait(false);
        var sent = false;

        try
        {
            // Everyone who subscribes waits for this, so a withdrawal must not hold it up without a limit.
            await WaitForWithdrawalAsync(PauseChanges(), ct).ConfigureAwait(false);
            await request(acquired with { OnSending = () => sent = true }, ct).ConfigureAwait(false);

            foreach (var registration in DetachAll())
                registration.Dispose();
        }
        catch (Exception error) when (sent && (error is OperationCanceledException || IsUncertain(error)))
        {
            // The broker may have dropped every subscription. The handles are still open, so they
            // must be restored on a new session to receive anything again.
            acquired.Connection?.InvalidateSubscriptionSession(error, acquired.Closed);
            throw;
        }
        finally
        {
            EndExclusive();
        }
    }

    async Task<SubscriptionAck> SubscribeOnWireAsync(string pattern, SubscriptionSession session, CancellationToken ct) =>
        _subscribeSequenced is { } subscribe ? await subscribe(pattern, session, ct).ConfigureAwait(false)
            : new SubscriptionAck(await _subscribe!(pattern, session, ct).ConfigureAwait(false));

    /// <summary>
    /// Re-establishes every broker subscription on a new session. On failure, rolls back the
    /// subscriptions it re-created and keeps the previous state so a later reconnect can retry.
    /// </summary>
    /// <param name="ct">Cancellation token for the restore requests.</param>
    /// <returns>A task that completes once every subscription is restored.</returns>
    internal async ValueTask RestoreAsync(CancellationToken ct)
    {
        if (!await _exclusiveGate.TryEnterAsync(_closingToken, ct).ConfigureAwait(false))
            return;

        try
        {
            await PauseChanges().WaitAsync(ct).ConfigureAwait(false);
            var session = CurrentSession();
            KeyValuePair<string, PatternSubscription>[] snapshot;
            lock (_gate)
            {
                snapshot = [.. _byPattern.Where(static entry => entry.Value.Count > 0)];
            }

            var restored = new SubscriptionAck?[snapshot.Length];
            var degree = RestoreConcurrency(session);
            async ValueTask RestoreOneAsync(int index, CancellationToken token) =>
                restored[index] = await SubscribeOnWireAsync(snapshot[index].Key, session, token).ConfigureAwait(false);

            try
            {
                if (degree == 1)
                {
                    for (var i = 0; i < snapshot.Length; i++)
                        await RestoreOneAsync(i, ct).ConfigureAwait(false);
                }
                else
                {
                    await Parallel.ForEachAsync(Enumerable.Range(0, snapshot.Length),
                        new ParallelOptions { MaxDegreeOfParallelism = degree, CancellationToken = ct },
                        RestoreOneAsync).ConfigureAwait(false);
                }
            }
            catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
            {
                // The failed connected attempt will close its transport and release all IDs.
                if (_connection is null)
                {
                    for (var i = 0; i < snapshot.Length; i++)
                    {
                        if (restored[i] is { } id)
                            await WithdrawAbandonedAsync(snapshot[i].Key, id.Id, session).ConfigureAwait(false);
                    }
                }

                throw;
            }

            List<(string Pattern, ulong Id)>? withdrawn = null;
            lock (_gate)
            {
                if (!session.IsCurrent)
                    throw new ConnectionException("The subscription restore belongs to an ended session.");

                _byId.Clear();

                for (var i = 0; i < snapshot.Length; i++)
                {
                    var (pattern, group) = snapshot[i];
                    var ack = restored[i].GetValueOrDefault();
                    var id = ack.Id;

                    if (group.Count > 0 && _byPattern.TryGetValue(pattern, out var current) && ReferenceEquals(current, group))
                    {
                        group.Publish(ack, session.Closed);
                        _byId.Add(id, group);
                    }
                    else
                    {
                        // Every handle left while SUBSCRIBE was in flight.
                        RemoveGroup(pattern, group);
                        (withdrawn ??= []).Add((pattern, id));
                    }
                }
            }

            if (withdrawn is not null)
            {
                foreach (var (pattern, id) in withdrawn)
                    await _unsubscribe(pattern, id, session, ct).ConfigureAwait(false);
            }
        }
        finally
        {
            EndExclusive();
        }
    }

    /// <summary>
    /// Ends every handle with <paramref name="error"/> after the connection could not deliver
    /// notifications. The handles cannot be restored; callers must subscribe again.
    /// </summary>
    /// <param name="error">The delivery failure.</param>
    /// <param name="session">The session on which delivery failed.</param>
    void Fail(Exception error, CancellationToken session)
    {
        SubscriptionRegistration<TNotification>[] handles;
        long dropped;
        lock (_gate)
        {
            if (CurrentSession().Closed != session)
            {
                return;
            }

            foreach (var group in _byPattern.Values)
                group.Failure = error;

            _deliveryFailure = (session, error);
            dropped = _activationBuffer.Clear();
            handles = DetachAllUnsafe();
        }

        RecordNotificationDrop("activation", dropped);

        foreach (var handle in handles)
            _ = handle.FailAsync(error);
    }

    /// <summary>Ends local handles and waits for in-flight subscription changes to settle.</summary>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, true))
            return;

        await _closing.CancelAsync().ConfigureAwait(false);
        _notificationRegistration?.Dispose();
        await _exclusiveGate.DrainAndDisposeAsync().ConfigureAwait(false);
        await PauseChanges().ConfigureAwait(false);

        foreach (var registration in DetachAll())
            registration.Dispose();

        _closing.Dispose();
    }

    async ValueTask UnsubscribeAndDropAsync(string pattern, long handleId, CancellationToken ct)
    {
        try
        {
            await UnsubscribeAsync(pattern, handleId, ct).ConfigureAwait(false);
        }
        finally
        {
            // An ended handle must never be restored, even when its wire cleanup fails.
            SubscriptionRegistration<TNotification>? removed = null;
            lock (_gate)
            {
                if (_byPattern.TryGetValue(pattern, out var group) && group.Remove(handleId, out removed))
                    SettleDropped(pattern, group);
            }
            removed?.Dispose();
        }
    }

    // Callers hold _gate. Settles a broker subscription that no handle uses any more. A change or
    // an exclusive operation that owns the pattern calls this again when it ends.
    void SettleDropped(string pattern, PatternSubscription group)
    {
        if (group.Count > 0 || group.Change is not null || _paused is not null || _closingToken.IsCancellationRequested ||
            !_byPattern.TryGetValue(pattern, out var current) || !ReferenceEquals(current, group))
        {
            return;
        }

        // Losing a connection runs caller callbacks, so none of this may run under _gate.
        var change = StartChange(group);
        _ = Task.Run(() => SettleDroppedAsync(pattern, group, change), CancellationToken.None);
    }

    async Task SettleDroppedAsync(string pattern, PatternSubscription group, TaskCompletionSource<Exception?> change)
    {
        var session = new SubscriptionSession(_connection, group.Session);

        try
        {
            using var slot = await _withdrawGate.AcquireAsync(_closingToken).ConfigureAwait(false);

            // The broker keeps the subscription after it refuses to end it, so only the end of the
            // session does. Resetting one that has already ended does nothing.
            if (group.WithdrawalFailure is { } failure)
                session.Connection?.InvalidateSubscriptionSession(failure, session.Closed);
            else
                await WithdrawAbandonedAsync(pattern, group.SubscriptionId.GetValueOrDefault(), session).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (_closingToken.IsCancellationRequested)
        {
        }
        finally
        {
            lock (_gate)
            {
                RemoveGroup(pattern, group);
                FinishChange(group, change, error: null);
            }
        }
    }

    async ValueTask UnsubscribeAsync(string pattern, long handleId, CancellationToken ct)
    {
        while (!_closingToken.IsCancellationRequested)
        {
            ct.ThrowIfCancellationRequested();
            var session = CurrentSession();
            PatternSubscription? group;
            TaskCompletionSource<Exception?>? removal = null;
            SubscriptionRegistration<TNotification>? detached = null;
            Task? wait = null;

            try
            {
                lock (_gate)
                {
                    if (Volatile.Read(ref _disposed) || !_byPattern.TryGetValue(pattern, out group) || !group.Contains(handleId))
                        return;

                    if (_paused is { } paused)
                    {
                        wait = paused.Task;
                    }
                    else if (group.Change is { } change)
                    {
                        wait = change.Task;
                    }
                    else if (group.Count > 1)
                    {
                        group.Remove(handleId, out detached);
                    }
                    else if (session.IsCurrent)
                    {
                        ConfigureWireGate(session);
                        removal = StartChange(group);
                    }
                }

                if (detached is not null)
                    return;
            }
            finally
            {
                detached?.Dispose();
            }

            if (removal is not null)
            {
                var removing = RemoveLastHandleAsync(pattern, group, handleId, removal, session, ct);
                var error = await removing.WaitAsync(ct).ConfigureAwait(false);

                if (error is not null)
                    ExceptionDispatchInfo.Throw(error);

                return;
            }

            if (wait is not null)
                await wait.WaitAsync(ct).ConfigureAwait(false);
            else
                _ = await WaitForReadySessionAsync(ct).ConfigureAwait(false);
        }
    }

    async Task<Exception?> RemoveLastHandleAsync(
        string pattern,
        PatternSubscription group,
        long handleId,
        TaskCompletionSource<Exception?> change,
        SubscriptionSession session,
        CancellationToken ct
    )
    {
        SubscriptionRegistration<TNotification>? removed = null;
        var started = false;
        var withdrawn = false;

        try
        {
            using var queued = CancellationTokenSource.CreateLinkedTokenSource(ct, _closingToken);
            using var slot = await _wireGate.AcquireAsync(queued.Token).ConfigureAwait(false);
            queued.Token.ThrowIfCancellationRequested();
            started = true;
            await _unsubscribe(pattern, group.SubscriptionId.GetValueOrDefault(), session, _closingToken).ConfigureAwait(false);
            withdrawn = true;
            lock (_gate)
                group.Remove(handleId, out removed);
            return null;
        }
        catch (OperationCanceledException) when (_closingToken.IsCancellationRequested && !ct.IsCancellationRequested)
        {
            return null;
        }
        catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
        {
            if (started && IsUncertain(error))
                session.Connection?.InvalidateSubscriptionSession(error, session.Closed);

            if (started && error is not FitzException { RequestWasNotSent: true })
            {
                lock (_gate)
                    group.WithdrawalFailure = error;
            }

            return error;
        }
        finally
        {
            lock (_gate)
            {
                if (withdrawn)
                    RemoveGroup(pattern, group);

                FinishChange(group, change, error: null);
                SettleDropped(pattern, group);
            }
            removed?.Dispose();
        }
    }

    static bool IsUncertain(Exception error) => !FitzRequestOutcome.WasNotSent(error) && error is RequestTimeoutException or ProtocolException
        or FitzException { ErrorEffect: 2 }
        or StreamException { Code: "MISSING_SUB_ID" or "SUBSCRIBE_INVALID_RESPONSE" or "UNSUBSCRIBE_INVALID_RESPONSE" }
        or NoticeException { Code: "UNSUBSCRIBE_ALL_INVALID_RESPONSE" };

    SubscriptionSession CurrentSession() => new(_connection, _connection?.ConnectionClosedToken ?? default);

    async ValueTask<SubscriptionSession> WaitForReadySessionAsync(CancellationToken ct)
    {
        ThrowIfDisposed();
        var session = CurrentSession();

        if (session.Connection is { } connection && !session.IsCurrent)
        {
            using var wait = CancellationTokenSource.CreateLinkedTokenSource(_closingToken, ct);

            try
            {
                var ready = await connection.WaitUntilReadyAsync(connection.Timeout, wait.Token).ConfigureAwait(false);
                return new SubscriptionSession(connection, ready);
            }
            catch (OperationCanceledException) when (_closingToken.IsCancellationRequested && !ct.IsCancellationRequested)
            {
                ThrowIfDisposed();
                throw;
            }
        }

        return session;
    }

    async ValueTask<SubscriptionSession> EnterExclusiveOnReadySessionAsync(CancellationToken ct)
    {
        while (true)
        {
            var session = await WaitForReadySessionAsync(ct).ConfigureAwait(false);
            ObjectDisposedException.ThrowIf(!await _exclusiveGate.TryEnterAsync(_closingToken, ct).ConfigureAwait(false), _owner);

            if (session.IsCurrent)
                return session;

            _exclusiveGate.Release();
        }
    }

    // Holds back new changes until EndExclusive. The task completes once the running ones have ended.
    Task<Exception?[]> PauseChanges()
    {
        lock (_gate)
        {
            _paused = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            return Task.WhenAll(_changes);
        }
    }

    Task WaitForWithdrawalAsync(Task withdrawal, CancellationToken ct) =>
        _connection?.WaitForWithdrawalAsync(withdrawal, ct) ?? withdrawal.WaitAsync(ct);

    void EndExclusive()
    {
        lock (_gate)
        {
            _paused?.SetResult();
            _paused = null;

            foreach (var (pattern, group) in _byPattern.Where(static entry => entry.Value.Count == 0).ToArray())
                SettleDropped(pattern, group);
        }
        _exclusiveGate.Release();
    }

    int WireConcurrency(SubscriptionSession session) =>
        session.Connection?.SubscriptionRequestConcurrency(_maxConcurrentChanges) ?? _maxConcurrentChanges;

    // A restore sends one SUBSCRIBE per pattern, and order matters only within a pattern. Every
    // domain can therefore restore in parallel, including those that make live changes serially.
    int RestoreConcurrency(SubscriptionSession session) =>
        session.Connection?.SubscriptionRequestConcurrency(MaxConcurrentRestores) ?? _maxConcurrentChanges;

    // Change tracking and group membership are protected by _gate. Completion tasks always
    // resolve to an error value so an exclusive operation can drain changes that failed.
    void ConfigureWireGate(SubscriptionSession session)
    {
        if (_configuredSession != session.Closed)
        {
            _wireGate.SetMaxConcurrency(WireConcurrency(session));
            _configuredSession = session.Closed;
        }
    }

    TaskCompletionSource<Exception?> StartChange(PatternSubscription group)
    {
        var change = new TaskCompletionSource<Exception?>(TaskCreationOptions.RunContinuationsAsynchronously);
        group.Change = change;
        _changes.Add(change.Task);
        return change;
    }

    void FinishChange(PatternSubscription group, TaskCompletionSource<Exception?> change, Exception? error)
    {
        group.Change = null;
        _changes.Remove(change.Task);
        change.SetResult(error);
    }

    void RemoveGroup(string pattern, PatternSubscription group)
    {
        if (_byPattern.TryGetValue(pattern, out var current) && ReferenceEquals(current, group))
            _byPattern.Remove(pattern);

        if (group.SubscriptionId is { } id && _byId.TryGetValue(id, out current) && ReferenceEquals(current, group))
            _byId.Remove(id);
    }

    void HandleNotification(ReadOnlyMemory<byte> payload, NotificationSession? session)
    {
        var bytes = BufferBudget.FrameCharge(2 * payload.Length);
        BufferBudget.Credit credit = default;

        if (_connection is { } connection && !connection.ReceiveBudget.TryTake(bytes, false, out credit))
        {
            if (payload.Length >= sizeof(ulong))
            {
                FailBudgetedDelivery(BinaryPrimitives.ReadUInt64BigEndian(payload.Span), session);
            }

            return;
        }


        try
        {
            DecodeAndDeliver(payload, session, bytes, ref credit);
        }
        finally
        {
            credit.Dispose();
        }
    }

    void FailBudgetedDelivery(ulong id, NotificationSession? session)
    {
        SubscriptionRegistration<TNotification>[]? handles = null;
        long dropped = 1;

        lock (_gate)
        {
            if (session is not { IsCurrent: false })
            {
                if (_byId.TryGetValue(id, out var group))
                {
                    handles = group.Snapshot;
                }
                else
                {
                    dropped = _activationBuffer.Overflow(id);
                }
            }
        }

        if (handles is not null)
        {
            foreach (var handle in handles)
            {
                _ = handle.FailOverflowAsync();
            }
        }

        RecordNotificationDrop("local_delivery", dropped);
    }

    void DecodeAndDeliver(ReadOnlyMemory<byte> payload, NotificationSession? session, long bytes, ref BufferBudget.Credit credit)
    {
        DecodedNotification<TNotification> decoded;

        try
        {
            if (_decode(payload) is not { } result)
            {
                RecordMalformedNotification();
                return;
            }

            decoded = result;
        }
        catch (FitzException)
        {
            RecordMalformedNotification();
            return;
        }


        SubscriptionRegistration<TNotification>[]? registrations = null;
        var dropReason = "activation";
        var dropped = 0L;
        lock (_gate)
        {
            // Check at the lookup, under the same lock that publishes the replacement IDs.
            if (session is { IsCurrent: false })
            {
                dropReason = "session_ended";
                dropped = 1;
            }
            else if (_byId.TryGetValue(decoded.SubscriptionId, out var group))
            {
                group.ObserveSequence(decoded.Value);
                registrations = group.Snapshot;
            }
            else
            {
                dropped = _activationBuffer.Buffer(decoded, bytes, ref credit);
            }
        }

        if (registrations is null)
            RecordNotificationDrop(dropReason, dropped);
        else
            RecordNotificationDrop("local_delivery", Deliver(registrations, decoded.Value, bytes, ref credit));
    }

    void RecordMalformedNotification()
    {
        FitzDiagnostics.RecordDroppedNotification(_domain, "malformed");
        RecordNotificationDrop("malformed", 1);
    }

    void RecordNotificationDrop(string reason, long count)
    {
        if (count > 0)
            _connection?.RecordNotificationDrop(_notifyMessageType, reason, count);
    }

    static int Deliver(SubscriptionRegistration<TNotification>[] registrations, TNotification value, long bytes, ref BufferBudget.Credit credit)
    {
        var dropped = 0;

        foreach (var registration in registrations)
        {
            if (registration.IsDisposed)
            {
                dropped++;
                continue;
            }

            try
            {
                registration.PreDispatch?.Invoke(value);
            }
            catch (FitzException error)
            {
                _ = registration.FailAsync(error);
                dropped++;
                continue;
            }

            if (!registration.Buffer.TryWrite(value, bytes, ref credit))
            {
                _ = registration.FailOverflowAsync();
                dropped++;
            }
        }

        return dropped;
    }

    void EnsureNotificationHandlerRegistered()
    {
        lock (_gate)
        {
            ThrowIfDisposed();

            if (_notificationRegistration is not null)
                return;

            if (_connection is { } connection)
            {
                _notificationRegistration = connection.RegisterSessionNotificationHandler(_notifyMessageType, HandleNotification);
                return;
            }

            if (_registerNotificationHandler is null)
                throw new InvalidOperationException("Notification handlers not configured for subscription support");

            _notificationRegistration = _registerNotificationHandler(_notifyMessageType, payload => HandleNotification(payload, session: null));
        }
    }

    SubscriptionRegistration<TNotification>[] DetachAll()
    {
        lock (_gate)
        {
            return DetachAllUnsafe();
        }
    }

    // Callers hold _gate.
    SubscriptionRegistration<TNotification>[] DetachAllUnsafe()
    {
        var registrations = _byPattern.Values.SelectMany(static subscription => subscription.Snapshot).ToArray();
        _byPattern.Clear();
        _byId.Clear();
        return registrations;
    }

    void ThrowIfDisposed() => ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed), _owner);

    sealed class ConnectionBinding : IDisposable
    {
        readonly FitzConnection _connection;
        readonly Action<Exception, CancellationToken> _onDeliveryFailed;
        readonly IDisposable _reconnect;
        bool _disposed;

        internal ConnectionBinding(FitzConnection connection, Func<CancellationToken, ValueTask> onReconnect, Action<Exception, CancellationToken> onDeliveryFailed)
        {
            _connection = connection;
            _onDeliveryFailed = onDeliveryFailed;
            connection.NotificationDeliveryFailed += onDeliveryFailed;
            _reconnect = connection.OnReconnect(onReconnect);
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, true))
                return;

            _connection.NotificationDeliveryFailed -= _onDeliveryFailed;
            _reconnect.Dispose();
        }
    }

    /// <summary>One broker subscription and the local handles sharing it.</summary>
    sealed class PatternSubscription
    {
        readonly Dictionary<long, SubscriptionRegistration<TNotification>> _handles = [];
        SubscriptionRegistration<TNotification>[]? _snapshot;

        internal ulong? SubscriptionId { get; private set; }

        /// <summary>The session <see cref="SubscriptionId"/> belongs to.</summary>
        internal CancellationToken Session { get; private set; }

        /// <summary>Why the broker may still hold the subscription after an UNSUBSCRIBE was sent.</summary>
        internal Exception? WithdrawalFailure { get; set; }

        internal TaskCompletionSource<Exception?>? Change { get; set; }
        internal CancellationTokenSource? Admission { get; set; }
        internal Exception? Failure { get; set; }
        internal int Count => _handles.Count;
        internal SubscriptionRegistration<TNotification>[] Snapshot => _snapshot ??= [.. _handles.Values];

        StreamNotificationSequenceState? _sequence;
        bool _tracksSequence;

        internal void Publish(SubscriptionAck ack, CancellationToken session)
        {
            _tracksSequence = ack.TrackSequence;

            if (_tracksSequence)
            {
                var restored = _sequence is not null;
                (_sequence ??= new StreamNotificationSequenceState()).Register(ack.NextSequence, enabled: true, restored);
            }

            SubscriptionId = ack.Id;
            Session = session;
            WithdrawalFailure = null;
        }

        internal void ObserveSequence(TNotification value)
        {
            if (_tracksSequence && _sequence is { } sequence && value is StreamCommitEvent commit)
                commit.NotificationGap = sequence.Observe(commit.Sequence);
        }

        internal bool Contains(long handleId) => _handles.ContainsKey(handleId);

        internal void Add(long handleId, SubscriptionRegistration<TNotification> registration)
        {
            _handles.Add(handleId, registration);
            _snapshot = null;
        }

        internal bool Remove(long handleId, out SubscriptionRegistration<TNotification>? registration)
        {
            _snapshot = null;
            var removed = _handles.Remove(handleId, out registration);

            if (_handles.Count == 0)
            {
                _sequence = null;
            }

            return removed;
        }
    }
}
