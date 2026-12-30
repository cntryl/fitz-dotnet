using System.Buffers;
using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Observability;

namespace Cntryl.Fitz.Runtime;

/// <summary>
/// A request whose success reply makes the caller responsible for something the broker keeps open,
/// such as a transaction or a reservation. Cancellation and the request timeout end only the
/// caller's wait; a success reply that arrives afterwards is released instead of dropped.
/// </summary>
/// <remarks>
/// The wire request outlives the caller until its reply, the end of its session, or a time limit.
/// Nothing awaits it after the caller leaves, so closing the client does not wait for it either.
/// </remarks>
sealed class AbandonableRequest
{
    // Bounds the wait for a late reply when the connection has no request timeout of its own.
    static readonly TimeSpan DefaultLateReplyWait = TimeSpan.FromSeconds(30);

    // The longest delay a timer accepts.
    static readonly TimeSpan MaxDelay = TimeSpan.FromMilliseconds(uint.MaxValue - 1);

    readonly Lock _gate = new();
    readonly FitzConnection _connection;
    readonly ushort _messageType;
    readonly byte[] _payload;
    readonly BufferBudget.Credit _credit;
    readonly TimeSpan _extraResponseTime;
    readonly Func<ReadOnlyMemory<byte>, SessionResponse, Task> _release;
    readonly TaskCompletionSource<SessionResponse> _reply = new(TaskCreationOptions.RunContinuationsAsynchronously);
    CancellationTokenSource? _lifetime;
    ITimer? _deadline;
    bool _sent;
    bool _settled;
    bool _abandoned;

    /// <summary>Creates a request; nothing happens until <see cref="SendAsync"/>.</summary>
    /// <param name="connection">The connection that carries the request.</param>
    /// <param name="messageType">Request message type.</param>
    /// <param name="payload">Request payload, which must stay unchanged after the caller has left.</param>
    /// <param name="extraResponseTime">How long the broker may deliberately hold the request.</param>
    /// <param name="release">Undoes what the reply opened. Receives the request payload and the reply.</param>
    /// <param name="credit">The reservation for the payload copy.</param>
    internal AbandonableRequest(
        FitzConnection connection,
        ushort messageType,
        byte[] payload,
        TimeSpan extraResponseTime,
        BufferBudget.Credit credit,
        Func<ReadOnlyMemory<byte>, SessionResponse, Task> release
    )
    {
        _connection = connection;
        _messageType = messageType;
        _payload = payload;
        _credit = credit;
        _extraResponseTime = extraResponseTime;
        _release = release;
    }

    /// <summary>Sends the request and waits for its reply.</summary>
    /// <param name="ct">Ends the wait. A request that was not written yet is then never sent.</param>
    /// <returns>The reply and the session it belongs to.</returns>
    internal Task<SessionResponse> SendAsync(CancellationToken ct)
    {
        if (ct.CanBeCanceled)
            return SendCancelableAsync(ct);

        _ = RunAsync();
        return _reply.Task;
    }

    async Task<SessionResponse> SendCancelableAsync(CancellationToken ct)
    {
        if (ct.IsCancellationRequested)
        {
            _credit.Dispose();
            ct.ThrowIfCancellationRequested();
        }

        _ = RunAsync();
        using var cancellation = ct.UnsafeRegister(static (state, token) => ((AbandonableRequest)state!).Cancel(token), this);
        return await _reply.Task.ConfigureAwait(false);
    }

    async Task RunAsync()
    {
        using var credit = _credit;
        var time = _connection.Time;
        using var payload = new SendSignal(this);
        using var lifetime = new CancellationTokenSource(Timeout.InfiniteTimeSpan, time);
        using var deadline = time.CreateTimer(
            static state => ((AbandonableRequest)state!).TimeOut(), this, Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
        _lifetime = lifetime;
        _deadline = deadline;

        try
        {
            // This object limits the wait for a slot and for the reply, so the connection must not. The
            // connection does limit the wait for a session, so the deadline starts once that is over.
            var response = await _connection.RequestInSessionAsync(
                _messageType, payload.Request, TimeSpan.MaxValue, StartDeadline, lifetime.Token).ConfigureAwait(false);

            if (TrySettle())
                _reply.SetResult(response);
            else
                await _release(_payload, response).ConfigureAwait(false);
        }
        catch (Exception error) when (ExceptionPolicy.IsRecoverable(error) || !Volatile.Read(ref _abandoned))
        {
            // Once the caller has left this is best effort: whatever the broker still holds ends
            // with the session, or when its own timeout or lease runs out.
            if (TrySettle())
                _reply.SetException(error);
        }
    }

    // Runs when the connection takes the payload to write it: it has a session and a slot by then.
    void OnSending()
    {
        lock (_gate)
        {
            if (_sent)
                return;

            if (_abandoned)
                throw new OperationCanceledException("The request was abandoned before it was sent.");

            _sent = true;
        }
    }

    void StartDeadline()
    {
        if (_connection.Timeout != Timeout.InfiniteTimeSpan)
            _deadline?.Change(ResponseTime(), Timeout.InfiniteTimeSpan);
    }

    void Cancel(CancellationToken ct)
    {
        if (TryAbandon(out _))
            _reply.SetCanceled(ct);
    }

    void TimeOut()
    {
        if (!TryAbandon(out var sent))
            return;

        var timeout = ResponseTime();
        var message = $"Request timeout for message type {_messageType} after {timeout.TotalMilliseconds}ms";
        ReportTimeout(timeout);
        _reply.SetException(sent ? new RequestTimeoutException(message) : RequestTimeoutException.BeforeSend(message));
    }

    bool TrySettle()
    {
        lock (_gate)
        {
            if (_abandoned)
                return false;

            _settled = true;
            return true;
        }
    }

    bool TryAbandon(out bool sent)
    {
        lock (_gate)
        {
            sent = _sent;

            if (_settled || _abandoned)
                return false;

            _abandoned = true;

            // The wire request cannot end, and so dispose its lifetime, before it takes this lock.
            if (sent)
                _lifetime?.CancelAfter(LateReplyWait());
            else
                _ = _lifetime?.CancelAsync();

            return true;
        }
    }

    // The connection's request timeout plus the time the broker is expected to hold the request.
    TimeSpan ResponseTime() => Add(_connection.Timeout, _extraResponseTime);

    // The broker can still hold the request for the whole extra time, then has one more timeout to answer.
    TimeSpan LateReplyWait() =>
        Add(_connection.Timeout == Timeout.InfiniteTimeSpan ? DefaultLateReplyWait : _connection.Timeout, _extraResponseTime);

    static TimeSpan Add(TimeSpan timeout, TimeSpan extra) =>
        timeout >= MaxDelay - extra ? MaxDelay : timeout + extra;

    // The connection only sees the wire request, which is still running, so the timeout is reported here.
    void ReportTimeout(TimeSpan timeout)
    {
        FitzDiagnostics.RequestTimeouts.Add(1);

        if (_connection.Observability?.Logger is { } logger)
        {
            ObservabilityHook.Invoke((logger, _messageType, timeout), static s => s.logger.Log(
                FitzLogLevel.Warn,
                "fitz.request.timeout",
                new Dictionary<string, object?>
                {
                    ["messageType"] = s._messageType,
                    ["timeoutMs"] = s.timeout.TotalMilliseconds,
                }));
        }

        if (_connection.Observability?.Meter is { } meter)
            ObservabilityHook.Invoke(meter, static m => m.Counter("fitz.request.timeout", 1));
    }

    /// <summary>
    /// The payload as the connection sees it. The connection reads it once, when it encodes the
    /// frame, which is the only point that separates a request that can simply be dropped from
    /// one the broker may answer.
    /// </summary>
    sealed class SendSignal(AbandonableRequest owner) : MemoryManager<byte>
    {
        internal ReadOnlyMemory<byte> Request => CreateMemory(owner._payload.Length);

        public override Span<byte> GetSpan()
        {
            owner.OnSending();
            return owner._payload;
        }

        public override MemoryHandle Pin(int elementIndex = 0)
        {
            owner.OnSending();
            return owner._payload.AsMemory(elementIndex).Pin();
        }

        public override void Unpin()
        {
        }

        protected override void Dispose(bool disposing)
        {
        }
    }
}
