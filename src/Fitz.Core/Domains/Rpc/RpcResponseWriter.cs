using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Domains.Rpc;

// Closed when its invocation ends: a send the handler left running finishes first, and a
// send that starts afterwards fails, because the response stream no longer exists.
sealed class RpcResponseWriter : IRpcResponseWriter, IAsyncDisposable
{
    const string RetryTimeoutMessage = "Timed out waiting to send the final RPC response.";
    static readonly TimeSpan FirstRetryDelay = TimeSpan.FromMilliseconds(10);
    static readonly TimeSpan LongestRetryDelay = TimeSpan.FromMilliseconds(250);

    readonly RpcSessionSend _send;
    readonly FitzConnection? _connection;
    readonly byte[] _correlationId;
    readonly CancellationToken _connectionClosed;
    readonly SemaphoreSlim _sendGate = new(1, 1);
    readonly CancellationTokenSource _closing = new();
    readonly CancellationToken _closingToken;
    ulong _sequence;
    bool _ended;
    bool _disposed;

    internal bool IsEnded => _ended;

    internal RpcResponseWriter(
        RpcSessionSend send,
        byte[] correlationId,
        CancellationToken connectionClosed,
        FitzConnection? connection = null
    )
    {
        _send = send;
        _connection = connection;
        _correlationId = correlationId;
        _connectionClosed = connectionClosed;
        _closingToken = _closing.Token;
    }

    public async ValueTask SendAsync(ReadOnlyMemory<byte> body, bool isEnd = false, CancellationToken ct = default)
    {
        using var admission = _connection?.AdmitOneWay(isEnd, ct);
        using var linked = _connectionClosed.CanBeCanceled
            ? CancellationTokenSource.CreateLinkedTokenSource(ct, _connectionClosed) : null;
        var sendToken = linked?.Token ?? ct;
        await _sendGate.EnterAsync(this, _closingToken, sendToken).ConfigureAwait(false);

        try
        {
            if (_ended)
            {
                throw new InvalidOperationException("The RPC response stream has already ended.");
            }

            await SendFrameAsync(body, isEnd, admission, sendToken).ConfigureAwait(false);
        }
        finally
        {
            _sendGate.Release();
        }
    }

    // Ends the response unless the handler already did. Sends the handler left running go first.
    // Without this frame the caller waits for its own timeout, so retry if send admission is full.
    internal async ValueTask<bool> TryEndAsync(ReadOnlyMemory<byte> body, CancellationToken brokerCancellation = default)
    {
        using var admissionScope = brokerCancellation.CanBeCanceled
            ? CancellationTokenSource.CreateLinkedTokenSource(_connectionClosed, brokerCancellation) : null;
        var admissionToken = admissionScope?.Token ?? _connectionClosed;

        try
        {
            return await TryEndOnceAsync(body, admissionToken, brokerCancellation).ConfigureAwait(false);
        }
        catch (RequestQueueFullException) when (_connection is not null)
        {
        }

        if (brokerCancellation.IsCancellationRequested)
            return false;

        var time = _connection.Time;
        var started = time.GetTimestamp();

        if (!_connection.TerminalReplyWaits.TryTake(1, control: false, out var waiting))
            throw new RequestQueueFullException("Too many RPC replies are waiting for the Fitz send queue.");

        using var credit = waiting;
        var timeout = _connection.Timeout;
        using var deadline = timeout == Timeout.InfiniteTimeSpan ? null : new CancellationTokenSource(timeout, time);
        using var linked = deadline is null ? null : CancellationTokenSource.CreateLinkedTokenSource(admissionToken, deadline.Token);
        var retryToken = linked?.Token ?? admissionToken;

        for (var delay = FirstRetryDelay; ; delay = delay * 2 < LongestRetryDelay ? delay * 2 : LongestRetryDelay)
        {
            try
            {
                await Task.Delay(delay, time, retryToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (brokerCancellation.IsCancellationRequested)
            {
                return false;
            }
            catch (OperationCanceledException error) when (deadline?.IsCancellationRequested == true && !_connectionClosed.IsCancellationRequested)
            {
                throw new RequestQueueFullException(RetryTimeoutMessage, error);
            }

            if (deadline is not null && time.GetElapsedTime(started) >= timeout)
                throw new RequestQueueFullException(RetryTimeoutMessage);

            try
            {
                return await TryEndOnceAsync(body, retryToken, brokerCancellation, deadline is null ? null : started).ConfigureAwait(false);
            }
            catch (RequestQueueFullException) when (brokerCancellation.IsCancellationRequested)
            {
                return false;
            }
            catch (RequestQueueFullException) when (!retryToken.IsCancellationRequested &&
                (deadline is null || time.GetElapsedTime(started) < timeout))
            {
            }
        }
    }

    async ValueTask<bool> TryEndOnceAsync(
        ReadOnlyMemory<byte> body,
        CancellationToken admissionToken,
        CancellationToken brokerCancellation,
        long? retryStarted = null
    )
    {
        if (brokerCancellation.IsCancellationRequested)
            return false;

        using var admission = _connection?.AdmitOneWay(control: true, _connectionClosed);

        try
        {
            await _sendGate.EnterAsync(this, _closingToken, admissionToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (brokerCancellation.IsCancellationRequested)
        {
            return false;
        }
        catch (OperationCanceledException error) when (retryStarted.HasValue && admissionToken.IsCancellationRequested &&
            !_connectionClosed.IsCancellationRequested)
        {
            throw new RequestQueueFullException(RetryTimeoutMessage, error);
        }

        try
        {
            if (_ended || brokerCancellation.IsCancellationRequested)
                return false;

            if (retryStarted is { } started && _connection!.Time.GetElapsedTime(started) >= _connection.Timeout)
                throw new RequestQueueFullException(RetryTimeoutMessage);

            await SendFrameAsync(body, isEnd: true, admission, admissionToken, cancelBeforeWriteOnly: true).ConfigureAwait(false);
            return true;
        }
        catch (OperationCanceledException error) when (error.CancellationToken == admissionToken && admissionToken.IsCancellationRequested &&
            !_connectionClosed.IsCancellationRequested)
        {
            if (brokerCancellation.IsCancellationRequested)
                return false;

            throw new RequestQueueFullException(RetryTimeoutMessage, error);
        }
        finally
        {
            _sendGate.Release();
        }
    }

    // Callers hold the send gate.
    async ValueTask SendFrameAsync(
        ReadOnlyMemory<byte> body,
        bool isEnd,
        FitzConnection.OneWayAdmission? admission,
        CancellationToken ct,
        bool cancelBeforeWriteOnly = false
    )
    {
        using var writer = _connection?.CreateWriter(isEnd) ?? new BinaryBufferWriter();
        writer.WriteBytes(_correlationId);
        writer.WriteU64(_sequence);
        writer.WriteU8(isEnd ? RpcWire.ResponseFlagStreamEnd : (byte)0);
        writer.WriteLengthPrefixed(body.Span);

        if (_connection is null)
        {
            ct.ThrowIfCancellationRequested();
            await _send(MessageTypes.RpcResponse, writer.WrittenMemory, _connectionClosed, cancelBeforeWriteOnly ? _connectionClosed : ct)
                .ConfigureAwait(false);
        }
        else
        {
            await _connection.SendInSessionAsync(MessageTypes.RpcResponse, writer.WrittenMemory, correlate: false, ct,
                _connectionClosed, oneWay: admission, cancelBeforeWriteOnly: cancelBeforeWriteOnly).ConfigureAwait(false);
        }

        _sequence++;
        _ended = isEnd;
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, true))
            return;

        await _closing.CancelAsync().ConfigureAwait(false);
        await _sendGate.DrainAndDisposeAsync().ConfigureAwait(false);
        _closing.Dispose();
    }
}
