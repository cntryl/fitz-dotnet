using System.Buffers;
using System.Net.WebSockets;
using Cntryl.Fitz.Connection;

namespace Cntryl.Fitz;

/// <summary>
/// Connects to a Fitz broker over WebSocket, using native PING/PONG for keepalive.
/// </summary>
public sealed class WebSocketTransport : ITransport, ITrackedTransport
{
    readonly Uri _uri;
    readonly TimeSpan _timeout;
    readonly int _maxFrameSize;
    readonly WebSocketOptions? _options;
    readonly HeartbeatOptions _heartbeat;
    readonly TimeProvider _time;
    readonly TransportSendLock _sendLock = new();
    WebSocket? _socket;
    bool _disposed;

    /// <summary>Creates a WebSocket transport.</summary>
    public WebSocketTransport(
        Uri url,
        TimeSpan timeout,
        int maxFrameSize,
        WebSocketOptions? options = null,
        HeartbeatOptions? heartbeat = null
    )
        : this(url, timeout, maxFrameSize, options, heartbeat, TimeProvider.System)
    {
    }

    /// <summary>Creates a WebSocket transport with the supplied timeout clock.</summary>
    /// <param name="url">Broker endpoint.</param>
    /// <param name="timeout">Connect and send timeout.</param>
    /// <param name="maxFrameSize">Largest frame accepted or produced.</param>
    /// <param name="options">WebSocket connection options, or <see langword="null"/> for defaults.</param>
    /// <param name="heartbeat">Native heartbeat settings, or <see langword="null"/> for defaults.</param>
    /// <param name="timeProvider">The clock for connect and send timeouts.</param>
    public WebSocketTransport(
        Uri url,
        TimeSpan timeout,
        int maxFrameSize,
        WebSocketOptions? options,
        HeartbeatOptions? heartbeat,
        TimeProvider timeProvider
    )
    {
        ArgumentNullException.ThrowIfNull(url);
        ArgumentNullException.ThrowIfNull(timeProvider);

        if (!url.IsAbsoluteUri || url.Scheme is not ("ws" or "wss"))
        {
            throw new ArgumentException("WebSocket transport requires an absolute ws:// or wss:// URL.", nameof(url));
        }


        if (timeout != Timeout.InfiniteTimeSpan && timeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(timeout), "Timeout must be positive or infinite.");
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxFrameSize);

        _uri = url;
        _timeout = timeout;
        _maxFrameSize = maxFrameSize;
        _options = options;
        _heartbeat = heartbeat ?? new HeartbeatOptions();
        _time = timeProvider;
    }

    internal WebSocketTransport(WebSocket socket, Uri url, TimeSpan timeout, int maxFrameSize, TimeProvider? timeProvider = null)
        : this(url, timeout, maxFrameSize, null, null, timeProvider ?? TimeProvider.System) => _socket = socket;

    /// <inheritdoc />
    public string TransportName => nameof(WebSocketTransport);

    /// <inheritdoc />
    public Uri Url => _uri;

    /// <inheritdoc />
    public async Task ConnectAsync(CancellationToken ct = default)
    {
        if (_socket is { State: WebSocketState.Open })
        {
            return;
        }

        var socket = new ClientWebSocket();

        if (_heartbeat.Enabled)
        {
            ConfigureHeartbeat(socket.Options, _heartbeat);
        }


        if (_options?.Headers is not null)
        {
            foreach (var header in _options.Headers)
            {
                socket.Options.SetRequestHeader(header.Key, header.Value);
            }
        }

        try
        {
            using var deadline = new TransportDeadline(_timeout, _time, ct);
            await socket.ConnectAsync(_uri, deadline.Token).ConfigureAwait(false);
            Interlocked.Exchange(ref _socket, socket)?.Dispose();
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            socket.Dispose();
            throw;
        }
        catch (OperationCanceledException exception)
        {
            socket.Dispose();
            throw new TimeoutException($"WebSocket connect exceeded {_timeout}.", exception);
        }
        catch
        {
            socket.Dispose();
            throw;
        }
    }

    /// <inheritdoc />
    /// <remarks>
    /// A canceled send returns at once. A frame that has started to write still goes out, because
    /// interrupting it would close the connection for every other caller.
    /// </remarks>
    public Task SendAsync(ReadOnlyMemory<byte> data, CancellationToken ct = default) =>
        ct.CanBeCanceled ? SendDetachableAsync(data, ct) : SendCoreAsync(data, null, ct, ct);

    // ClientWebSocket aborts the entire socket if its send token is canceled. Once a frame starts
    // writing, only the session or transport timeout can interrupt it.
    Task ITrackedTransport.SendAsync(
        ReadOnlyMemory<byte> data,
        IWriteObserver observer,
        CancellationToken session,
        CancellationToken admission
    ) => SendCoreAsync(data, observer, session, admission);

    async Task SendDetachableAsync(ReadOnlyMemory<byte> data, CancellationToken ct)
    {
        var send = SendCopyAsync(data, ct);

        try
        {
            await send.WaitAsync(ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            _ = ObserveAbandonedSendAsync(send);
            throw;
        }
    }

    // The caller may reuse its memory once it stops waiting, so the write works on a copy.
    async Task SendCopyAsync(ReadOnlyMemory<byte> data, CancellationToken admission)
    {
        EnsureFrameFits(data.Length);
        var copy = ArrayPool<byte>.Shared.Rent(data.Length);

        try
        {
            data.CopyTo(copy);
            await SendCoreAsync(copy.AsMemory(0, data.Length), null, CancellationToken.None, admission).ConfigureAwait(false);
        }
        finally
        {
            ReturnCleared(copy, data.Length);
        }
    }

    static async Task ObserveAbandonedSendAsync(Task send)
    {
        try
        {
            await send.ConfigureAwait(false);
        }
        catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
        {
            // The sender has gone. A write that failed aborted the socket, which ends the pending
            // receive and reports the loss.
        }
    }

    async Task SendCoreAsync(
        ReadOnlyMemory<byte> data,
        IWriteObserver? observer,
        CancellationToken session,
        CancellationToken admission
    )
    {
        EnsureFrameFits(data.Length);
        await _sendLock.EnterAsync(session, admission).ConfigureAwait(false);

        try
        {
            admission.ThrowIfCancellationRequested();
            session.ThrowIfCancellationRequested();
            var socket = EnsureSocket(beforeSend: true);
            using var deadline = new TransportDeadline(_timeout, _time, session);
            admission.ThrowIfCancellationRequested();
            observer?.WriteStarted();

            try
            {
                await socket.SendAsync(data, WebSocketMessageType.Binary, endOfMessage: true, deadline.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException exception)
            {
                // A canceled native send may have written only part of the message.
                socket.Abort();

                if (session.IsCancellationRequested)
                    throw;

                if (!deadline.Token.IsCancellationRequested)
                    throw new ConnectionException("WebSocket closed while a frame was being written.", exception);

                throw new TimeoutException($"WebSocket send exceeded {_timeout}.", exception);
            }
            catch
            {
                // The sender may no longer be waiting, so the socket itself has to show the loss.
                socket.Abort();
                throw;
            }
        }
        finally
        {
            _sendLock.Exit();
        }
    }

    void EnsureFrameFits(int length)
    {
        if (length > _maxFrameSize)
        {
            throw new ProtocolException($"WebSocket frame length exceeds max frame size {_maxFrameSize}.");
        }
    }

    /// <inheritdoc />
    public async ValueTask<PooledFrame> ReceiveAsync(CancellationToken ct = default)
    {
        var socket = EnsureSocket();

        var initialBufferSize = Math.Min(16 * 1024, _maxFrameSize);
        var buffer = ArrayPool<byte>.Shared.Rent(initialBufferSize);
        var length = 0;
        var ownsBuffer = true;

        try
        {
            while (true)
            {
                var remaining = buffer.Length - length;

                if (remaining == 0)
                {
                    if (buffer.Length >= _maxFrameSize)
                    {
                        throw new ProtocolException($"WebSocket frame length exceeds max frame size {_maxFrameSize}.");
                    }

                    var nextSize = Math.Min(buffer.Length * 2, _maxFrameSize);
                    var next = ArrayPool<byte>.Shared.Rent(nextSize);
                    buffer.AsSpan(0, length).CopyTo(next);
                    ReturnCleared(buffer, length);
                    buffer = next;
                    remaining = buffer.Length - length;
                }


                var result = await socket.ReceiveAsync(buffer.AsMemory(length, remaining), ct).ConfigureAwait(false);

                if (result.MessageType == WebSocketMessageType.Close)
                {
                    if (ownsBuffer)
                    {
                        ReturnCleared(buffer, length);
                    }

                    return PooledFrame.Closed;
                }

                EnsureBinaryMessage(result.MessageType);

                length += result.Count;

                if (length > _maxFrameSize)
                {
                    throw new ProtocolException($"WebSocket frame length exceeds max frame size {_maxFrameSize}.");
                }


                if (result.EndOfMessage)
                {
                    if (length == 0)
                    {
                        if (ownsBuffer)
                        {
                            ReturnCleared(buffer, length);
                        }

                        return PooledFrame.Empty;
                    }

                    ownsBuffer = false;
                    return PooledFrame.FromRentedBuffer(buffer, length);
                }
            }
        }
        catch
        {
            if (ownsBuffer)
            {
                ReturnCleared(buffer, length);
            }

            throw;
        }
    }

    /// <summary>
    /// Returns a rented receive buffer after zeroing only the bytes that were filled. The rent is
    /// sized for the largest message we might see, so clearing all of it costs far more than the
    /// frame is worth.
    /// </summary>
    static void ReturnCleared(byte[] buffer, int writtenLength)
    {
        buffer.AsSpan(0, Math.Min(writtenLength, buffer.Length)).Clear();
        ArrayPool<byte>.Shared.Return(buffer);
    }

    internal static void EnsureBinaryMessage(WebSocketMessageType messageType)
    {
        if (messageType == WebSocketMessageType.Text)
        {
            throw new ProtocolException("WebSocket text frames are not valid Fitz protocol frames.");
        }
    }

    internal static void ConfigureHeartbeat(ClientWebSocketOptions options, HeartbeatOptions heartbeat)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(heartbeat);
        options.KeepAliveInterval = heartbeat.Interval ?? TimeSpan.FromSeconds(10);
        options.KeepAliveTimeout = heartbeat.Timeout ?? TimeSpan.FromSeconds(30);
    }

    /// <inheritdoc />
    /// <remarks>
    /// Waits at most two seconds in total for a write in progress and for the peer to answer the
    /// close, then drops the connection.
    /// </remarks>
    public async Task CloseAsync(CancellationToken ct = default)
    {
        using var deadline = new TransportDeadline(TransportDeadline.CloseTimeout, _time, ct);

        try
        {
            await _sendLock.EnterForCloseAsync(deadline.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            // A stalled write still holds the lock. Disposing its socket ends it.
            Interlocked.Exchange(ref _socket, null)?.Dispose();
            return;
        }

        try
        {
            var socket = Interlocked.Exchange(ref _socket, null);

            if (socket is null)
            {
                return;
            }

            try
            {
                if (socket.State == WebSocketState.Open)
                {
                    await socket.CloseAsync(WebSocketCloseStatus.NormalClosure, "client closing", deadline.Token).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested)
            {
                // The peer did not answer in time. Disposing the socket drops the connection.
            }
            finally
            {
                socket.Dispose();
            }
        }
        finally
        {
            _sendLock.Exit();
        }
    }

    /// <summary>Fails queued sends, closes the connection and releases transport resources.</summary>
    /// <returns>A task that completes once cleanup finishes.</returns>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, true))
        {
            return;
        }

        await _sendLock.FailQueuedAsync().ConfigureAwait(false);
        await CloseAsync().ConfigureAwait(false);
        await _sendLock.DisposeAsync().ConfigureAwait(false);
    }

    WebSocket EnsureSocket(bool beforeSend = false)
    {
        var socket = Volatile.Read(ref _socket);

        if (socket is null || socket.State != WebSocketState.Open)
        {
            const string message = "Transport is not connected.";
            throw beforeSend ? ConnectionException.BeforeSend(message) : new InvalidOperationException(message);
        }


        return socket;
    }
}
