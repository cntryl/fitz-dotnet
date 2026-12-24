using System.Buffers;
using System.Buffers.Binary;
using System.Net.Sockets;
using Cntryl.Fitz.Connection;

namespace Cntryl.Fitz;

/// <summary>
/// Connects to a Fitz broker over raw TCP, with socket keepalive when configured.
/// </summary>
public sealed class TcpTransport : ITransport, ITrackedTransport
{
    internal const int PrefixSize = 4;

    // Linux socket option numbers; SocketOptionName has no member for the user timeout.
    const int IpProtocolTcp = 6;
    const int TcpUserTimeout = 18;

    readonly Uri _uri;
    readonly TimeSpan _timeout;
    readonly int _maxFrameSize;
    readonly HeartbeatOptions _heartbeat;
    readonly TimeProvider _time;
    readonly TcpSendQueue _sends;
    TcpClient? _client;
    TcpFrameReader? _reader;
    bool _disposed;

    /// <summary>Creates a TCP transport.</summary>
    /// <param name="url">Broker endpoint.</param>
    /// <param name="timeout">Connect and send timeout.</param>
    /// <param name="maxFrameSize">Largest frame accepted or produced.</param>
    /// <param name="heartbeat">Socket keepalive settings, or <see langword="null"/> for defaults.</param>
    public TcpTransport(Uri url, TimeSpan timeout, int maxFrameSize, HeartbeatOptions? heartbeat = null)
        : this(url, timeout, maxFrameSize, heartbeat, TimeProvider.System)
    {
    }

    /// <summary>Creates a TCP transport with the supplied timeout clock.</summary>
    /// <param name="url">Broker endpoint.</param>
    /// <param name="timeout">Connect and send timeout.</param>
    /// <param name="maxFrameSize">Largest frame accepted or produced.</param>
    /// <param name="heartbeat">Socket keepalive settings, or <see langword="null"/> for defaults.</param>
    /// <param name="timeProvider">The clock for connect and send timeouts.</param>
    public TcpTransport(Uri url, TimeSpan timeout, int maxFrameSize, HeartbeatOptions? heartbeat, TimeProvider timeProvider)
    {
        ArgumentNullException.ThrowIfNull(url);
        ArgumentNullException.ThrowIfNull(timeProvider);

        if (!url.IsAbsoluteUri || !url.Scheme.Equals("tcp", StringComparison.OrdinalIgnoreCase))
        {
            throw new ArgumentException("TCP transport requires an absolute tcp:// URL.", nameof(url));
        }

        if (url.Port <= 0)
        {
            throw new ArgumentException("TCP transport URL must include a port.", nameof(url));
        }

        if (timeout != Timeout.InfiniteTimeSpan && timeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(timeout), "Timeout must be positive or infinite.");
        }

        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxFrameSize);

        _uri = url;
        _timeout = timeout;
        _maxFrameSize = maxFrameSize;
        _heartbeat = heartbeat ?? new HeartbeatOptions();
        _time = timeProvider;
        _sends = new TcpSendQueue(WriteQueuedAsync);
    }

    internal TcpTransport(Stream stream, Uri url, TimeSpan timeout, int maxFrameSize)
        : this(url, timeout, maxFrameSize) => _reader = new TcpFrameReader(stream, maxFrameSize);

    /// <inheritdoc />
    public string TransportName => nameof(TcpTransport);

    /// <inheritdoc />
    public Uri Url => _uri;

    /// <inheritdoc />
    public async Task ConnectAsync(CancellationToken ct = default)
    {
        if (_client is { Connected: true })
        {
            return;
        }

        using var deadline = new TransportDeadline(_timeout, _time, ct);

        // Disposed in finally unless ownership moves to the transport.
        TcpClient? pending = null;

        try
        {
            pending = new TcpClient { NoDelay = true };
            await pending.ConnectAsync(_uri.Host, _uri.Port, deadline.Token).ConfigureAwait(false);
            ConfigureKeepAlive(pending.Client, _heartbeat);

            var reader = new TcpFrameReader(pending.GetStream(), _maxFrameSize);
            var previousClient = Interlocked.Exchange(ref _client, pending);
            pending = null;
            var previousStream = Interlocked.Exchange(ref _reader, reader)?.Stream;

            if (previousStream is not null)
            {
                await previousStream.DisposeAsync().ConfigureAwait(false);
            }

            previousClient?.Dispose();
        }
        catch (OperationCanceledException exception) when (!ct.IsCancellationRequested)
        {
            throw new TimeoutException($"TCP connect exceeded {_timeout}.", exception);
        }
        finally
        {
            pending?.Dispose();
        }
    }

    /// <inheritdoc />
    /// <remarks>
    /// Cancellation before the frame starts to write leaves the connection open. Cancellation during
    /// the write closes it, because a partial frame cannot be followed by another.
    /// </remarks>
    public Task SendAsync(ReadOnlyMemory<byte> data, CancellationToken ct = default) => SendCoreAsync(data, null, ct, ct);

    Task ITrackedTransport.SendAsync(
        ReadOnlyMemory<byte> data,
        IWriteObserver observer,
        CancellationToken session,
        CancellationToken admission
    ) => SendCoreAsync(data, observer, session, admission);

    async Task SendCoreAsync(
        ReadOnlyMemory<byte> data,
        IWriteObserver? observer,
        CancellationToken session,
        CancellationToken admission
    )
    {
        var frameLength = data.Length;

        if (frameLength > _maxFrameSize)
        {
            throw new ProtocolException($"TCP frame length {frameLength} exceeds max frame size {_maxFrameSize}.");
        }


        if (_sends.Enter(data, observer, session, admission) is { } queued)
        {
            await queued.ConfigureAwait(false);
            return;
        }

        byte[]? buffer = null;
        var wireLength = 0;

        try
        {
            admission.ThrowIfCancellationRequested();
            session.ThrowIfCancellationRequested();
            var stream = EnsureReader(beforeSend: true).Stream;
            wireLength = checked(PrefixSize + frameLength);
            buffer = ArrayPool<byte>.Shared.Rent(wireLength);
            CopyFrame(data.Span, buffer);

            using var deadline = new TransportDeadline(_timeout, _time, session);
            admission.ThrowIfCancellationRequested();
            session.ThrowIfCancellationRequested();
            observer?.WriteStarted();
            await WriteAsync(stream, buffer.AsMemory(0, wireLength), session, deadline.Token).ConfigureAwait(false);
        }
        finally
        {
            if (buffer is not null)
                ReturnCleared(buffer, wireLength);

            _sends.Exit();
        }
    }

    async Task WriteQueuedAsync(List<TcpSendQueue.QueuedSend> sends)
    {
        var stream = EnsureReader(beforeSend: true).Stream;
        var session = sends[0].Session;
        var capacity = 0;

        foreach (var send in sends)
            capacity = checked(capacity + send.WireLength);

        var buffer = ArrayPool<byte>.Shared.Rent(capacity);
        var length = 0;

        try
        {
            using var deadline = new TransportDeadline(_timeout, _time, session);

            foreach (var send in sends)
            {
                if (send.TryCopy(buffer.AsSpan(length)))
                    length += send.WireLength;
            }

            // Admit each frame immediately before writing. If it was withdrawn after
            // copying, close the gap without changing the order of the later frames.
            var offset = 0;
            var written = 0;

            foreach (var send in sends)
            {
                if (!send.Prepared)
                    continue;

                if (send.TryStart())
                {
                    if (offset != written)
                        buffer.AsSpan(offset, send.WireLength).CopyTo(buffer.AsSpan(written));

                    written += send.WireLength;
                }

                offset += send.WireLength;
            }

            if (written > 0)
                await WriteAsync(stream, buffer.AsMemory(0, written), session, deadline.Token).ConfigureAwait(false);
        }
        finally
        {
            ReturnCleared(buffer, length);
        }
    }

    internal static void CopyFrame(ReadOnlySpan<byte> data, Span<byte> destination)
    {
        BinaryPrimitives.WriteUInt32BigEndian(destination, (uint)data.Length);
        data.CopyTo(destination[PrefixSize..]);
    }

    async Task WriteAsync(Stream stream, ReadOnlyMemory<byte> frames, CancellationToken session, CancellationToken deadline)
    {
        try
        {
            await stream.WriteAsync(frames, deadline).ConfigureAwait(false);
        }
        catch (OperationCanceledException exception) when (session.IsCancellationRequested)
        {
            AbortFrameWrite();
            throw new TransportSendCanceledException(exception, session);
        }
        catch (OperationCanceledException exception)
        {
            AbortFrameWrite();
            throw new TimeoutException($"TCP send exceeded {_timeout}.", exception);
        }
    }

    void AbortFrameWrite()
    {
        // A canceled write may already have sent a prefix and part of its frame.
        // Reusing that byte stream would append the next frame to the partial body.
        var stream = Interlocked.Exchange(ref _reader, null)?.Stream;
        var client = Interlocked.Exchange(ref _client, null);

        try
        {
            stream?.Dispose();
        }
        finally
        {
            client?.Dispose();
        }
    }

    /// <inheritdoc />
    public async ValueTask<PooledFrame> ReceiveAsync(CancellationToken ct = default) =>
        await EnsureReader().ReadAsync(ct).ConfigureAwait(false);

    /// <summary>
    /// Returns a rented buffer after zeroing only the bytes that were written, so the cost tracks
    /// the frame size rather than the pool bucket size.
    /// </summary>
    static void ReturnCleared(byte[] buffer, int writtenLength)
    {
        buffer.AsSpan(0, Math.Min(Math.Max(writtenLength, 0), buffer.Length)).Clear();
        ArrayPool<byte>.Shared.Return(buffer);
    }

    /// <inheritdoc />
    /// <remarks>Waits at most two seconds for a write in progress, then drops the connection.</remarks>
    public async Task CloseAsync(CancellationToken ct = default)
    {
        using var deadline = new TransportDeadline(TransportDeadline.CloseTimeout, _time, ct);

        try
        {
            await _sends.EnterForCloseAsync(deadline.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            // A stalled write still holds the lock. Closing its socket ends it.
            AbortFrameWrite();
            return;
        }

        try
        {
            var stream = Interlocked.Exchange(ref _reader, null)?.Stream;
            var client = Interlocked.Exchange(ref _client, null);

            if (stream is not null)
            {
                await stream.DisposeAsync().ConfigureAwait(false);
            }

            client?.Dispose();
        }
        finally
        {
            _sends.Exit();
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

        _sends.FailQueued();
        await CloseAsync().ConfigureAwait(false);
    }

    TcpFrameReader EnsureReader(bool beforeSend = false)
    {
        var client = Volatile.Read(ref _client);
        var reader = Volatile.Read(ref _reader);

        if (reader is null || client is { Connected: false })
        {
            const string message = "Transport is not connected.";
            throw beforeSend ? ConnectionException.BeforeSend(message) : new ConnectionException(message);
        }


        return reader;
    }

    internal static void ConfigureKeepAlive(Socket socket, HeartbeatOptions heartbeat)
    {
        if (!heartbeat.Enabled)
        {
            return;
        }

        socket.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.KeepAlive, true);
        var keepAlive = TcpKeepAlive.From(heartbeat);

        try
        {
            if (keepAlive.IntervalSeconds is { } interval)
            {
                socket.SetSocketOption(SocketOptionLevel.Tcp, SocketOptionName.TcpKeepAliveTime, interval);
                socket.SetSocketOption(SocketOptionLevel.Tcp, SocketOptionName.TcpKeepAliveInterval, interval);
            }

            if (keepAlive.RetryCount is { } retries)
            {
                socket.SetSocketOption(SocketOptionLevel.Tcp, SocketOptionName.TcpKeepAliveRetryCount, retries);
            }

            if (keepAlive.UserTimeoutMilliseconds is { } userTimeout && OperatingSystem.IsLinux())
            {
                // Linux sends no keepalive probes while data is unacknowledged. Without this limit a
                // vanished peer goes unnoticed until retransmission gives up, about 15 minutes.
                socket.SetRawSocketOption(IpProtocolTcp, TcpUserTimeout, BitConverter.GetBytes(userTimeout));
            }
        }
        catch (PlatformNotSupportedException)
        {
            // SO_KEEPALIVE remains enabled when detailed tuning is unavailable.
        }
        catch (SocketException)
        {
            // SO_KEEPALIVE remains enabled when the platform rejects detailed tuning.
        }
    }
}
