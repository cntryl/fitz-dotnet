using System.Buffers;
using System.Buffers.Binary;
using System.Net.Sockets;

namespace Cntryl.Fitz;

/// <summary>
/// Connects to a Fitz broker over raw TCP, with socket keepalive when configured.
/// </summary>
public sealed class TcpTransport : ITransport
{
    readonly Uri _uri;
    readonly TimeSpan _timeout;
    readonly int _maxFrameSize;
    readonly HeartbeatOptions _heartbeat;
    readonly TimeProvider _time;
    readonly byte[] _receiveHeaderBuffer = new byte[4];
    readonly SemaphoreSlim _sendLock = new(1, 1);
    TcpClient? _client;
    NetworkStream? _stream;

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
    }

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
            ConfigureKeepAlive(pending.Client);

            var stream = pending.GetStream();
            var previousClient = Interlocked.Exchange(ref _client, pending);
            pending = null;
            var previousStream = Interlocked.Exchange(ref _stream, stream);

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
    public async Task SendAsync(ReadOnlyMemory<byte> data, CancellationToken ct = default)
    {
        var frameLength = data.Length;

        if (frameLength > _maxFrameSize)
        {
            throw new ProtocolException($"TCP frame length {frameLength} exceeds max frame size {_maxFrameSize}.");
        }


        await _sendLock.WaitAsync(ct).ConfigureAwait(false);
        byte[]? frame = null;

        try
        {
            var stream = EnsureStream(beforeSend: true);
            frame = ArrayPool<byte>.Shared.Rent(checked(frameLength + 4));
            BinaryPrimitives.WriteUInt32BigEndian(frame.AsSpan(0, 4), (uint)frameLength);
            data.Span.CopyTo(frame.AsSpan(4, frameLength));

            using var deadline = new TransportDeadline(_timeout, _time, ct);

            try
            {
                await stream.WriteAsync(frame.AsMemory(0, frameLength + 4), deadline.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException exception) when (ct.IsCancellationRequested)
            {
                AbortFrameWrite();
                throw new TransportSendCanceledException(exception, ct);
            }
            catch (OperationCanceledException exception)
            {
                AbortFrameWrite();
                throw new TimeoutException($"TCP send exceeded {_timeout}.", exception);
            }
        }
        finally
        {
            if (frame is not null)
            {
                ReturnCleared(frame, frameLength + 4);
            }

            _sendLock.Release();
        }
    }

    void AbortFrameWrite()
    {
        // A canceled write may already have sent a prefix and part of its frame.
        // Reusing that byte stream would append the next frame to the partial body.
        var stream = Interlocked.Exchange(ref _stream, null);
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
    public async ValueTask<PooledFrame> ReceiveAsync(CancellationToken ct = default)
    {
        var stream = EnsureStream();

        var headerRead = await ReadExactOrClosedAsync(stream, _receiveHeaderBuffer.AsMemory(), ct).ConfigureAwait(false);

        if (headerRead == 0)
        {
            return PooledFrame.Closed;
        }


        var encodedFrameLength = BinaryPrimitives.ReadUInt32BigEndian(_receiveHeaderBuffer);

        if (encodedFrameLength > int.MaxValue)
        {
            throw new ProtocolException($"TCP frame length {encodedFrameLength} cannot be represented by this client.");
        }


        var frameLength = (int)encodedFrameLength;

        if (frameLength == 0)
        {
            return PooledFrame.Empty;
        }


        if (frameLength > _maxFrameSize)
        {
            throw new ProtocolException($"TCP frame length {frameLength} exceeds max frame size {_maxFrameSize}.");
        }

        var payload = ArrayPool<byte>.Shared.Rent(frameLength);
        var ownsPayload = true;

        try
        {
            var payloadRead = await ReadExactOrClosedAsync(stream, payload.AsMemory(0, frameLength), ct).ConfigureAwait(false);

            if (payloadRead == 0)
            {
                return PooledFrame.Closed;
            }


            var frame = PooledFrame.FromRentedBuffer(payload, frameLength);
            ownsPayload = false;
            return frame;
        }
        finally
        {
            if (ownsPayload)
            {
                ReturnCleared(payload, frameLength);
            }
        }
    }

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
    public async Task CloseAsync(CancellationToken ct = default)
    {
        await _sendLock.WaitAsync(ct).ConfigureAwait(false);

        try
        {
            var stream = Interlocked.Exchange(ref _stream, null);
            var client = Interlocked.Exchange(ref _client, null);

            if (stream is not null)
            {
                await stream.DisposeAsync().ConfigureAwait(false);
            }

            client?.Dispose();
        }
        finally
        {
            _sendLock.Release();
        }
    }

    /// <summary>Closes the connection and releases transport resources.</summary>
    /// <returns>A task that completes once cleanup finishes.</returns>
    public async ValueTask DisposeAsync()
    {
        await CloseAsync().ConfigureAwait(false);
        _sendLock.Dispose();
    }

    static async Task<int> ReadExactOrClosedAsync(NetworkStream stream, Memory<byte> buffer, CancellationToken ct)
    {
        var totalRead = 0;

        while (totalRead < buffer.Length)
        {
            var bytesRead = await stream.ReadAsync(buffer[totalRead..], ct).ConfigureAwait(false);

            if (bytesRead == 0)
            {
                if (totalRead > 0)
                {
                    throw new EndOfStreamException("Connection closed in the middle of a frame.");
                }

                return 0;
            }


            totalRead += bytesRead;
        }


        return totalRead;
    }

    NetworkStream EnsureStream(bool beforeSend = false)
    {
        var stream = Volatile.Read(ref _stream);
        var client = Volatile.Read(ref _client);

        if (stream is null || client is null || !client.Connected)
        {
            const string message = "Transport is not connected.";
            throw beforeSend ? ConnectionException.BeforeSend(message) : new ConnectionException(message);
        }


        return stream;
    }

    void ConfigureKeepAlive(Socket socket)
    {
        if (!_heartbeat.Enabled)
        {
            return;
        }

        socket.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.KeepAlive, true);
        var interval = _heartbeat.Interval ?? TimeSpan.FromSeconds(10);
        var timeout = _heartbeat.Timeout ?? TimeSpan.FromSeconds(30);

        try
        {
            socket.SetSocketOption(SocketOptionLevel.Tcp, SocketOptionName.TcpKeepAliveTime,
                Math.Max(1, checked((int)Math.Ceiling(interval.TotalSeconds))));
            socket.SetSocketOption(SocketOptionLevel.Tcp, SocketOptionName.TcpKeepAliveInterval,
                Math.Max(1, checked((int)Math.Ceiling(interval.TotalSeconds))));
            socket.SetSocketOption(SocketOptionLevel.Tcp, SocketOptionName.TcpKeepAliveRetryCount,
                Math.Max(1, checked((int)Math.Ceiling(timeout.TotalSeconds / interval.TotalSeconds))));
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
