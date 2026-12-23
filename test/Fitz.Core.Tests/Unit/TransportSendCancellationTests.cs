using System.Net;
using System.Net.Sockets;
using System.Net.WebSockets;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class TransportSendCancellationTests
{
    static readonly TimeSpan Limit = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task ShouldKeepConnectionUsableGivenCancellationAfterSendLockWhenTcpFrameIsNotWritten()
    {
        // Arrange
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        var time = new TimerHookTimeProvider();
        await using var transport = new TcpTransport(
            new Uri($"tcp://127.0.0.1:{port}"), TimeSpan.FromMinutes(1), 1024, null, time);
        var accepted = listener.AcceptTcpClientAsync();
        await transport.ConnectAsync();
        using var server = await accepted;
        using var caller = new CancellationTokenSource();

        // The send deadline is armed while the sender holds the lock and before it writes.
        time.OnTimer = caller.Cancel;

        // Act
        var canceled = await Record.ExceptionAsync(() => transport.SendAsync("canceled"u8.ToArray(), caller.Token));
        time.OnTimer = null;
        var next = await Record.ExceptionAsync(() => transport.SendAsync("next"u8.ToArray()));

        // Assert
        Assert.IsAssignableFrom<OperationCanceledException>(canceled);
        Assert.IsNotType<TransportSendCanceledException>(canceled);
        Assert.Null(next);
        var received = new byte[8];
        await server.GetStream().ReadExactlyAsync(received).AsTask().WaitAsync(Limit);
        Assert.Equal("\0\0\0\u0004next"u8.ToArray(), received);
    }

    [Fact]
    public async Task ShouldReturnToCallerAndServeOthersGivenCancellationWhenWebSocketWriteStalls()
    {
        // Arrange
        using var socket = new GatedWebSocket();
        await using var transport = new WebSocketTransport(socket, new Uri("ws://localhost/ws"), Timeout.InfiniteTimeSpan, 1024);
        using var caller = new CancellationTokenSource();
        var stalled = transport.SendAsync("stalled"u8.ToArray(), caller.Token);
        var queued = transport.SendAsync("queued"u8.ToArray());

        // Act
        await caller.CancelAsync();
        var canceled = await Record.ExceptionAsync(() => stalled.WaitAsync(Limit));
        var stateAfterCancel = socket.State;
        socket.Release.SetResult();
        var other = await Record.ExceptionAsync(() => queued.WaitAsync(Limit));

        // Assert
        Assert.IsAssignableFrom<OperationCanceledException>(canceled);
        Assert.Equal(WebSocketState.Open, stateAfterCancel);
        Assert.Null(other);
        Assert.Equal(["stalled", "queued"], socket.Sent);
    }

    [Fact]
    public async Task ShouldWriteOriginalFrameGivenBufferReusedAfterCancellationWhenWebSocketWriteStalls()
    {
        // Arrange
        using var socket = new GatedWebSocket();
        await using var transport = new WebSocketTransport(socket, new Uri("ws://localhost/ws"), Timeout.InfiniteTimeSpan, 1024);
        using var caller = new CancellationTokenSource();
        var frame = "original"u8.ToArray();
        var stalled = transport.SendAsync(frame, caller.Token);
        await caller.CancelAsync();
        await Record.ExceptionAsync(() => stalled.WaitAsync(Limit));

        // Act
        // The send has completed for its caller, so the caller owns this memory again.
        frame.AsSpan().Fill((byte)'x');
        socket.Release.SetResult();
        var next = await Record.ExceptionAsync(() => transport.SendAsync("next"u8.ToArray()).WaitAsync(Limit));

        // Assert
        Assert.Null(next);
        Assert.Equal(["original", "next"], socket.Sent);
    }

    [Fact]
    public async Task ShouldAbortSocketGivenAbandonedWriteWhenSendDeadlineExpires()
    {
        // Arrange
        using var socket = new GatedWebSocket();
        var time = new ManualTimeProvider();
        var timeout = TimeSpan.FromMinutes(1);
        await using var transport = new WebSocketTransport(socket, new Uri("ws://localhost/ws"), timeout, 1024, time);
        using var caller = new CancellationTokenSource();
        var stalled = transport.SendAsync("stalled"u8.ToArray(), caller.Token);
        await caller.CancelAsync();
        await Record.ExceptionAsync(() => stalled.WaitAsync(Limit));
        var stateAfterCancel = socket.State;

        // Act
        time.Advance(timeout);
        await socket.Aborted.Task.WaitAsync(Limit);

        // Assert
        Assert.Equal(WebSocketState.Open, stateAfterCancel);
        Assert.Empty(socket.Sent);
    }

    [Fact]
    public async Task ShouldAbortSocketGivenAbandonedWriteWhenNativeSendFails()
    {
        // Arrange
        using var socket = new GatedWebSocket();
        await using var transport = new WebSocketTransport(socket, new Uri("ws://localhost/ws"), Timeout.InfiniteTimeSpan, 1024);
        using var caller = new CancellationTokenSource();
        var stalled = transport.SendAsync("stalled"u8.ToArray(), caller.Token);
        await caller.CancelAsync();
        await Record.ExceptionAsync(() => stalled.WaitAsync(Limit));
        var stateAfterCancel = socket.State;

        // Act
        socket.Release.SetException(new WebSocketException(WebSocketError.ConnectionClosedPrematurely));
        await socket.Aborted.Task.WaitAsync(Limit);

        // Assert
        Assert.Equal(WebSocketState.Open, stateAfterCancel);
        Assert.Empty(socket.Sent);
    }

    /// <summary>Runs a callback whenever code under test creates a timer.</summary>
    sealed class TimerHookTimeProvider : TimeProvider
    {
        internal Action? OnTimer { get; set; }

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            OnTimer?.Invoke();
            return TimeProvider.System.CreateTimer(callback, state, dueTime, period);
        }
    }
}
