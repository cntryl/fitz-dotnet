using System.Net;
using System.Net.Sockets;
using System.Net.WebSockets;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class TransportCloseTests
{
    static readonly TimeSpan CloseLimit = TimeSpan.FromSeconds(2);
    static readonly TimeSpan Limit = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task ShouldFinishDisposeGivenPeerThatNeverAnswersCloseWhenWebSocketIsOpen()
    {
        // Arrange
        using var socket = new GatedWebSocket { AnswersClose = false };
        var time = new ManualTimeProvider();
        var transport = new WebSocketTransport(socket, new Uri("ws://localhost/ws"), Timeout.InfiniteTimeSpan, 1024, time);

        // Act
        var disposing = transport.DisposeAsync().AsTask();
        await time.WaitForTimerAsync(CloseLimit);
        var completedEarly = disposing.IsCompleted;
        time.Advance(CloseLimit);
        var error = await Record.ExceptionAsync(() => disposing.WaitAsync(Limit));

        // Assert
        Assert.False(completedEarly);
        Assert.Null(error);
        Assert.Equal(WebSocketState.Aborted, socket.State);
    }

    [Fact]
    public async Task ShouldReportCancellationGivenCallerTokenWhenClosingWebSocket()
    {
        // Arrange
        using var socket = new GatedWebSocket { AnswersClose = false };
        await using var transport = new WebSocketTransport(socket, new Uri("ws://localhost/ws"), Timeout.InfiniteTimeSpan, 1024);
        using var caller = new CancellationTokenSource();
        var closing = transport.CloseAsync(caller.Token);

        // Act
        await caller.CancelAsync();
        var error = await Record.ExceptionAsync(() => closing.WaitAsync(Limit));

        // Assert
        Assert.IsAssignableFrom<OperationCanceledException>(error);
        Assert.Equal(WebSocketState.Aborted, socket.State);
    }

    [Fact]
    public async Task ShouldFailQueuedSendsAndEndStalledWriteGivenDisposeWhenWebSocketWriteStalls()
    {
        // Arrange
        using var socket = new GatedWebSocket();
        var time = new ManualTimeProvider();
        var transport = new WebSocketTransport(socket, new Uri("ws://localhost/ws"), Timeout.InfiniteTimeSpan, 1024, time);
        var stalled = transport.SendAsync("stalled"u8.ToArray());
        var queued = transport.SendAsync("queued"u8.ToArray());
        var last = transport.SendAsync("last"u8.ToArray());

        // Act
        var disposing = transport.DisposeAsync().AsTask();

        // Assert
        await AssertNotSentAsync(queued);
        await AssertNotSentAsync(last);
        Assert.False(stalled.IsCompleted);
        await time.WaitForTimerAsync(CloseLimit);
        time.Advance(CloseLimit);
        await AssertUncertainAsync(stalled);
        await disposing.WaitAsync(Limit);
        Assert.Empty(socket.Sent);
    }

    [Fact]
    public async Task ShouldFailQueuedSendsAndEndStalledWriteGivenDisposeWhenTcpWriteStalls()
    {
        // Arrange
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        var time = new ManualTimeProvider();

        // The peer never reads, and no socket buffers this much, so the write cannot finish.
        var frame = new byte[64 * 1024 * 1024];
        var transport = new TcpTransport(
            new Uri($"tcp://127.0.0.1:{port}"), Timeout.InfiniteTimeSpan, frame.Length, null, time);
        var accepted = listener.AcceptTcpClientAsync();
        await transport.ConnectAsync();
        using var server = await accepted;
        var stalled = transport.SendAsync(frame);
        var queued = transport.SendAsync("queued"u8.ToArray());
        var last = transport.SendAsync("last"u8.ToArray());

        // Act
        var disposing = transport.DisposeAsync().AsTask();

        // Assert
        await AssertNotSentAsync(queued);
        await AssertNotSentAsync(last);
        Assert.False(stalled.IsCompleted);
        await time.WaitForTimerAsync(CloseLimit);
        time.Advance(CloseLimit);
        await AssertUncertainAsync(stalled);
        await disposing.WaitAsync(Limit);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ShouldReportUnsentFrameGivenDisposedTransportWhenSending(bool webSocket)
    {
        // Arrange
        using var socket = new GatedWebSocket();
        ITransport transport = webSocket
            ? new WebSocketTransport(socket, new Uri("ws://localhost/ws"), Timeout.InfiniteTimeSpan, 1024)
            : new TcpTransport(new Uri("tcp://localhost:4191"), Timeout.InfiniteTimeSpan, 1024);
        await transport.DisposeAsync();

        // Act
        var late = transport.SendAsync("late"u8.ToArray());

        // Assert
        await AssertNotSentAsync(late);
    }

    static async Task AssertNotSentAsync(Task send)
    {
        var error = await Record.ExceptionAsync(() => send.WaitAsync(Limit));
        Assert.True(FitzRequestOutcome.WasNotSent(Assert.IsType<ConnectionException>(error)));
    }

    static async Task AssertUncertainAsync(Task send)
    {
        var error = await Record.ExceptionAsync(() => send.WaitAsync(Limit));
        Assert.NotNull(error);
        Assert.IsNotType<TimeoutException>(error);
        Assert.False(FitzRequestOutcome.WasNotSent(error));
    }
}
