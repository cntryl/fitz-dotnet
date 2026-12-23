using System.Net;
using System.Net.Sockets;
using System.Net.WebSockets;
using Cntryl.Fitz.Connection;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class TrackedTransportTests
{
    static readonly TimeSpan Limit = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task ShouldKeepConnectionUsableGivenAdmissionCanceledWhenTcpFrameHasNotStarted()
    {
        // Arrange
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        await using var transport = new TcpTransport(ListenerUrl(listener), TimeSpan.FromMinutes(1), 1024);
        var accepted = listener.AcceptTcpClientAsync();
        await transport.ConnectAsync();
        using var server = await accepted;
        using var caller = new CancellationTokenSource();
        await caller.CancelAsync();
        var observer = new RecordingWriteObserver();

        // Act
        var canceled = await Record.ExceptionAsync(() => ((ITrackedTransport)transport).SendAsync(
            "canceled"u8.ToArray(), observer, CancellationToken.None, caller.Token));
        await transport.SendAsync("next"u8.ToArray());

        // Assert
        Assert.IsAssignableFrom<OperationCanceledException>(canceled);
        Assert.IsNotType<TransportSendCanceledException>(canceled);
        Assert.Equal(0, observer.Starts);
        var received = new byte[8];
        await server.GetStream().ReadExactlyAsync(received).AsTask().WaitAsync(Limit);
        Assert.Equal("\0\0\0\u0004next"u8.ToArray(), received);
    }

    [Fact]
    public async Task ShouldFinishFrameGivenAdmissionCanceledWhenTcpWriteHasStarted()
    {
        // Arrange
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        await using var transport = new TcpTransport(ListenerUrl(listener), TimeSpan.FromMinutes(1), 1024);
        var accepted = listener.AcceptTcpClientAsync();
        await transport.ConnectAsync();
        using var server = await accepted;
        using var caller = new CancellationTokenSource();
        var observer = new RecordingWriteObserver(caller.Cancel);

        // Act
        await ((ITrackedTransport)transport).SendAsync(
            "sent"u8.ToArray(), observer, CancellationToken.None, caller.Token).WaitAsync(Limit);

        // Assert
        Assert.Equal(1, observer.Starts);
        var received = new byte[8];
        await server.GetStream().ReadExactlyAsync(received).AsTask().WaitAsync(Limit);
        Assert.Equal("\0\0\0\u0004sent"u8.ToArray(), received);
    }

    [Fact]
    public async Task ShouldCloseConnectionGivenSessionEndsWhenTcpFrameIsPartlyWritten()
    {
        // Arrange
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();

        var frame = new byte[StalledWrite.FrameSize];
        await using var transport = new TcpTransport(ListenerUrl(listener), Timeout.InfiniteTimeSpan, frame.Length);
        var accepted = listener.AcceptTcpClientAsync();
        await transport.ConnectAsync();
        using var server = await accepted;
        using var session = new CancellationTokenSource();
        var observer = new RecordingWriteObserver();
        var partial = await StalledWrite.StartAsync(() =>
        {
            observer = new RecordingWriteObserver();
            return ((ITrackedTransport)transport).SendAsync(frame, observer, session.Token, CancellationToken.None);
        });

        // Act
        await session.CancelAsync();
        var ended = await Record.ExceptionAsync(() => partial.WaitAsync(Limit));
        var next = await Record.ExceptionAsync(() => transport.SendAsync("next"u8.ToArray()).WaitAsync(Limit));

        // Assert
        Assert.IsType<TransportSendCanceledException>(ended);
        Assert.Equal(1, observer.Starts);
        Assert.True(FitzRequestOutcome.WasNotSent(Assert.IsType<ConnectionException>(next)));
    }

    [Fact]
    public async Task ShouldReportFailureGivenStartedWebSocketWriteWhenNativeSendFails()
    {
        // Arrange
        using var socket = new GatedWebSocket();
        await using var transport = new WebSocketTransport(socket, new Uri("ws://localhost/ws"), Timeout.InfiniteTimeSpan, 1024);
        using var caller = new CancellationTokenSource();
        var observer = new RecordingWriteObserver();
        var sending = ((ITrackedTransport)transport).SendAsync(
            "frame"u8.ToArray(), observer, CancellationToken.None, caller.Token);
        await caller.CancelAsync();
        var completedByCancellation = sending.IsCompleted;

        // Act
        socket.Release.SetException(new WebSocketException(WebSocketError.ConnectionClosedPrematurely));
        var error = await Record.ExceptionAsync(() => sending.WaitAsync(Limit));

        // Assert
        Assert.False(completedByCancellation);
        Assert.Equal(1, observer.Starts);
        Assert.IsType<WebSocketException>(error);
        Assert.Equal(WebSocketState.Aborted, socket.State);
    }

    static Uri ListenerUrl(TcpListener listener) => new($"tcp://127.0.0.1:{((IPEndPoint)listener.LocalEndpoint).Port}");
}
