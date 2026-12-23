using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class ReconnectRejectionTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ShouldEndReconnectGivenRejectedTokenWhenConnectionIsRestored(bool connectWriteFails)
    {
        // Arrange
        await using var established = new TestQueuedTransport();
        var rejectionHandled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var rejecting = new HoldableTransport
        {
            OnSend = async () =>
            {
                if (!connectWriteFails)
                    return;

                await rejectionHandled.Task;
                throw new IOException("write failed");
            },
            OnClose = () =>
            {
                rejectionHandled.TrySetResult();
                return Task.CompletedTask;
            },
        };
        rejecting.Inner.AutoHello = false;
        rejecting.Inner.QueueIncomingFrame(HandshakeFrames.Rejected(1, "token expired"));
        await using var unexpected = new TestQueuedTransport();
        var attempts = 0;
        var lifecycle = new LifecycleProbe();
        await using var connection = new FitzConnection(
            new ClientConfig(new Uri("ws://queued/ws"))
            {
                Timeout = TimeSpan.FromSeconds(5),
                Reconnect = new ReconnectOptions(true, MaxAttempts: 3, Backoff: TimeSpan.Zero, MaxBackoff: TimeSpan.Zero),
                Observability = lifecycle.Observability,
            },
            () => Interlocked.Increment(ref attempts) switch { 1 => established, 2 => rejecting, _ => unexpected });
        await connection.ConnectAsync();

        // Act
        established.QueueClosed();
        await lifecycle.WaitForAsync("connection_lost");
        var waiting = await Record.ExceptionAsync(() => connection.WaitUntilReadyAsync(TimeSpan.FromSeconds(5)));
        var later = await Record.ExceptionAsync(() => connection.RequestAsync(MessageTypes.KvGet, new byte[] { 1 }).AsTask());

        // Assert
        Assert.IsType<AuthenticationException>(waiting);
        Assert.IsType<AuthenticationException>(later);
        await lifecycle.WaitForAsync("auth_rejected");
        Assert.Equal(ConnectionState.Closed, connection.State);
        Assert.Equal(2, attempts);
    }
}
