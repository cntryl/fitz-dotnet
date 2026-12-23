using Cntryl.Fitz.Connection;

namespace Cntryl.Fitz.Core.Tests.Unit;

// The manual clock never moves here, so nothing can succeed by waiting for a close to time out.
public sealed class LostTransportCleanupTests
{
    [Fact]
    public async Task ShouldReconnectGivenLostTransportNeverFinishesClosingWhenSessionEnds()
    {
        // Arrange
        var releaseClose = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var stalled = new HoldableTransport { OnClose = () => releaseClose.Task };
        await using var restored = new TestQueuedTransport();
        var attempts = 0;
        var lifecycle = new LifecycleProbe();
        await using var connection = new FitzConnection(
            Config(lifecycle),
            () => Interlocked.Increment(ref attempts) == 1 ? stalled : restored,
            new ManualTimeProvider());
        await connection.ConnectAsync();

        // Act
        stalled.Inner.QueueClosed();
        var failure = await Record.ExceptionAsync(() => lifecycle.WaitForAsync("reconnect_succeeded"));
        releaseClose.SetResult();

        // Assert
        Assert.Null(failure);
        Assert.Equal(ConnectionState.Authenticated, connection.State);
        Assert.Equal(2, attempts);
    }

    [Fact]
    public async Task ShouldRetryReconnectGivenFailedAttemptNeverFinishesClosingWhenRestoreFails()
    {
        // Arrange
        var releaseClose = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var first = new TestQueuedTransport();
        await using var stalled = new HoldableTransport { OnClose = () => releaseClose.Task };
        await using var restored = new TestQueuedTransport();
        var attempts = 0;
        var restores = 0;
        var lifecycle = new LifecycleProbe();
        await using var connection = new FitzConnection(
            Config(lifecycle),
            () => Interlocked.Increment(ref attempts) switch { 1 => first, 2 => stalled, _ => restored },
            new ManualTimeProvider());
        using var registration = connection.OnReconnect(_ => Interlocked.Increment(ref restores) == 1
            ? throw new InvalidOperationException("restore failed")
            : ValueTask.CompletedTask);
        await connection.ConnectAsync();

        // Act
        first.QueueClosed();
        var failure = await Record.ExceptionAsync(() => lifecycle.WaitForAsync("reconnect_succeeded"));
        releaseClose.SetResult();

        // Assert
        Assert.Null(failure);
        Assert.Equal(ConnectionState.Authenticated, connection.State);
        Assert.Equal(3, attempts);
    }

    [Fact]
    public async Task ShouldFinishLostTransportGivenCloseStillRunningWhenConnectionCloses()
    {
        // Arrange
        var releaseClose = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var stalled = new HoldableTransport { OnClose = () => releaseClose.Task };
        await using var restored = new TestQueuedTransport();
        var attempts = 0;
        var lifecycle = new LifecycleProbe();
        await using var connection = new FitzConnection(
            Config(lifecycle),
            () => Interlocked.Increment(ref attempts) == 1 ? stalled : restored,
            new ManualTimeProvider());
        await connection.ConnectAsync();
        stalled.Inner.QueueClosed();
        var failure = await Record.ExceptionAsync(() => lifecycle.WaitForAsync("reconnect_succeeded"));

        // Act
        var closing = connection.CloseAsync();
        var closedEarly = closing.IsCompleted;
        releaseClose.SetResult();
        await closing.WaitAsync(TimeSpan.FromSeconds(10));

        // Assert
        Assert.Null(failure);
        Assert.False(closedEarly);
        Assert.True(stalled.Disposed);
    }

    static ClientConfig Config(LifecycleProbe lifecycle) => new(new Uri("ws://queued/ws"))
    {
        Reconnect = new ReconnectOptions(true, MaxAttempts: 3, Backoff: TimeSpan.Zero, MaxBackoff: TimeSpan.Zero),
        Observability = lifecycle.Observability,
    };
}
