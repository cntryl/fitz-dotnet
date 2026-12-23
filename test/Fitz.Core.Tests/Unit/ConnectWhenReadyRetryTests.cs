namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class ConnectWhenReadyRetryTests
{
    static readonly Uri Url = new("ws://queued/ws");

    [Fact]
    public async Task ShouldRetryGivenHelloTimeoutWhenDeadlineAllowsAnotherAttempt()
    {
        // Arrange
        var time = new ManualTimeProvider();
        var helloTimeout = TimeSpan.FromSeconds(5);
        var backoff = TimeSpan.FromSeconds(1);
        await using var silent = new TestQueuedTransport { AutoHello = false };
        await using var answering = new TestQueuedTransport();
        var attempts = 0;
        await using var client = new FitzClient(
            new ClientConfig(Url)
            {
                Timeout = helloTimeout,
                TransportFactory = _ => Interlocked.Increment(ref attempts) == 1 ? silent : answering,
            },
            time);
        var connecting = client.ConnectWhenReadyAsync(new ConnectWhenReadyOptions(
            Timeout: TimeSpan.FromMinutes(1),
            Backoff: backoff,
            MaxBackoff: backoff));

        // Act
        await time.WaitForTimerAsync(helloTimeout);
        time.Advance(helloTimeout);
        await Task.WhenAny(connecting, time.WaitForTimerAsync(backoff));
        time.Advance(backoff);
        var failure = await Record.ExceptionAsync(() => connecting.WaitAsync(TimeSpan.FromSeconds(10)));

        // Assert
        Assert.Null(failure);
        Assert.True(client.IsConnected);
        Assert.Equal(2, attempts);
    }

    [Fact]
    public async Task ShouldKeepRetryingGivenInfiniteMaxBackoffWhenDialsFail()
    {
        // Arrange
        await using var answering = new TestQueuedTransport();
        var attempts = 0;
        await using var client = new FitzClient(new ClientConfig(Url)
        {
            TransportFactory = _ => Interlocked.Increment(ref attempts) <= 3
                ? new HoldableTransport { OnConnect = () => Task.FromException(new IOException("dial failed")) }
                : answering,
        });

        // Act
        var failure = await Record.ExceptionAsync(() => client.ConnectWhenReadyAsync(new ConnectWhenReadyOptions(
            Timeout: TimeSpan.FromSeconds(5),
            Backoff: TimeSpan.FromMilliseconds(1),
            MaxBackoff: Timeout.InfiniteTimeSpan)));

        // Assert
        Assert.Null(failure);
        Assert.True(client.IsConnected);
        Assert.Equal(4, attempts);
    }
}
