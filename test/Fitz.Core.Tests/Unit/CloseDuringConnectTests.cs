namespace Cntryl.Fitz.Core.Tests.Unit;

/// <summary>A closed client runs no more of the caller's code for a connect attempt it interrupted.</summary>
public sealed class CloseDuringConnectTests
{
    static readonly TimeSpan Deadline = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task ShouldWaitForAttemptGivenFactoryStillRunningWhenClientIsClosed()
    {
        // Arrange
        using var release = new ManualResetEventSlim();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var transport = new HoldableTransport();
        var tokens = 0;
        await using var client = new FitzClient(new ClientConfig(new Uri("ws://queued/ws"))
        {
            TransportFactory = _ =>
            {
                entered.TrySetResult();
                release.Wait(Deadline);
                return transport;
            },
            TokenProvider = _ =>
            {
                Interlocked.Increment(ref tokens);
                return ValueTask.FromResult("token");
            },
        });
        var connecting = Task.Run(() => client.ConnectAsync());
        await entered.Task.WaitAsync(Deadline);

        // Act
        var closing = client.CloseAsync();
        var early = await Record.ExceptionAsync(() => closing.WaitAsync(TimeSpan.FromMilliseconds(200)));
        release.Set();
        await closing.WaitAsync(Deadline);
        var disposed = transport.Disposed;
        var error = await Record.ExceptionAsync(() => connecting.WaitAsync(Deadline));

        // Assert
        Assert.IsType<TimeoutException>(early);
        Assert.True(disposed);
        Assert.Equal(0, tokens);
        Assert.NotNull(error);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task ShouldNotWaitForItselfGivenProviderClosesClientWhenConnecting(int closingAttempt)
    {
        // Arrange
        FitzClient? client = null;
        var tokens = 0;
        var closed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var first = new TestQueuedTransport();
        await using var second = new TestQueuedTransport();
        var transports = new Queue<TestQueuedTransport>([first, second]);
        client = new FitzClient(new ClientConfig(new Uri("ws://queued/ws"))
        {
            Timeout = TimeSpan.FromMinutes(1),
            TransportFactory = _ => transports.Dequeue(),
            Reconnect = new ReconnectOptions(Backoff: TimeSpan.Zero, MaxBackoff: TimeSpan.Zero),
            TokenProvider = async _ =>
            {
                if (Interlocked.Increment(ref tokens) == closingAttempt)
                {
                    await client!.CloseAsync(CancellationToken.None);
                    closed.SetResult();
                }

                return "token";
            },
        });

        // Act
        var connecting = Record.ExceptionAsync(() => client.ConnectAsync()).AsTask();

        if (closingAttempt == 2)
        {
            await connecting.WaitAsync(Deadline);
            first.QueueClosed();
        }

        var error = await Record.ExceptionAsync(() => closed.Task.WaitAsync(Deadline));

        // Assert
        Assert.Null(error);
        await client.DisposeAsync();
    }
}
