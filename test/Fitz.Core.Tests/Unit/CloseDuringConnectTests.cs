namespace Cntryl.Fitz.Core.Tests.Unit;

/// <summary>A closed client runs no more of the caller's code for a connect attempt it interrupted.</summary>
public sealed class CloseDuringConnectTests
{
    static readonly TimeSpan Deadline = TimeSpan.FromSeconds(10);
    // Shorter than the timeout that would end the wait in the end.
    static readonly TimeSpan Prompt = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task ShouldNotLeaveFailureUnobservedGivenCallerHasLeftWhenAttemptFails()
    {
        // Arrange
        var message = $"provider {Guid.NewGuid()}";
        var unobserved = 0;
        EventHandler<UnobservedTaskExceptionEventArgs> count = (_, args) =>
        {
            if (args.Exception.ToString().Contains(message, StringComparison.Ordinal))
                Interlocked.Increment(ref unobserved);
        };
        TaskScheduler.UnobservedTaskException += count;

        // Act
        for (var i = 0; i < 20; i++)
            await FailAfterCallerLeftAsync(message);

        for (var i = 0; i < 3; i++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
        }

        TaskScheduler.UnobservedTaskException -= count;

        // Assert
        Assert.Equal(0, unobserved);
    }

    static async Task FailAfterCallerLeftAsync(string message)
    {
        await using var transport = new TestQueuedTransport();
        var asked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var client = new FitzClient(new ClientConfig(transport.Url)
        {
            TransportFactory = _ => transport,
            TokenProvider = async ct =>
            {
                asked.SetResult();
                await Task.Delay(Timeout.Infinite, ct).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                throw new InvalidOperationException(message);
            },
            Reconnect = new ReconnectOptions(false),
        });
        using var caller = new CancellationTokenSource();
        var connecting = client.ConnectAsync(caller.Token);
        await asked.Task.WaitAsync(TimeSpan.FromSeconds(10), CancellationToken.None);
        await caller.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => connecting);
    }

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
    public async Task ShouldNotWaitForItselfGivenProviderClosesClientWhenAlreadyClosing(int closingAttempt)
    {
        // Arrange
        FitzClient? client = null;
        var tokens = 0;
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var first = new TestQueuedTransport();
        await using var second = new TestQueuedTransport();
        var transports = new Queue<TestQueuedTransport>([first, second]);
        client = new FitzClient(new ClientConfig(new Uri("ws://queued/ws"))
        {
            Timeout = Prompt * 2,
            TransportFactory = _ => transports.Dequeue(),
            Reconnect = new ReconnectOptions(Backoff: TimeSpan.Zero, MaxBackoff: TimeSpan.Zero),
            TokenProvider = async ct =>
            {
                if (Interlocked.Increment(ref tokens) != closingAttempt)
                    return "token";

                entered.SetResult();
                _ = await Record.ExceptionAsync(() => Task.Delay(Timeout.Infinite, ct));
                await client!.CloseAsync(CancellationToken.None);
                return "token";
            },
        });
        var connecting = Record.ExceptionAsync(() => client.ConnectAsync()).AsTask();

        if (closingAttempt == 2)
        {
            await connecting.WaitAsync(Deadline);
            first.QueueClosed();
        }

        await entered.Task.WaitAsync(Deadline);

        // Act
        var error = await Record.ExceptionAsync(() => client.CloseAsync().WaitAsync(Prompt));

        // Assert
        await connecting.WaitAsync(Prompt * 4);
        await client.DisposeAsync();
        Assert.Null(error);
    }

    [Fact]
    public async Task ShouldStopWaitingGivenNoTimeoutAndStuckProviderWhenClientIsClosed()
    {
        // Arrange
        var time = new ManualTimeProvider();
        await using var transport = new TestQueuedTransport();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var token = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var client = new FitzClient(new ClientConfig(transport.Url)
        {
            Timeout = Timeout.InfiniteTimeSpan,
            TransportFactory = _ => transport,
            TokenProvider = _ =>
            {
                entered.SetResult();
                return new ValueTask<string>(token.Task);
            },
        }, time);
        var connecting = Record.ExceptionAsync(() => client.ConnectAsync()).AsTask();
        await entered.Task.WaitAsync(Deadline);

        // Act
        var closing = client.CloseAsync();
        var error = await Record.ExceptionAsync(async () =>
        {
            await time.WaitForTimerAsync(TimeSpan.FromSeconds(30)).WaitAsync(Prompt);
            time.Advance(TimeSpan.FromSeconds(30));
            await closing.WaitAsync(Prompt);
        });

        // Assert
        token.SetResult("token");
        await connecting.WaitAsync(Deadline);
        Assert.Null(error);
    }

    [Fact]
    public async Task ShouldNotOpenTransportGivenProviderClosesClientWhenConnecting()
    {
        // Arrange
        FitzClient? client = null;
        var opened = 0;
        await using var transport = new HoldableTransport
        {
            OnConnect = () =>
            {
                Interlocked.Increment(ref opened);
                return Task.CompletedTask;
            },
        };
        client = new FitzClient(new ClientConfig(transport.Url)
        {
            TransportFactory = _ => transport,
            TokenProvider = async _ =>
            {
                await client!.CloseAsync(CancellationToken.None);
                return "token";
            },
        });

        // Act
        var error = await Record.ExceptionAsync(() => client.ConnectAsync().WaitAsync(Deadline));

        // Assert
        Assert.NotNull(error);
        Assert.Equal(0, opened);
        await client.DisposeAsync();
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
