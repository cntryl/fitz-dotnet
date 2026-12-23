using Cntryl.Fitz.Connection;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class ConnectAttemptRecoveryTests
{
    static readonly TimeSpan Limit = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task ShouldDialAgainGivenFailedManualConnectWhenReconnectHasStopped()
    {
        // Arrange
        await using var first = new TestQueuedTransport();
        await using var restored = new TestQueuedTransport();
        var attempts = 0;
        var lifecycle = new LifecycleProbe();
        await using var connection = new FitzConnection(
            Config(lifecycle),
            () => Interlocked.Increment(ref attempts) switch { 1 => first, 2 or 3 => FailingDial(), _ => restored });
        await connection.ConnectAsync();
        first.QueueClosed();
        await WaitUntilReconnectStopsAsync(connection, lifecycle);
        var manualFailure = await Record.ExceptionAsync(() => connection.ConnectAsync());

        // Act
        var failure = await Record.ExceptionAsync(() => connection.ConnectAsync());

        // Assert
        Assert.IsType<IOException>(manualFailure);
        Assert.Null(failure);
        Assert.Equal(ConnectionState.Authenticated, connection.State);
        Assert.Equal(4, attempts);
    }

    [Fact]
    public async Task ShouldCallFactoryAgainGivenFactoryThrewOnceWhenConnecting()
    {
        // Arrange
        await using var transport = new TestQueuedTransport();
        var attempts = 0;
        await using var connection = new FitzConnection(
            Config(new LifecycleProbe()),
            () => Interlocked.Increment(ref attempts) == 1
                ? throw new InvalidOperationException("endpoint lookup failed")
                : transport);
        var factoryFailure = await Record.ExceptionAsync(() => connection.ConnectAsync());

        // Act
        var failure = await Record.ExceptionAsync(() => connection.ConnectAsync());

        // Assert
        Assert.IsType<InvalidOperationException>(factoryFailure);
        Assert.Null(failure);
        Assert.Equal(ConnectionState.Authenticated, connection.State);
        Assert.Equal(2, attempts);
    }

    [Fact]
    public async Task ShouldKeepLiveSessionGivenInterruptedManualConnectWhenItFailsLate()
    {
        // Arrange
        var writing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseWrite = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var first = new TestQueuedTransport();
        await using var interrupted = new HoldableTransport
        {
            OnSend = async () =>
            {
                writing.TrySetResult();
                await releaseWrite.Task;
                throw new IOException("write failed");
            },
        };
        await using var live = new TestQueuedTransport();
        var attempts = 0;
        var lifecycle = new LifecycleProbe();
        await using var connection = new FitzConnection(
            Config(lifecycle),
            () => Interlocked.Increment(ref attempts) switch
            {
                1 => first,
                2 => FailingDial(yieldFirst: true),
                3 => interrupted,
                _ => live,
            });
        await connection.ConnectAsync();
        first.QueueClosed();
        await WaitUntilReconnectStopsAsync(connection, lifecycle);
        var manual = connection.ConnectAsync();
        await writing.Task.WaitAsync(Limit);
        interrupted.Inner.QueueClosed();
        await lifecycle.WaitForAsync("connection_lost", occurrence: 2);

        // If the loss started another attempt beside the manual one, that attempt has a session once
        // this returns. If it did not, this fails at once.
        _ = await Record.ExceptionAsync(() => connection.WaitUntilReadyAsync(Limit));

        // Act
        releaseWrite.SetResult();
        var manualFailure = await Record.ExceptionAsync(() => manual);
        var failure = await Record.ExceptionAsync(() => connection.ConnectAsync());

        // Assert
        Assert.NotNull(manualFailure);
        Assert.Null(failure);
        Assert.Equal(ConnectionState.Authenticated, connection.State);
        Assert.Equal(4, attempts);
    }

    [Fact]
    public async Task ShouldReconnectGivenEarlierLoopEndedImmediatelyWhenSessionIsLostAgain()
    {
        // Arrange
        await using var first = new TestQueuedTransport();
        await using var second = new TestQueuedTransport();
        await using var restored = new TestQueuedTransport();
        var attempts = 0;
        var lifecycle = new LifecycleProbe();
        await using var connection = new FitzConnection(
            Config(lifecycle),
            () => Interlocked.Increment(ref attempts) switch { 1 => first, 2 => FailingDial(), 3 => second, _ => restored });
        await connection.ConnectAsync();
        first.QueueClosed();
        await WaitUntilReconnectStopsAsync(connection, lifecycle);
        await connection.ConnectAsync();

        // Act
        second.QueueClosed();
        await lifecycle.WaitForAsync("connection_lost", occurrence: 2);
        var failure = await Record.ExceptionAsync(() => connection.WaitUntilReadyAsync(TimeSpan.FromSeconds(5)));

        // Assert
        Assert.Null(failure);
        Assert.Equal(4, attempts);
    }

    [Fact]
    public async Task ShouldReconnectGivenEarlierAttemptStillReportingSuccessWhenItsSessionIsLost()
    {
        // Arrange
        var reporting = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var connectSent = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var finishReporting = new ManualResetEventSlim();
        await using var first = new TestQueuedTransport();
        await using var restored = new TestQueuedTransport { AutoHello = false, AfterSend = _ => connectSent.TrySetResult() };
        var attempts = 0;
        var lifecycle = new LifecycleProbe
        {
            OnEvent = name =>
            {
                if (!string.Equals(name, "connect_succeeded", StringComparison.Ordinal))
                    return;

                reporting.TrySetResult();
                finishReporting.Wait(TimeSpan.FromSeconds(30));
            },
        };
        await using var connection = new FitzConnection(
            Config(lifecycle),
            () => Interlocked.Increment(ref attempts) == 1 ? first : restored);

        // On the pool, because the callback holds the thread that finishes the attempt.
        var connecting = Task.Run(() => connection.ConnectAsync());
        await reporting.Task.WaitAsync(Limit);
        first.QueueClosed();
        await connectSent.Task.WaitAsync(Limit);

        // Act
        finishReporting.Set();
        await connecting;
        restored.QueueIncomingFrame(ConnectionNegotiationTests.HelloFrame());
        var failure = await Record.ExceptionAsync(() => connection.WaitUntilReadyAsync(Limit));

        // Assert
        Assert.Null(failure);
        Assert.Equal(2, attempts);
    }

    [Theory]
    [InlineData("connect_start")]
    [InlineData("reconnect_start")]
    public async Task ShouldLetAnotherThreadReadStateGivenLifecycleCallbackWhenAttemptStarts(string callback)
    {
        // Arrange
        await using var first = new TestQueuedTransport();
        await using var second = new TestQueuedTransport();
        var stateWasReadable = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        FitzConnection? target = null;
        var attempts = 0;
        var lifecycle = new LifecycleProbe
        {
            OnEvent = name =>
            {
                if (string.Equals(name, callback, StringComparison.Ordinal))
                    stateWasReadable.TrySetResult(CanReadStateFromAnotherThread(target!));
            },
        };
        await using var connection = new FitzConnection(
            Config(lifecycle),
            () => Interlocked.Increment(ref attempts) == 1 ? first : second);
        target = connection;

        // Act
        await connection.ConnectAsync();
        first.QueueClosed();
        var readable = await stateWasReadable.Task.WaitAsync(Limit);

        // Assert
        Assert.True(readable);
    }

    [Fact]
    public async Task ShouldLetAnotherThreadReadStateGivenTransportFactoryWhenAttemptStarts()
    {
        // Arrange
        await using var transport = new TestQueuedTransport();
        FitzConnection? target = null;
        var readable = false;
        await using var connection = new FitzConnection(
            Config(new LifecycleProbe()),
            () =>
            {
                readable = CanReadStateFromAnotherThread(target!);
                return transport;
            });
        target = connection;

        // Act
        await connection.ConnectAsync();

        // Assert
        Assert.True(readable);
    }

    static ClientConfig Config(LifecycleProbe lifecycle) => new(new Uri("ws://queued/ws"))
    {
        Timeout = TimeSpan.FromSeconds(5),
        Reconnect = new ReconnectOptions(true, MaxAttempts: 1, Backoff: TimeSpan.Zero, MaxBackoff: TimeSpan.Zero),
        Observability = lifecycle.Observability,
    };

    static HoldableTransport FailingDial(bool yieldFirst = false) => new()
    {
        OnConnect = async () =>
        {
            if (yieldFirst)
                await Task.Yield();

            throw new IOException("dial failed");
        },
    };

    // While a reconnect may still succeed, waiting for readiness does not fail.
    static async Task WaitUntilReconnectStopsAsync(FitzConnection connection, LifecycleProbe lifecycle)
    {
        await lifecycle.WaitForAsync("connection_lost");
        await Assert.ThrowsAsync<ConnectionException>(() => connection.WaitUntilReadyAsync(Limit));
    }

    // Runs on the thread delivering the callback. Reading the session needs the connection lock, so
    // the other thread cannot finish if the callback runs under that lock.
    static bool CanReadStateFromAnotherThread(FitzConnection connection)
    {
        // A dedicated thread, not the pool: a starved pool on a busy runner must not read as a held lock.
        var reader = new Thread(() => connection.IsRequestSessionCurrent(CancellationToken.None)) { IsBackground = true };
        reader.Start();
        return reader.Join(TimeSpan.FromSeconds(5));
    }
}
