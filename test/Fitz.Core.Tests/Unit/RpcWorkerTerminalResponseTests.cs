using Cntryl.Fitz.Protocol;
using Cntryl.Fitz.Runtime;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class RpcWorkerTerminalResponseTests
{
    static readonly TimeSpan Limit = TimeSpan.FromSeconds(3);

    [Fact]
    public async Task ShouldEndResponseWithTimeoutGivenHandlerTimeoutWhenHandlerStopsAtItsToken()
    {
        // Arrange
        var time = new ManualTimeProvider();
        using var harness = new RpcWorkerHarness(time, Dispatcher(time, Limit).TryDispatch);
        var started = Signal();
        await using var worker = await harness.Client.RegisterWorkerAsync(
            RpcWorkerHarness.Route, (_, _, ct) => RunUntilCancelledAsync(started, ct));
        harness.Deliver(1);
        await started.Task.WaitAsync(RpcWorkerHarness.Patience);

        // Act
        time.Advance(Limit);
        var frames = await harness.FramesUntilCleanupAsync();

        // Assert
        var terminal = Assert.Single(frames, frame => frame.IsTerminalResponse);
        Assert.Equal(FitzErrorCodes.RpcTimeout, terminal.Error?.DomainCode);
        Assert.Equal((byte)7, terminal.Error?.ErrorClass);
        Assert.Equal((byte)1, terminal.Error?.ErrorEffect);
        Assert.Equal(2, frames.Count);
    }

    [Fact]
    public async Task ShouldEndResponseWithTimeoutGivenCallDeadlineWhenHandlerStopsAtItsToken()
    {
        // Arrange
        var time = new ManualTimeProvider();
        using var harness = new RpcWorkerHarness(time);
        var started = Signal();
        await using var worker = await harness.Client.RegisterWorkerAsync(
            RpcWorkerHarness.Route, (_, _, ct) => RunUntilCancelledAsync(started, ct));
        harness.Deliver(1, Limit);
        await started.Task.WaitAsync(RpcWorkerHarness.Patience);

        // Act
        time.Advance(Limit);
        var frames = await harness.FramesUntilCleanupAsync();

        // Assert
        var terminal = Assert.Single(frames, frame => frame.IsTerminalResponse);
        Assert.Equal(FitzErrorCodes.RpcTimeout, terminal.Error?.DomainCode);
        Assert.Equal((byte)1, terminal.Error?.ErrorEffect);
        Assert.Equal(2, frames.Count);
    }

    [Fact]
    public async Task ShouldReportNothingAppliedGivenCallDeadlineWhenHandlerNeverStarted()
    {
        // Arrange
        var time = new ManualTimeProvider();
        using var harness = new RpcWorkerHarness(time);
        var release = Signal();
        await using var worker = await harness.Client.RegisterWorkerAsync(
            RpcWorkerHarness.Route, (_, _, _) => new ValueTask(release.Task));
        harness.Deliver(1);
        harness.Deliver(2, Limit);

        // Act
        time.Advance(Limit);
        var frames = await harness.FramesUntilCleanupAsync();
        release.SetResult();

        // Assert
        var terminal = Assert.Single(frames, frame => frame.IsTerminalResponse);
        Assert.Equal((byte)2, terminal.Id);
        Assert.Equal(FitzErrorCodes.RpcTimeout, terminal.Error?.DomainCode);
        Assert.Equal((byte)0, terminal.Error?.ErrorEffect);
    }

    [Theory]
    [InlineData(FitzErrorCodes.RpcTimeout, FitzErrorCodes.RpcTimeout, 7)]
    [InlineData(FitzErrorCodes.RpcBackendError, FitzErrorCodes.RpcBackendError, 6)]
    public async Task ShouldPassOnTimeoutGivenDownstreamCallFailsWhenHandlerThrowsItsError(uint downstream, uint expected, byte errorClass)
    {
        // Arrange
        using var harness = new RpcWorkerHarness();
        await using var worker = await harness.Client.RegisterWorkerAsync(
            RpcWorkerHarness.Route, (_, _, _) => throw new RpcException("Downstream call failed", "FAILED", domainCode: downstream));

        // Act
        harness.Deliver(1);
        var frames = await harness.FramesUntilCleanupAsync();

        // Assert
        var terminal = Assert.Single(frames, frame => frame.IsTerminalResponse);
        Assert.Equal(expected, terminal.Error?.DomainCode);
        Assert.Equal(errorClass, terminal.Error?.ErrorClass);
        Assert.Equal((byte)1, terminal.Error?.ErrorEffect);
    }

    [Fact]
    public async Task ShouldEndResponseWithTimeoutGivenCallDeadlineWhenHandlerFailsAfterwards()
    {
        // Arrange
        var time = new ManualTimeProvider();
        using var harness = new RpcWorkerHarness(time);
        var started = Signal();
        await using var worker = await harness.Client.RegisterWorkerAsync(RpcWorkerHarness.Route, async (_, _, ct) =>
        {
            try
            {
                await RunUntilCancelledAsync(started, ct);
            }
            catch (OperationCanceledException)
            {
                throw new InvalidOperationException("Could not finish the work");
            }
        });
        harness.Deliver(1, Limit);
        await started.Task.WaitAsync(RpcWorkerHarness.Patience);

        // Act
        time.Advance(Limit);
        var frames = await harness.FramesUntilCleanupAsync();

        // Assert
        var terminal = Assert.Single(frames, frame => frame.IsTerminalResponse);
        Assert.Equal(FitzErrorCodes.RpcTimeout, terminal.Error?.DomainCode);
        Assert.Equal((byte)1, terminal.Error?.ErrorEffect);
    }

    [Fact]
    public async Task ShouldEndResponseWithTimeoutGivenDownstreamDeadlineEndsFirstWhenHandlerThrowsCancellation()
    {
        // Arrange
        var time = new ManualTimeProvider();
        using var harness = new RpcWorkerHarness(time);
        var started = Signal();
        var downstreamEnded = Signal();
        await using var worker = await harness.Client.RegisterWorkerAsync(RpcWorkerHarness.Route, async (_, _, _) =>
        {
            started.TrySetResult();
            await downstreamEnded.Task;
            throw new OperationCanceledException();
        });
        harness.Deliver(1, Limit);
        await started.Task.WaitAsync(RpcWorkerHarness.Patience);

        // Act
        time.Advance(Limit - TimeSpan.FromMilliseconds(1));
        downstreamEnded.SetResult();
        var frames = await harness.FramesUntilCleanupAsync();

        // Assert
        var terminal = Assert.Single(frames, frame => frame.IsTerminalResponse);
        Assert.Equal(FitzErrorCodes.RpcTimeout, terminal.Error?.DomainCode);
    }

    [Fact]
    public async Task ShouldEndResponseWithErrorGivenHandlerReturnsWhenResponseIsUnfinished()
    {
        // Arrange
        using var harness = new RpcWorkerHarness();
        await using var worker = await harness.Client.RegisterWorkerAsync(
            RpcWorkerHarness.Route, static (_, writer, ct) => writer.SendAsync("partial"u8.ToArray(), ct: ct));

        // Act
        harness.Deliver(1);
        var frames = await harness.FramesUntilCleanupAsync();

        // Assert
        var terminal = Assert.Single(frames, frame => frame.IsTerminalResponse);
        Assert.Equal(1UL, terminal.Sequence);
        Assert.Equal(FitzErrorCodes.RpcBackendError, terminal.Error?.DomainCode);
        Assert.Equal((byte)1, terminal.Error?.ErrorEffect);
        Assert.Equal(3, frames.Count);
    }

    [Fact]
    public async Task ShouldEndResponseAfterRunningSendGivenHandlerReturnsWhenItsSendIsPending()
    {
        // Arrange
        var release = Signal();
        using var harness = new RpcWorkerHarness(
            beforeSend: type => type == MessageTypes.RpcResponse ? release.Task : Task.CompletedTask);
        var pending = Task.CompletedTask;
        await using var worker = await harness.Client.RegisterWorkerAsync(RpcWorkerHarness.Route, (_, writer, _) =>
        {
            pending = writer.SendAsync("partial"u8.ToArray(), ct: CancellationToken.None).AsTask();
            return ValueTask.CompletedTask;
        });
        harness.Deliver(1);

        // Act
        release.SetResult();
        var frames = await harness.FramesUntilCleanupAsync();
        await pending.WaitAsync(RpcWorkerHarness.Patience);

        // Assert
        Assert.Equal(new ulong[] { 0, 1 }, frames.Where(frame => frame.IsResponse).Select(frame => frame.Sequence));
        Assert.True(frames[1].IsTerminalResponse);
        Assert.True(frames[2].IsCleanupAck);
    }

    [Fact]
    public async Task ShouldAcknowledgeAfterTerminalErrorGivenBrokerCancelsWhenErrorIsBeingSent()
    {
        // Arrange
        var sending = Signal();
        var release = Signal();
        using var harness = new RpcWorkerHarness(beforeSend: type =>
        {
            if (type != MessageTypes.RpcResponse)
                return Task.CompletedTask;

            sending.TrySetResult();
            return release.Task;
        });
        await using var worker = await harness.Client.RegisterWorkerAsync(
            RpcWorkerHarness.Route, static (_, _, _) => ValueTask.CompletedTask);
        harness.Deliver(1);
        await sending.Task.WaitAsync(RpcWorkerHarness.Patience);

        // Act
        harness.Cancel(1);
        var sentEarly = harness.TakeSent();
        release.SetResult();
        var frames = await harness.FramesUntilCleanupAsync();

        // Assert
        Assert.Null(sentEarly);
        Assert.Equal(2, frames.Count);
        Assert.True(frames[0].IsTerminalResponse);
    }

    [Fact]
    public async Task ShouldKeepOneCleanupAcknowledgmentGivenBrokerCancelsWhileItIsBeingSent()
    {
        // Arrange
        var sending = Signal();
        var release = Signal();
        var attempts = 0;
        using var harness = new RpcWorkerHarness(beforeSend: type =>
        {
            if (type != MessageTypes.RpcCancel)
                return Task.CompletedTask;

            Interlocked.Increment(ref attempts);
            sending.TrySetResult();
            return release.Task;
        });
        await using var worker = await harness.Client.RegisterWorkerAsync(RpcWorkerHarness.Route, static (_, _, _) => ValueTask.CompletedTask);
        harness.Deliver(1);
        await sending.Task.WaitAsync(RpcWorkerHarness.Patience);

        // Act
        harness.Cancel(1);
        var observed = Volatile.Read(ref attempts);
        release.SetResult();
        var frames = await harness.FramesUntilCleanupAsync();

        // Assert
        Assert.Equal(1, observed);
        Assert.Equal(2, frames.Count);
        Assert.True(frames[0].IsTerminalResponse);
    }

    [Fact]
    public async Task ShouldAcknowledgeAgainGivenBrokerCancelsAfterEarlyCleanupWriteStarts()
    {
        // Arrange
        var sending = Signal();
        var release = Signal();
        var resent = Signal();
        var attempts = 0;
        using var harness = new RpcWorkerHarness(beforeSend: type =>
        {
            if (type != MessageTypes.RpcCancel)
                return Task.CompletedTask;

            if (Interlocked.Increment(ref attempts) == 1)
            {
                sending.TrySetResult();
                return release.Task;
            }

            resent.TrySetResult();
            return Task.CompletedTask;
        });
        await using var worker = await harness.Client.RegisterWorkerAsync(RpcWorkerHarness.Route, static (_, _, _) => ValueTask.CompletedTask);
        harness.Deliver(1);
        await sending.Task.WaitAsync(RpcWorkerHarness.Patience);

        // Act
        harness.Cancel(1);
        var resentBeforeFirstWriteSettled = resent.Task.IsCompleted;
        release.SetResult();

        // Assert
        await resent.Task.WaitAsync(TimeSpan.FromSeconds(3));
        Assert.False(resentBeforeFirstWriteSettled);
        Assert.Equal(2, Volatile.Read(ref attempts));
    }

    [Fact]
    public async Task ShouldAcknowledgeCleanupGivenUnknownInvocationWhenBrokerCancels()
    {
        // Arrange
        using var harness = new RpcWorkerHarness();
        await using var worker = await harness.Client.RegisterWorkerAsync(
            RpcWorkerHarness.Route, static (_, _, _) => ValueTask.CompletedTask);

        // Act
        harness.Cancel(9);
        var sent = harness.TakeSent();

        // Assert
        Assert.NotNull(sent);
        Assert.True(sent.IsCleanupAck);
        Assert.Equal((byte)9, sent.Id);
    }

    [Fact]
    public async Task ShouldSendNothingExtraGivenEndedResponseWhenHandlerStopsAtItsToken()
    {
        // Arrange
        var time = new ManualTimeProvider();
        using var harness = new RpcWorkerHarness(time);
        var started = Signal();
        await using var worker = await harness.Client.RegisterWorkerAsync(RpcWorkerHarness.Route, async (_, writer, ct) =>
        {
            await writer.SendAsync("done"u8.ToArray(), isEnd: true, ct);
            await RunUntilCancelledAsync(started, ct);
        });
        harness.Deliver(1, Limit);
        await started.Task.WaitAsync(RpcWorkerHarness.Patience);

        // Act
        time.Advance(Limit);
        var frames = await harness.FramesUntilCleanupAsync();

        // Assert
        Assert.Equal(2, frames.Count);
        Assert.Null(frames[0].Error);
        Assert.Null(harness.TakeSent());
    }

    [Fact]
    public async Task ShouldOnlyAcknowledgeGivenBrokerCancelsWhenHandlerStopsAtItsToken()
    {
        // Arrange
        using var harness = new RpcWorkerHarness();
        var started = Signal();
        await using var worker = await harness.Client.RegisterWorkerAsync(
            RpcWorkerHarness.Route, (_, _, ct) => RunUntilCancelledAsync(started, ct));
        harness.Deliver(1);
        await started.Task.WaitAsync(RpcWorkerHarness.Patience);

        // Act
        harness.Cancel(1);
        var frames = await harness.FramesUntilCleanupAsync();

        // Assert
        Assert.Single(frames);
    }

    [Fact]
    public async Task ShouldSendNothingGivenLostConnectionWhenHandlerStopsAtItsToken()
    {
        // Arrange
        using var connection = new CancellationTokenSource();
        var dispatcher = Dispatcher(TimeProvider.System, Timeout.InfiniteTimeSpan);
        using var harness = new RpcWorkerHarness(dispatch: dispatcher.TryDispatch, connectionClosed: connection.Token);
        var started = Signal();
        await using var worker = await harness.Client.RegisterWorkerAsync(
            RpcWorkerHarness.Route, (_, _, ct) => RunUntilCancelledAsync(started, ct));
        harness.Deliver(1);
        await started.Task.WaitAsync(RpcWorkerHarness.Patience);

        // Act
        await connection.CancelAsync();
        await dispatcher.DrainAsync().WaitAsync(RpcWorkerHarness.Patience);

        // Assert
        Assert.Null(harness.TakeSent());
    }

    static AsyncHandlerDispatcher Dispatcher(TimeProvider time, TimeSpan timeout) =>
        new(maxConcurrency: 1, timeout, queueCapacity: 0, onError: static _ => { }, timeProvider: time);

    static async ValueTask RunUntilCancelledAsync(TaskCompletionSource started, CancellationToken ct)
    {
        started.TrySetResult();
        await Task.Delay(Timeout.InfiniteTimeSpan, ct);
    }

    static TaskCompletionSource Signal() => new(TaskCreationOptions.RunContinuationsAsynchronously);
}
