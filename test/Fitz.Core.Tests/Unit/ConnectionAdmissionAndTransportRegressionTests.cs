using System.Net;
using System.Net.Sockets;
using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class ConnectionAdmissionAndTransportRegressionTests
{
    [Fact]
    public async Task ShouldReserveAnInFlightSlotGivenBulkSaturationWhenLeaseArrives()
    {
        // Arrange
        var gate = new RequestGate(maxConcurrency: 2, maxQueueSize: 2, reservePriority: true);
        using var bulk = await gate.AcquireAsync(CancellationToken.None);
        using var cancellation = new CancellationTokenSource();
        var queued = gate.AcquireAsync(cancellation.Token).AsTask();

        // Act
        var rejection = await Assert.ThrowsAsync<RequestQueueFullException>(async () =>
        {
            using var unexpected = await gate.AcquireAsync(CancellationToken.None);
        });
        using var priority = await gate.AcquireAsync(CancellationToken.None, priority: true);

        // Assert
        Assert.False(queued.IsCompleted);
        Assert.True(FitzRequestOutcome.WasNotSent(rejection));
        await cancellation.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => queued);
    }

    [Fact]
    public async Task ShouldNotReportBlockedLaneGivenWaiterGaveUpWhenSlotIsFreeAgain()
    {
        // Arrange
        var time = new ManualTimeProvider();
        var gate = new RequestGate(maxConcurrency: 1, maxQueueSize: 2, time: time);
        var active = await gate.AcquireAsync(RequestLane.Ordinary, CancellationToken.None);
        using var cancellation = new CancellationTokenSource();
        var waiting = gate.AcquireAsync(RequestLane.Ordinary, cancellation.Token).AsTask();
        await cancellation.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => waiting);
        time.Advance(TimeSpan.FromMinutes(1));
        var whileFull = gate.BlockedFor(RequestLane.Ordinary);

        // Act
        active.Dispose();
        time.Advance(TimeSpan.FromHours(1));

        // Assert
        Assert.Equal(TimeSpan.FromMinutes(1), whileFull);
        Assert.Equal(TimeSpan.Zero, gate.BlockedFor(RequestLane.Ordinary));
    }

    [Fact]
    public async Task ShouldGrantPriorityFirstGivenOneSlotWhenBothLanesHaveWaiters()
    {
        // Arrange
        var gate = new RequestGate(maxConcurrency: 1, maxQueueSize: 2, reservePriority: true);
        var active = await gate.AcquireAsync(CancellationToken.None);
        var bulk = gate.AcquireAsync(CancellationToken.None).AsTask();
        var priority = gate.AcquireAsync(CancellationToken.None, priority: true).AsTask();

        // Act
        active.Dispose();

        // Assert
        using (await priority.WaitAsync(TimeSpan.FromSeconds(3)))
        {
            Assert.False(bulk.IsCompleted);
        }

        using var bulkSlot = await bulk.WaitAsync(TimeSpan.FromSeconds(3));
    }

    [Fact]
    public async Task ShouldIdentifyUnsentRequestsGivenClosedCorrelationSessionWhenSending()
    {
        // Arrange
        using var mux = new Multiplexer();
        var writes = 0;

        // Act
        var error = await Assert.ThrowsAsync<ConnectionException>(() => mux.RequestAsync(
            MessageTypes.StreamCommit, [], (_, _) =>
            {
                writes++;
                return Task.CompletedTask;
            }, Timeout.InfiniteTimeSpan, correlationId: 1));

        // Assert
        Assert.True(FitzRequestOutcome.WasNotSent(error));
        Assert.Equal(0, writes);
    }

    [Fact]
    public async Task ShouldKeepOutcomeUnknownGivenResetAfterSendWhenAwaitingResponse()
    {
        // Arrange
        using var mux = new Multiplexer();
        mux.SetConnected();
        var pending = mux.RequestAsync(MessageTypes.StreamCommit, [], (_, _) => Task.CompletedTask,
            Timeout.InfiniteTimeSpan, correlationId: 1);

        // Act
        mux.SetDisconnected();
        var error = await Assert.ThrowsAsync<ConnectionException>(() => pending);

        // Assert
        Assert.False(FitzRequestOutcome.WasNotSent(error));
    }

    [Fact]
    public async Task ShouldPreserveFifoGivenCanceledMiddleWaiterWhenCapacityBecomesAvailable()
    {
        // Arrange
        var gate = new RequestGate(maxConcurrency: 1, maxQueueSize: 3);
        var active = await gate.AcquireAsync(CancellationToken.None);
        var first = gate.AcquireAsync(CancellationToken.None).AsTask();
        using var cancellation = new CancellationTokenSource();
        var canceled = gate.AcquireAsync(cancellation.Token).AsTask();
        var last = gate.AcquireAsync(CancellationToken.None).AsTask();

        // Act
        await cancellation.CancelAsync();
        active.Dispose();

        // Assert
        using (await first.WaitAsync(TimeSpan.FromSeconds(3)))
        {
            Assert.False(last.IsCompleted);
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => canceled);
        }
        using var lastSlot = await last.WaitAsync(TimeSpan.FromSeconds(3));
    }

    [Fact]
    public async Task ShouldFreeQueueCapacityGivenCanceledWaiterWhenReplacingRequest()
    {
        // Arrange
        var gate = new RequestGate(maxConcurrency: 1, maxQueueSize: 1);
        using var active = await gate.AcquireAsync(CancellationToken.None);
        using var canceled = new CancellationTokenSource();
        var waiting = gate.AcquireAsync(canceled.Token).AsTask();
        await canceled.CancelAsync();
        var cancellation = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => waiting);
        using var replacementCancellation = new CancellationTokenSource();

        // Act
        var replacement = gate.AcquireAsync(replacementCancellation.Token).AsTask();

        // Assert
        Assert.Equal(canceled.Token, cancellation.CancellationToken);
        Assert.False(replacement.IsCompleted);
        await replacementCancellation.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => replacement);
    }

    [Fact]
    public async Task ShouldResetSessionGivenUnansweredCancellationBudgetWhenCorrelationsAccumulate()
    {
        // Arrange
        var reset = new TaskCompletionSource<Exception>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var mux = new Multiplexer(onSessionReset: error => reset.TrySetResult(error), maxCorrelationTombstones: 2);
        mux.SetConnected();
        var unrelated = mux.RequestAsync(
            MessageTypes.KvGet, [], (_, _) => Task.CompletedTask,
            Timeout.InfiniteTimeSpan, correlationId: 100_000);

        // Act
        for (ulong correlation = 1; correlation <= 3; correlation++)
        {
            using var cancellation = new CancellationTokenSource();
            var request = mux.RequestAsync(
                MessageTypes.KvGet, [], (_, _) => Task.CompletedTask,
                Timeout.InfiniteTimeSpan, correlationId: correlation, ct: cancellation.Token);
            await cancellation.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => request);
        }

        // Assert
        Assert.True(reset.Task.IsCompleted, "Exhausting the retained-correlation budget must reset the session.");
        Assert.IsType<ConnectionException>(await reset.Task);
        await Assert.ThrowsAsync<ConnectionException>(() => unrelated);
        await Assert.ThrowsAsync<ConnectionException>(() => mux.RequestAsync(
            MessageTypes.KvGet, [], (_, _) => Task.CompletedTask,
            Timeout.InfiniteTimeSpan, correlationId: 200_000));
    }

    [Fact]
    public async Task ShouldRetainLateResponseIdentityGivenCanceledRequestWhenIntermediateResponseArrives()
    {
        // Arrange
        using var mux = new Multiplexer();
        mux.SetConnected();
        using var cancellation = new CancellationTokenSource();
        var request = mux.RequestAsync(
            MessageTypes.LeaseAcquire, [], (_, _) => Task.CompletedTask,
            Timeout.InfiniteTimeSpan, correlationId: 77, ct: cancellation.Token);
        await cancellation.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => request);

        // Act
        var intermediate = Record.Exception(() => mux.DispatchCorrelated(77, new byte[] { 0, 2 }, responseFinal: false));
        var terminal = Record.Exception(() => mux.DispatchCorrelated(77, new byte[] { 0 }, responseFinal: true));

        // Assert
        Assert.Null(intermediate);
        Assert.Null(terminal);
        Assert.Throws<ProtocolException>(() => mux.DispatchCorrelated(77, new byte[] { 0 }));
    }

    [Fact]
    public async Task ShouldInvalidateTransportGivenCanceledFrameWriteWhenSendingAgain()
    {
        // Arrange
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        await using var transport = new TcpTransport(
            new Uri($"tcp://127.0.0.1:{port}"), TimeSpan.FromSeconds(5), FitzLimits.MaxFrameSize);
        var accepted = listener.AcceptTcpClientAsync();
        await transport.ConnectAsync();
        using var server = await accepted;
        var frame = FrameCodec.Encode(MessageTypes.NoticePublish, new byte[FitzLimits.MaxFrameSize - FrameCodec.MaxHeaderSize]);
        var canceled = false;

        // Act
        // The peer deliberately does not read until cancellation. Every frame stays within
        // the protocol limit; a bounded series of writes fills the socket send buffers.

        for (var i = 0; i < 64; i++)
        {
            using var cancellation = new CancellationTokenSource(TimeSpan.FromMilliseconds(100));

            try
            {
                await transport.SendAsync(frame, cancellation.Token);
            }
            catch (OperationCanceledException) when (cancellation.IsCancellationRequested)
            {
                canceled = true;
                break;
            }
        }

        Assert.True(canceled, "The bounded write series must reach socket backpressure.");
        var drain = Task.Run(async () =>
        {
            var buffer = new byte[64 * 1024];

            try
            {
                while (await server.GetStream().ReadAsync(buffer) != 0)
                {
                }
            }
            catch (IOException)
            {
                // An aborted partial write may close with either FIN or RST.
            }
        });

        // Assert
        try
        {
            await Assert.ThrowsAsync<ConnectionException>(() => transport.SendAsync(
                FrameCodec.Encode(MessageTypes.NoticePublish, new byte[] { 0xAA, 0xBB })));
        }
        finally
        {
            await transport.CloseAsync();
            await drain.WaitAsync(TimeSpan.FromSeconds(5));
        }
    }
}
