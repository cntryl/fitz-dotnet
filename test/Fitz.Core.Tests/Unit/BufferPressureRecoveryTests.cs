using System.Globalization;
using System.Text;
using System.Threading.Channels;
using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Domains.Lease;
using Cntryl.Fitz.Domains.Notice;
using Cntryl.Fitz.Domains.Rpc;
using Cntryl.Fitz.Protocol;
using Cntryl.Fitz.Runtime;

namespace Cntryl.Fitz.Core.Tests.Unit;

/// <summary>What the client does once its shared buffers are full, beyond refusing more work.</summary>
public sealed class BufferPressureRecoveryTests
{
    const string StalledRoute = "notice://prod/app/stalled";
    const string HealthyRoute = "notice://prod/app/healthy";
    static readonly TimeSpan Deadline = TimeSpan.FromSeconds(5);

    // The smaller body is refused when it is decoded, the larger one already when it is received.
    [Theory]
    [InlineData(150)]
    [InlineData(300)]
    public async Task ShouldKeepHealthySubscriptionGivenStalledReaderHoldsReceiveBudgetWhenNotified(int healthyBody)
    {
        // Arrange
        await using var transport = new TestQueuedTransport();
        await using var connection = Connect(transport);
        await using var notice = new NoticeClient(connection);
        await connection.ConnectAsync();
        var session = connection.ConnectionClosedToken;
        transport.QueueResponse(MessageTypes.NoticeSubscribe, Subscribed(1));
        await using var stalled = await notice.SubscribeAsync(StalledRoute);
        transport.QueueResponse(MessageTypes.NoticeSubscribe, Subscribed(2));
        await using var healthy = await notice.SubscribeAsync(HealthyRoute);

        for (var i = 0; i < 4; i++)
            await DeliverAsync(connection, transport, Notification(1, StalledRoute, 150));

        // Act
        await DeliverAsync(connection, transport, Notification(2, HealthyRoute, healthyBody));

        // Assert
        await using var messages = healthy.GetAsyncEnumerator();
        Assert.True(await messages.MoveNextAsync().AsTask().WaitAsync(Deadline));
        Assert.Equal(healthyBody, messages.Current.Body.Length);
        Assert.False(healthy.Completion.IsCompleted);
        Assert.False(session.IsCancellationRequested);
        await Assert.ThrowsAsync<SubscriptionBackpressureException>(() => stalled.Completion.WaitAsync(Deadline));
        await using var lost = stalled.GetAsyncEnumerator();
        await Assert.ThrowsAsync<SubscriptionBackpressureException>(async () =>
        {
            while (await lost.MoveNextAsync().AsTask().WaitAsync(Deadline))
            {
            }
        });

        // The broker answers no unsubscribe here, so close first rather than wait for one.
        await connection.CloseAsync();
    }

    [Fact]
    public async Task ShouldEndSessionGivenReplyDoesNotFitReceiveBudget()
    {
        // Arrange
        await using var transport = new TestQueuedTransport();
        await using var connection = Connect(transport);
        await using var notice = new NoticeClient(connection);
        await connection.ConnectAsync();
        var ended = HeldSendTransport.Signal();
        using var registration = connection.ConnectionClosedToken.Register(() => ended.TrySetResult());
        Assert.True(connection.ReceiveBudget.TryTake(2560, control: true, out var held));
        using var credit = held;
        transport.QueueResponse(MessageTypes.NoticeSubscribe, Subscribed(1));

        // Act
        var error = await Record.ExceptionAsync(() => notice.SubscribeAsync(StalledRoute).WaitAsync(Deadline));

        // Assert
        Assert.IsType<ConnectionException>(error);
        await ended.Task.WaitAsync(Deadline);
    }

    [Fact]
    public async Task ShouldFaultUpdatesGivenReceiveBudgetCannotHoldLeaseChange()
    {
        // Arrange
        const string route = "lease://prod/app/a";
        await using var transport = new TestQueuedTransport();
        await using var connection = Connect(transport);
        await using var leases = new LeaseClient(connection);
        await connection.ConnectAsync();
        transport.QueueResponse(MessageTypes.LeaseSubscribe, LeaseSubscribed());
        transport.QueueResponse(MessageTypes.LeaseList, Inventory());
        await using var observer = await leases.ObserveAsync(
            "lease://prod/app/*", new LeaseObserveOptions { ReconciliationInterval = TimeSpan.FromDays(1) });
        var credits = new List<BufferBudget.Credit>();
        transport.AfterSend = _ =>
        {
            // The LIST reply still fits, because replies have an allowance of their own.
            while (connection.ReceiveBudget.TryTake(1, control: false, out var credit))
                credits.Add(credit);

            transport.QueueResponse(MessageTypes.LeaseList, Inventory(route));
        };

        // Act
        transport.QueueIncomingFrame(FrameCodec.Encode(MessageTypes.LeaseNotify, LeaseNotification(route)));
        var error = await Record.ExceptionAsync(async () =>
        {
            using var deadline = new CancellationTokenSource(Deadline);
            await using var updates = observer.Updates.GetAsyncEnumerator(deadline.Token);
            await updates.MoveNextAsync();
        });

        // Assert
        Assert.IsType<SubscriptionBackpressureException>(error);
        Assert.Equal([route], observer.View.Keys);

        foreach (var credit in credits)
            credit.Dispose();

        // The broker answers no unsubscribe here, so close first rather than wait for one.
        await connection.CloseAsync();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ShouldRetainUnrelatedSubscriptionGivenLeaseUpdatesCannotAcceptAnotherItem(bool ended)
    {
        // Arrange
        var budget = new BufferBudget(100);
        var updates = new BufferedChannel<int>(Channel.CreateBounded<int>(1), budget, lossy: true);
        var reliable = new BufferedChannel<int>(Channel.CreateBounded<int>(4), budget);
        BufferBudget.Credit credit = default;

        if (ended)
            updates.Complete(new SubscriptionBackpressureException("updates ended"));
        else
            Assert.True(updates.TryWriteDroppingOldest(1, 30));

        Assert.True(reliable.TryWrite(2, ended ? 80 : 60, ref credit));

        // Act
        var accepted = updates.TryWriteDroppingOldest(3, 30);
        var retained = reliable.TryRead(out _, out var receivedCredit);
        using var received = receivedCredit;

        // Assert
        Assert.Equal(!ended, accepted);
        Assert.True(retained);
    }

    [Fact]
    public async Task ShouldReportLostLeaseUpdateGivenSharedPressureTakesTheLatestItem()
    {
        // Arrange
        var budget = new BufferBudget(10);
        var updates = new BufferedChannel<int>(Channel.CreateBounded<int>(4), budget, lossy: true);
        Assert.True(updates.TryWriteDroppingOldest(1, 6));

        // Act
        Assert.True(budget.TryTake(6, control: false, out var held));
        using var credit = held;

        // Assert
        await using var reader = updates.ReadAllAsync().GetAsyncEnumerator();
        await Assert.ThrowsAsync<SubscriptionBackpressureException>(() => reader.MoveNextAsync().AsTask().WaitAsync(Deadline));
    }

    [Fact]
    public async Task ShouldKeepLatestLeaseUpdateGivenOlderItemCoversSharedPressure()
    {
        // Arrange
        var budget = new BufferBudget(100);
        var updates = new BufferedChannel<int>(Channel.CreateBounded<int>(4), budget, lossy: true);
        Assert.True(updates.TryWriteDroppingOldest(1, 30));
        Assert.True(updates.TryWriteDroppingOldest(2, 30));

        // Act
        Assert.True(budget.TryTake(70, control: false, out var held));
        using var credit = held;
        updates.Complete();

        // Assert
        await using var reader = updates.ReadAllAsync().GetAsyncEnumerator();
        Assert.True(await reader.MoveNextAsync());
        Assert.Equal(2, reader.Current);
        Assert.False(await reader.MoveNextAsync());
    }

    [Fact]
    public async Task ShouldRecoverReceiveBudgetGivenCompletedRpcStreamHoldsOnlyOneUnreadFrame()
    {
        // Arrange
        var budget = new BufferBudget(2048, reserved: 512);
        using var first = new SubscriptionChannel<int>(budget: budget);
        using var second = new SubscriptionChannel<int>(budget: budget);
        Assert.True(budget.TryTake(600, control: false, out var firstCredit));
        Assert.True(first.PostNotification(1, isLast: true, ref firstCredit));
        Assert.True(budget.TryTake(600, control: false, out var secondCredit));
        Assert.True(second.PostNotification(2, isLast: true, ref secondCredit));

        // Act
        var admitted = budget.TryTake(600, control: false, out var healthy);
        using var credit = healthy;

        // Assert
        Assert.True(admitted);
        var error = await Record.ExceptionAsync(async () => await first.ReadAsync());
        var otherError = await Record.ExceptionAsync(async () => await second.ReadAsync());
        Assert.IsType<SubscriptionBackpressureException>(error ?? otherError);
        Assert.Equal(600, budget.Used);
    }

    [Fact]
    public async Task ShouldRetainOtherRpcRepliesGivenReclaimedStreamReceivesAnotherFrame()
    {
        // Arrange
        var budget = new BufferBudget(100);
        using var reclaimed = new SubscriptionChannel<int>(budget: budget);
        using var healthy = new SubscriptionChannel<int>(budget: budget);
        Assert.True(reclaimed.TryReserve(60, out var first));
        Assert.True(reclaimed.PostNotification(1, isLast: false, ref first));
        Assert.True(healthy.TryReserve(30, out var second));
        Assert.True(healthy.PostNotification(2, isLast: false, ref second));
        Assert.True(budget.TryTake(50, control: false, out var pressure));
        using var credit = pressure;

        // Act
        var admitted = reclaimed.TryReserve(40, out var incoming);
        using var attemptedCredit = incoming;

        // Assert
        Assert.False(admitted);
        var response = await healthy.ReadAsync().AsTask().WaitAsync(Deadline);
        Assert.True(response.HasItem);
        Assert.Equal(2, response.Item);
    }

    [Fact]
    public async Task ShouldRecoverReceiveBudgetGivenCompletedRpcStreamsHoldOnlyTerminalErrors()
    {
        // Arrange
        var budget = new BufferBudget(2048, reserved: 512);
        using var first = new SubscriptionChannel<int>(budget: budget);
        using var second = new SubscriptionChannel<int>(budget: budget);
        Assert.True(budget.TryTake(600, control: false, out var firstCredit));
        first.Complete(new RpcException("first failed", "BACKEND_ERROR"), ref firstCredit);
        Assert.True(budget.TryTake(600, control: false, out var secondCredit));
        second.Complete(new RpcException("second failed", "BACKEND_ERROR"), ref secondCredit);

        // Act
        var admitted = budget.TryTake(600, control: false, out var healthy);
        using var credit = healthy;

        // Assert
        Assert.True(admitted);
        var errors = new[]
        {
            await Record.ExceptionAsync(async () => await first.ReadAsync()),
            await Record.ExceptionAsync(async () => await second.ReadAsync()),
        };
        Assert.Single(errors.OfType<SubscriptionBackpressureException>());
        Assert.Single(errors.OfType<RpcException>());
        Assert.Equal(600, budget.Used);
    }

    [Fact]
    public async Task ShouldRetainOtherReadersGivenRequestCannotFitAfterEligibleReclamation()
    {
        // Arrange
        var budget = new BufferBudget(100);
        var requester = new BufferedChannel<int>(Channel.CreateBounded<int>(4), budget);
        var ended = new BufferedChannel<int>(Channel.CreateBounded<int>(4), budget);
        BufferBudget.Credit credit = default;
        Assert.True(requester.TryWrite(1, 60, ref credit));
        Assert.True(ended.TryWrite(2, 25, ref credit));
        ended.Complete();
        Assert.True(budget.TryTake(10, control: false, out var held));
        using var unrelated = held;

        // Act
        var admitted = requester.TryReserve(40, out var attempt);
        using var attemptedCredit = attempt;

        // Assert
        Assert.False(admitted);
        await using var reader = ended.ReadAllAsync().GetAsyncEnumerator();
        Assert.True(await reader.MoveNextAsync());
        Assert.Equal(2, reader.Current);
    }

    [Theory]
    [InlineData(50)]
    [InlineData(Timeout.Infinite)]
    public async Task ShouldSendTerminalErrorOnceCapacityReturnsGivenFullOneWayQueue(int timeoutMilliseconds)
    {
        // Arrange
        var time = new ManualTimeProvider();
        var write = HeldSendTransport.Signal();
        await using var transport = new HeldSendTransport(MessageTypes.RpcResponse) { Write = write };
        await using var connection = Connect(transport, time, TimeSpan.FromMilliseconds(timeoutMilliseconds));
        await connection.ConnectAsync();
        var first = connection.AdmitOneWay(control: true, CancellationToken.None);
        var second = connection.AdmitOneWay(control: true, CancellationToken.None);
        await using var writer = new RpcResponseWriter(
            static (_, _, _, _) => ValueTask.CompletedTask, new byte[16], connection.ConnectionClosedToken, connection);

        // Act
        var ending = writer.TryEndAsync("failed"u8.ToArray()).AsTask();
        var endedWhileFull = ending.IsCompleted;
        first.Dispose();
        second.Dispose();
        time.Advance(TimeSpan.FromMilliseconds(10));

        try
        {
            await transport.Reached.Task.WaitAsync(Deadline);
            time.Advance(TimeSpan.FromMilliseconds(50));
        }
        finally
        {
            write.TrySetResult();
        }

        // Assert
        Assert.True(await ending.WaitAsync(Deadline));
        Assert.False(endedWhileFull);
        Assert.Single(transport.SentFrames, IsRpcResponse);
        Assert.Equal(0, connection.TerminalReplyWaits.Used);
    }

    [Fact]
    public async Task ShouldStopWaitingGivenTerminalReplyTimeoutElapsesBeforeSendCapacityReturns()
    {
        // Arrange
        var time = new ManualTimeProvider();
        await using var transport = new HeldSendTransport(MessageTypes.RpcResponse);
        await using var connection = Connect(transport, time, TimeSpan.FromMilliseconds(5));
        await connection.ConnectAsync();
        await using var writer = new RpcResponseWriter(
            static (_, _, _, _) => ValueTask.CompletedTask, new byte[16], connection.ConnectionClosedToken, connection);

        // Act
        Task<bool> ending;
        using (connection.AdmitOneWay(control: true, CancellationToken.None))
        using (connection.AdmitOneWay(control: true, CancellationToken.None))
        {
            ending = writer.TryEndAsync("failed"u8.ToArray()).AsTask();
            time.Advance(TimeSpan.FromMilliseconds(6));
        }

        time.Advance(TimeSpan.FromMilliseconds(4));

        // Assert
        var error = await Assert.ThrowsAsync<RequestQueueFullException>(() => ending.WaitAsync(Deadline));
        Assert.True(FitzRequestOutcome.WasNotSent(error));
        Assert.DoesNotContain(transport.SentFrames, IsRpcResponse);
        Assert.Equal(0, connection.TerminalReplyWaits.Used);
    }

    [Fact]
    public async Task ShouldReleaseRetryAdmissionGivenTerminalReplyTimeoutElapsesWhileWriterIsBusy()
    {
        // Arrange
        var time = new ManualTimeProvider();
        var write = HeldSendTransport.Signal();
        await using var transport = new HeldSendTransport(MessageTypes.RpcResponse) { Write = write };
        await using var connection = Connect(transport, time, TimeSpan.FromMilliseconds(250));
        await connection.ConnectAsync();
        await using var writer = new RpcResponseWriter(
            static (_, _, _, _) => ValueTask.CompletedTask, new byte[16], connection.ConnectionClosedToken, connection);
        var sending = writer.SendAsync("part"u8.ToArray()).AsTask();

        try
        {
            await transport.Reached.Task.WaitAsync(Deadline);
            Task<bool> ending;
            using (connection.AdmitOneWay(control: true, CancellationToken.None))
                ending = writer.TryEndAsync("failed"u8.ToArray()).AsTask();

            time.Advance(TimeSpan.FromMilliseconds(10));
            await WaitForRetryAdmissionAsync(connection, time);

            // Act
            time.Advance(TimeSpan.FromMilliseconds(250));

            // Assert
            var error = await Assert.ThrowsAsync<RequestQueueFullException>(() => ending.WaitAsync(Deadline));
            Assert.True(FitzRequestOutcome.WasNotSent(error));
            Assert.Equal(0, connection.TerminalReplyWaits.Used);
            using var available = connection.AdmitOneWay(control: true, CancellationToken.None);
        }
        finally
        {
            write.TrySetResult();
            await sending.WaitAsync(Deadline);
        }

        Assert.Single(transport.SentFrames, IsRpcResponse);
    }

    [Fact]
    public async Task ShouldRejectUnmatchedCallOnceCapacityReturnsGivenFullOneWayQueue()
    {
        // Arrange
        await using var transport = new HeldSendTransport(MessageTypes.RpcResponse);
        await using var connection = Connect(transport);
        using var rpc = new RpcClient(connection);
        await connection.ConnectAsync();
        transport.QueueResponse(MessageTypes.RpcSubscribeWorker, [0, 0, 0, 0, 0]);
        await using var worker = await rpc.RegisterWorkerAsync(
            RpcWorkerHarness.Route, static (_, _, _) => ValueTask.CompletedTask);
        var first = connection.AdmitOneWay(control: true, CancellationToken.None);
        var second = connection.AdmitOneWay(control: true, CancellationToken.None);
        using var request = RpcWire.EncodeRequest(new byte[16], "rpc://prod/app/other", "work"u8, null);

        // Act
        await DeliverAsync(connection, transport, FrameCodec.Encode(MessageTypes.RpcRequest, request.WrittenMemory.Span));
        first.Dispose();
        second.Dispose();

        // Assert
        await transport.Written.Task.WaitAsync(Deadline);

        // The broker answers no unsubscribe here, so close first rather than wait for one.
        await connection.CloseAsync();
    }

    [Theory]
    [InlineData(false, false, false)]
    [InlineData(true, false, false)]
    [InlineData(false, true, false)]
    [InlineData(false, false, true)]
    public async Task ShouldAcknowledgeBrokerCancellationGivenTerminalReplyWaitsForAdmission(
        bool handlerThrows,
        bool unmatched,
        bool receiveFull
    )
    {
        // Arrange
        var time = new ManualTimeProvider();
        await using var transport = new HeldSendTransport(MessageTypes.RpcCancel);
        await using var connection = Connect(transport, time, Timeout.InfiniteTimeSpan);
        using var rpc = new RpcClient(connection);
        await connection.ConnectAsync();
        transport.QueueResponse(MessageTypes.RpcSubscribeWorker, [0, 0, 0, 0, 0]);
        await using var worker = await rpc.RegisterWorkerAsync(RpcWorkerHarness.Route, (_, _, _) => handlerThrows
            ? throw new InvalidOperationException("handler failed")
            : ValueTask.CompletedTask);
        var correlation = new byte[RpcWire.CorrelationIdLength];
        var route = unmatched ? "rpc://prod/app/unmatched" : RpcWorkerHarness.Route;
        using var request = RpcWire.EncodeRequest(correlation, route, "work"u8, null);
        BufferBudget.Credit receiveCredit = default;

        if (receiveFull)
            Assert.True(connection.ReceiveBudget.TryTake(1920 - BufferBudget.FrameCharge(request.WrittenCount), control: false, out receiveCredit));

        using var received = receiveCredit;
        using var first = connection.AdmitOneWay(control: true, CancellationToken.None);
        using var second = connection.AdmitOneWay(control: true, CancellationToken.None);
        transport.QueueIncomingFrame(FrameCodec.Encode(MessageTypes.RpcRequest, request.WrittenMemory.Span));

        try
        {
            await time.WaitForTimerAsync(TimeSpan.FromMilliseconds(10));
            Assert.Equal(1, connection.TerminalReplyWaits.Used);

            // Act
            await DeliverAsync(connection, transport, FrameCodec.Encode(MessageTypes.RpcLifecycle, [2, .. correlation, 1]));

            // Assert
            await transport.Written.Task.WaitAsync(Deadline);
            Assert.Equal(0, connection.TerminalReplyWaits.Used);
            Assert.DoesNotContain(transport.SentFrames, IsRpcResponse);
        }
        finally
        {
            await connection.CloseAsync();
        }
    }

    [Fact]
    public async Task ShouldAcknowledgeBrokerCancellationGivenTerminalReplyWaitsForTransportTurn()
    {
        // Arrange
        var turn = HeldSendTransport.Signal();
        var acknowledged = HeldSendTransport.Signal();
        await using var transport = new HeldSendTransport(MessageTypes.RpcResponse) { Turn = turn };
        await using var connection = Connect(transport);
        using var rpc = new RpcClient(connection);
        await connection.ConnectAsync();
        transport.QueueResponse(MessageTypes.RpcSubscribeWorker, [0, 0, 0, 0, 0]);
        await using var worker = await rpc.RegisterWorkerAsync(
            RpcWorkerHarness.Route, static (_, _, _) => ValueTask.CompletedTask);
        transport.AfterSend = count =>
        {
            var sent = FrameCodec.DecodeStrict(transport.SentFrames[count - 1]);

            if (sent.MessageType == MessageTypes.RpcCancel && sent.Payload.Span[0] == 3)
                acknowledged.TrySetResult();
        };
        var correlation = new byte[RpcWire.CorrelationIdLength];
        using var request = RpcWire.EncodeRequest(correlation, RpcWorkerHarness.Route, "work"u8, null);
        transport.QueueIncomingFrame(FrameCodec.Encode(MessageTypes.RpcRequest, request.WrittenMemory.Span));

        try
        {
            await transport.Reached.Task.WaitAsync(Deadline);

            // Act
            await DeliverAsync(connection, transport, FrameCodec.Encode(MessageTypes.RpcLifecycle, [2, .. correlation, 1]));

            // Assert
            await acknowledged.Task.WaitAsync(Deadline);
            Assert.False(transport.Written.Task.IsCompleted);
            Assert.False(connection.ConnectionClosedToken.IsCancellationRequested);
        }
        finally
        {
            turn.TrySetResult();
            await connection.CloseAsync();
        }
    }

    [Fact]
    public async Task ShouldResetSessionGivenCustomTransportFailsWritingAfterBrokerCancels()
    {
        // Arrange
        await using var transport = new FaultingReplyTransport();
        await using var connection = Connect(transport);
        using var rpc = new RpcClient(connection);
        await connection.ConnectAsync();
        var session = connection.ConnectionClosedToken;
        var closed = HeldSendTransport.Signal();
        using var registration = session.Register(() => closed.TrySetResult());
        transport.QueueResponse(MessageTypes.RpcSubscribeWorker, [0, 0, 0, 0, 0]);
        await using var worker = await rpc.RegisterWorkerAsync(
            RpcWorkerHarness.Route, static (_, _, _) => ValueTask.CompletedTask);
        var correlation = new byte[RpcWire.CorrelationIdLength];
        using var request = RpcWire.EncodeRequest(correlation, RpcWorkerHarness.Route, "work"u8, null);
        transport.QueueIncomingFrame(FrameCodec.Encode(MessageTypes.RpcRequest, request.WrittenMemory.Span));

        try
        {
            await transport.Writing.Task.WaitAsync(Deadline);

            // Act
            await DeliverAsync(connection, transport, FrameCodec.Encode(MessageTypes.RpcLifecycle, [2, .. correlation, 1]));
            transport.FailWrite.TrySetResult();

            // Assert
            await closed.Task.WaitAsync(Deadline);
        }
        finally
        {
            transport.FailWrite.TrySetResult();
            await connection.CloseAsync();
        }
    }

    sealed class FaultingReplyTransport : TestQueuedTransport, ITransport
    {
        internal TaskCompletionSource Writing { get; } = HeldSendTransport.Signal();
        internal TaskCompletionSource FailWrite { get; } = HeldSendTransport.Signal();

        async Task ITransport.SendAsync(ReadOnlyMemory<byte> data, CancellationToken ct)
        {
            if (FrameCodec.DecodeStrict(data).MessageType == MessageTypes.RpcResponse)
            {
                Writing.TrySetResult();
                await FailWrite.Task.WaitAsync(ct);
                throw new OperationCanceledException("custom write failed");
            }

            await SendAsync(data, ct);
        }
    }

    static bool IsRpcResponse(byte[] frame) => FrameCodec.DecodeStrict(frame).MessageType == MessageTypes.RpcResponse;

    static async Task WaitForRetryAdmissionAsync(FitzConnection connection, ManualTimeProvider time)
    {
        using var deadline = new CancellationTokenSource(Deadline);

        while (true)
        {
            try
            {
                using var available = connection.AdmitOneWay(control: true, deadline.Token);
            }
            catch (RequestQueueFullException)
            {
                return;
            }

            await Task.Delay(1, deadline.Token);
            time.Advance(TimeSpan.FromMilliseconds(1));
        }
    }

    static FitzConnection Connect(TestQueuedTransport transport, TimeProvider? time = null, TimeSpan? timeout = null) => new(new ClientConfig(transport.Url)
    {
        MaxFrameSize = 512,
        MaxBufferedReceiveBytes = 2560,
        MaxRequestQueueSize = 0,
        Reconnect = new ReconnectOptions(Enabled: false),
        Heartbeat = new HeartbeatOptions(Enabled: false),
        Timeout = timeout,
    }, () => transport, time ?? TimeProvider.System);

    // Frames are handled one at a time, so once the probe ran the frame before it was handled too.
    static async Task DeliverAsync(FitzConnection connection, TestQueuedTransport transport, byte[] frame)
    {
        var handled = HeldSendTransport.Signal();
        using var probe = connection.RegisterNotificationHandler(MessageTypes.RpcLifecycle, _ => handled.TrySetResult());
        transport.QueueIncomingFrame(frame);
        transport.QueueIncomingFrame(FrameCodec.Encode(MessageTypes.RpcLifecycle, [0]));
        await handled.Task.WaitAsync(Deadline);
    }

    static byte[] Subscribed(ulong id) => ScriptedBroker.Bytes((ref BinaryBufferWriter writer) =>
    {
        writer.WriteU8(0);
        writer.WriteU8(1);
        writer.WriteU64(id);
    });

    static byte[] Notification(ulong id, string route, int body) =>
        FrameCodec.Encode(MessageTypes.NoticeNotify, ScriptedBroker.Bytes((ref BinaryBufferWriter writer) =>
        {
            writer.WriteU64(id);
            writer.WriteString(route);
            writer.WriteLengthPrefixed(Encoding.UTF8.GetBytes(new string('x', body)));
        }));

    static byte[] LeaseSubscribed() => ScriptedBroker.Bytes(static (ref BinaryBufferWriter writer) =>
    {
        writer.WriteU8(0);
        writer.WriteU64(5);
    });

    static byte[] LeaseNotification(string route) => ScriptedBroker.Bytes((ref BinaryBufferWriter writer) =>
    {
        writer.WriteU64(5);
        writer.WriteString(route);
        writer.WriteU32(0);
    });

    static byte[] Inventory(params string[] routes) => ScriptedBroker.Bytes((ref BinaryBufferWriter writer) =>
    {
        writer.WriteU8(0);
        writer.WriteU32((uint)routes.Length);

        foreach (var route in routes)
        {
            writer.WriteString(route);
            writer.WriteString("acq-1");
            writer.WriteU64(1);
            writer.WriteString(DateTimeOffset.UnixEpoch.ToString("O", CultureInfo.InvariantCulture));
            writer.WriteU64(30);
            writer.WriteU32(0);
        }

        writer.WriteU8(0);
    });
}
