using System.Globalization;
using System.Text;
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
