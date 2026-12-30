using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Domains.Kv;
using Cntryl.Fitz.Protocol;
using Cntryl.Fitz.Runtime;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class ClientBufferLimitTests
{
    static readonly TimeSpan TestTimeout = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task ShouldKeepSendAdmissionGivenCanceledPublishWhileTransportStillOwnsFrame()
    {
        // Arrange
        var release = HeldSendTransport.Signal();
        await using var transport = new HeldSendTransport(MessageTypes.NoticePublish) { Write = release };
        await using var client = new FitzClient(new ClientConfig(transport.Url)
        {
            MaxRequestQueueSize = 0,
            TransportFactory = _ => transport,
        });
        await client.ConnectAsync();
        using var cancel = new CancellationTokenSource();
        var first = client.Notice.PublishAsync("notice://prod/app/a", "one"u8.ToArray(), cancel.Token);
        await transport.Reached.Task.WaitAsync(TestTimeout);

        // Act
        await cancel.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => first.WaitAsync(TestTimeout));
        var error = await Record.ExceptionAsync(() =>
            client.Notice.PublishAsync("notice://prod/app/a", "two"u8.ToArray()));
        release.SetResult();
        await transport.Written.Task.WaitAsync(TestTimeout);

        // Assert
        Assert.IsType<RequestQueueFullException>(error);
        Assert.True(FitzRequestOutcome.WasNotSent(error));
    }

    [Fact]
    public async Task ShouldRejectOversizedPayloadGivenNegotiatedFrameLimitBeforeTransportSend()
    {
        // Arrange
        await using var transport = new TestQueuedTransport();
        await using var client = new FitzClient(new ClientConfig(transport.Url)
        {
            MaxFrameSize = 512,
            TransportFactory = _ => transport,
        });
        await client.ConnectAsync();

        // Act
        var error = await Record.ExceptionAsync(() =>
            client.Notice.PublishAsync("notice://prod/app/a", new byte[512]));

        // Assert
        Assert.IsType<ProtocolException>(error);
        Assert.True(FitzRequestOutcome.WasNotSent(error));
        Assert.Single(transport.SentFrames);
    }

    [Fact]
    public async Task ShouldRejectContendingTransactionWriteGivenZeroPendingCapacity()
    {
        // Arrange
        var held = new TaskCompletionSource<ReadOnlyMemory<byte>>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var transport = new TestQueuedTransport();
        await using var connection = new FitzConnection(new ClientConfig(transport.Url)
        {
            MaxRequestQueueSize = 0,
        }, () => transport);
        await using var transaction = new KvTransaction(
            (type, _, _) => type == MessageTypes.KvPut ? new ValueTask<ReadOnlyMemory<byte>>(held.Task)
                : ValueTask.FromResult<ReadOnlyMemory<byte>>(new byte[] { 0 }),
            "kv://prod/app/a", 1, context: new HandleContext(TimeProvider.System, Connection: connection));
        var active = transaction.PutAsync("k"u8.ToArray(), "v"u8.ToArray());

        // Act
        var error = await Record.ExceptionAsync(() => transaction.PutAsync("k"u8.ToArray(), new byte[256]));
        held.SetResult(new byte[] { 0 });
        await active.WaitAsync(TestTimeout);

        // Assert
        Assert.IsType<RequestQueueFullException>(error);
        Assert.True(FitzRequestOutcome.WasNotSent(error));
    }

    [Fact]
    public async Task ShouldRejectPublishGivenSendBytesExhaustedAndAllowItWhenWritesFinish()
    {
        // Arrange
        var release = HeldSendTransport.Signal();
        await using var transport = new HeldSendTransport(MessageTypes.NoticePublish) { Write = release };
        await using var client = new FitzClient(new ClientConfig(transport.Url)
        {
            MaxFrameSize = 512,
            MaxBufferedSendBytes = 3840,
            TransportFactory = _ => transport,
        });
        await client.ConnectAsync();
        var payload = new byte[400];
        var first = client.Notice.PublishAsync("notice://prod/app/a", payload);
        await transport.Reached.Task.WaitAsync(TestTimeout);
        var second = client.Notice.PublishAsync("notice://prod/app/a", payload);

        // Act
        var rejected = client.Notice.PublishAsync("notice://prod/app/a", payload);
        release.SetResult();
        await Task.WhenAll(first, second).WaitAsync(TestTimeout);
        var error = await Record.ExceptionAsync(() => rejected.WaitAsync(TestTimeout));
        await client.Notice.PublishAsync("notice://prod/app/a", payload).WaitAsync(TestTimeout);

        // Assert
        Assert.IsType<RequestQueueFullException>(error);
        Assert.True(FitzRequestOutcome.WasNotSent(error));
    }

    [Fact]
    public async Task ShouldFaultDispatchGivenByteLimitReachedBeforeQueueCount()
    {
        // Arrange
        var budget = new BufferBudget(400);
        var entered = HeldSendTransport.Signal();
        var failed = new TaskCompletionSource<Exception>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var release = new ManualResetEventSlim();
        using var mux = new Multiplexer(onDispatchError: (error, _) => failed.TrySetResult(error), receiveBudget: budget);
        mux.SetConnected();
        using var registration = mux.RegisterNotificationHandler(MessageTypes.NoticeNotify, _ =>
        {
            entered.TrySetResult();
            release.Wait(TestTimeout);
        });
        var payload = new byte[128];
        mux.DispatchNotification(MessageTypes.NoticeNotify, payload);
        await entered.Task.WaitAsync(TestTimeout);

        // Act
        mux.DispatchNotification(MessageTypes.NoticeNotify, payload);
        release.Set();
        var outcome = await failed.Task.WaitAsync(TestTimeout);
        await mux.CompleteNotificationDispatchAsync(TestTimeout, CancellationToken.None);

        // Assert
        Assert.IsType<SubscriptionBackpressureException>(outcome);
        Assert.Equal(0, budget.Used);
    }

    [Fact]
    public async Task ShouldSendRpcCleanupAckGivenAllOrdinaryAndControlSendPermitsAreHeld()
    {
        // Arrange
        await using var transport = new TestQueuedTransport();
        await using var connection = new FitzConnection(new ClientConfig(transport.Url)
        {
            MaxRequestQueueSize = 0,
            MaxFrameSize = 512,
            MaxBufferedSendBytes = 3840,
        }, () => transport);
        await connection.ConnectAsync();
        using var first = connection.AdmitOneWay(control: true, CancellationToken.None);
        using var second = connection.AdmitOneWay(control: true, CancellationToken.None);
        Assert.True(connection.TryReserveSendBuffer(2560, out var ordinary));
        using var ordinaryCredit = ordinary;
        using var firstControl = connection.ReserveSendCopy(400, control: true);
        using var secondControl = connection.ReserveSendCopy(400, control: true);
        using var thirdControl = connection.ReserveSendCopy(320, control: true);
        var correlationId = Enumerable.Range(0, 16).Select(static value => (byte)value).ToArray();

        // Act
        await connection.SendRpcCleanupAckAsync(correlationId, connection.ConnectionClosedToken);

        // Assert
        var ack = FrameCodec.DecodeStrict(transport.SentFrames.Last());
        Assert.Equal(MessageTypes.RpcCancel, ack.MessageType);
        Assert.Equal(0UL, ack.CorrelationId);
        Assert.Equal([3, .. correlationId], ack.Payload.ToArray());
    }

    [Fact]
    public async Task ShouldSendConcurrentRpcCleanupAcksGivenReserveIsBusyAndSharedCapacityIsFree()
    {
        // Arrange
        var release = HeldSendTransport.Signal();
        await using var transport = new HeldSendTransport(MessageTypes.RpcCancel) { Write = release };
        await using var connection = new FitzConnection(new ClientConfig(transport.Url)
        {
            MaxRequestQueueSize = 0,
            MaxFrameSize = 512,
        }, () => transport);
        await connection.ConnectAsync();
        var session = connection.ConnectionClosedToken;
        var first = connection.SendRpcCleanupAckAsync(new byte[16], session);
        await transport.Reached.Task.WaitAsync(TestTimeout);

        // Act
        var second = connection.SendRpcCleanupAckAsync(new byte[16], session);
        release.SetResult();
        await Task.WhenAll(first, second).WaitAsync(TestTimeout);

        // Assert
        Assert.Equal(2, transport.SentFrames.Count(frame => FrameCodec.DecodeStrict(frame).MessageType == MessageTypes.RpcCancel));
        Assert.Equal(session, connection.ConnectionClosedToken);
    }

    [Fact]
    public void ShouldReturnBufferedCreditGivenReadAndDiscard()
    {
        // Arrange
        var budget = new BufferBudget(256);
        var buffer = new BufferedChannel<byte[]>(
            System.Threading.Channels.Channel.CreateBounded<byte[]>(2), budget);
        BufferBudget.Credit credit = default;
        Assert.True(buffer.TryWrite([], 128, ref credit));
        Assert.True(buffer.TryWrite([], 128, ref credit));

        // Act
        var full = buffer.TryWrite([], 128, ref credit);
        Assert.True(buffer.TryRead(out _, out var retained));
        buffer.Discard();
        var duringDelivery = budget.Used;
        retained.Dispose();

        // Assert
        Assert.False(full);
        Assert.Equal(128, duringDelivery);
        Assert.Equal(0, budget.Used);
    }
}
