using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

/// <summary>
/// The broker counts a request until its final answer, so the client must hold a slot for as long.
/// </summary>
public sealed class InFlightSlotLifetimeTests
{
    const byte QueuedRemoved = 1;
    const byte Forwarded = 2;
    const byte CancellationNotSupported = 3;
    const byte AlreadyCanceled = 4;
    const byte UnknownOrFinished = 5;
    const byte ForwardingFailed = 6;
    static readonly TimeSpan Limit = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task ShouldHoldKvRequestGivenOpenRpcCallsWhenSlotsAreFull()
    {
        // Arrange
        await using var transport = new HeldSendTransport(MessageTypes.KvGet);
        await using var connection = await ConnectAsync(transport, maxInFlight: 2);
        var first = Guid.NewGuid();
        var second = Guid.NewGuid();
        await StartCallAsync(connection, first);
        var secondCall = StartCallAsync(connection, second);

        // Act
        var request = connection.RequestAsync(MessageTypes.KvGet, ReadOnlyMemory<byte>.Empty).AsTask();
        var sentWhileFull = WasSent(transport, MessageTypes.KvGet);
        transport.QueueIncomingFrame(Response(first, final: true));
        await secondCall.WaitAsync(Limit);
        var sentWhileSecondOpen = WasSent(transport, MessageTypes.KvGet);
        transport.QueueIncomingFrame(Response(second, final: true));
        await transport.Written.Task.WaitAsync(Limit);

        // Assert
        Assert.False(sentWhileFull);
        Assert.False(sentWhileSecondOpen);
        Assert.False(request.IsCompleted);
    }

    [Fact]
    public async Task ShouldKeepSlotGivenOpenRpcCallWhenIntermediateResponseArrives()
    {
        // Arrange
        await using var transport = new HeldSendTransport(MessageTypes.KvGet);
        await using var connection = await ConnectAsync(transport, maxInFlight: 2);
        var call = Guid.NewGuid();
        await StartCallAsync(connection, call);
        var request = connection.RequestAsync(MessageTypes.KvGet, ReadOnlyMemory<byte>.Empty).AsTask();

        // Act
        transport.QueueIncomingFrame(Response(call, final: false));
        await RenewAsync(transport, connection);
        var sentAfterIntermediate = WasSent(transport, MessageTypes.KvGet);
        transport.QueueIncomingFrame(Response(call, final: true));
        await transport.Written.Task.WaitAsync(Limit);

        // Assert
        Assert.False(sentAfterIntermediate);
        Assert.False(request.IsCompleted);
    }

    [Theory]
    [InlineData(QueuedRemoved)]
    [InlineData(Forwarded)]
    [InlineData(AlreadyCanceled)]
    [InlineData(UnknownOrFinished)]
    [InlineData(ForwardingFailed)]
    public async Task ShouldFreeSlotGivenCanceledRpcCallWhenCancellationResultArrives(byte status)
    {
        // Arrange
        await using var transport = new HeldSendTransport(MessageTypes.KvGet);
        await using var connection = await ConnectAsync(transport, maxInFlight: 1);
        var call = Guid.NewGuid();
        await StartCallAsync(connection, call);
        var request = connection.RequestAsync(MessageTypes.KvGet, ReadOnlyMemory<byte>.Empty).AsTask();

        // Act
        await CancelCallAsync(connection, call).WaitAsync(Limit);
        var sentBeforeResult = WasSent(transport, MessageTypes.KvGet);
        transport.QueueIncomingFrame(CancellationResult(call, status));
        await transport.Written.Task.WaitAsync(Limit);

        // Assert
        Assert.False(sentBeforeResult);
        Assert.False(request.IsCompleted);
    }

    [Fact]
    public async Task ShouldKeepSlotGivenWorkerThatCannotCancelWhenCancellationResultArrives()
    {
        // Arrange
        await using var transport = new HeldSendTransport(MessageTypes.KvGet);
        await using var connection = await ConnectAsync(transport, maxInFlight: 2);
        var call = Guid.NewGuid();
        await StartCallAsync(connection, call);
        var request = connection.RequestAsync(MessageTypes.KvGet, ReadOnlyMemory<byte>.Empty).AsTask();
        await CancelCallAsync(connection, call).WaitAsync(Limit);

        // Act
        transport.QueueIncomingFrame(CancellationResult(call, CancellationNotSupported));
        await RenewAsync(transport, connection);
        var sentAfterResult = WasSent(transport, MessageTypes.KvGet);
        transport.QueueIncomingFrame(Response(call, final: true));
        await transport.Written.Task.WaitAsync(Limit);

        // Assert
        Assert.False(sentAfterResult);
        Assert.False(request.IsCompleted);
    }

    [Fact]
    public async Task ShouldSendRenewalGivenRpcCallsFillTheOtherSlotsWhenLeaseIsRenewed()
    {
        // Arrange
        await using var transport = new TestQueuedTransport();
        await using var connection = await ConnectAsync(transport, maxInFlight: 4);
        var calls = Enumerable.Range(0, 4).Select(_ => StartCallAsync(connection, Guid.NewGuid())).ToArray();
        var firstRead = connection.RequestAsync(MessageTypes.KvGet, ReadOnlyMemory<byte>.Empty).AsTask();
        var secondRead = connection.RequestAsync(MessageTypes.KvGet, ReadOnlyMemory<byte>.Empty).AsTask();

        // Act
        await RenewAsync(transport, connection);

        // Assert
        Assert.Equal(2, calls.Count(call => call.IsCompletedSuccessfully));
        Assert.Equal(1, transport.SentFrames.Count(frame => FrameCodec.DecodeStrict(frame).MessageType == MessageTypes.KvGet));
        Assert.False(firstRead.IsCompleted || secondRead.IsCompleted);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ShouldKeepSlotGivenAbandonedSentRequestWhenItsReplyIsLate(bool timesOut)
    {
        // Arrange
        var time = new ManualTimeProvider();
        var timeout = TimeSpan.FromSeconds(30);
        await using var transport = new HeldSendTransport(MessageTypes.KvGet);
        await using var connection = await ConnectAsync(transport, maxInFlight: 1, time, timeout);
        using var cancellation = new CancellationTokenSource();
        var abandoned = connection.RequestAsync(MessageTypes.KvPut, ReadOnlyMemory<byte>.Empty, cancellation.Token).AsTask();

        if (timesOut)
            time.Advance(timeout);
        else
            await cancellation.CancelAsync();

        var error = await Record.ExceptionAsync(() => abandoned.WaitAsync(Limit));

        // Act
        var request = connection.RequestAsync(MessageTypes.KvGet, ReadOnlyMemory<byte>.Empty).AsTask();
        var sentBeforeReply = WasSent(transport, MessageTypes.KvGet);
        transport.QueueResponse(MessageTypes.KvPut, [0]);
        await transport.Written.Task.WaitAsync(Limit);

        // Assert
        Assert.Equal(timesOut, error is RequestTimeoutException);
        Assert.False(sentBeforeReply);
        Assert.False(request.IsCompleted);
        Assert.Equal(ConnectionState.Authenticated, connection.State);
    }

    [Theory]
    [InlineData(MessageTypes.KvPut)]
    [InlineData(MessageTypes.RpcRequest)]
    public async Task ShouldFreeSlotGivenRequestCanceledBeforeItsWriteWhenNextRequestArrives(ushort messageType)
    {
        // Arrange
        await using var transport = new HeldSendTransport(messageType) { Turn = HeldSendTransport.Signal() };
        await using var connection = await ConnectAsync(transport, maxInFlight: 1);
        using var cancellation = new CancellationTokenSource();
        Task canceled = messageType == MessageTypes.RpcRequest
            ? StartCallAsync(connection, Guid.NewGuid(), cancellation.Token)
            : connection.RequestAsync(messageType, ReadOnlyMemory<byte>.Empty, cancellation.Token).AsTask();
        await transport.Reached.Task.WaitAsync(Limit);
        await cancellation.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => canceled.WaitAsync(Limit));

        // Act
        transport.QueueResponse(MessageTypes.KvGet, [7]);
        var reply = await connection.RequestAsync(MessageTypes.KvGet, ReadOnlyMemory<byte>.Empty).AsTask().WaitAsync(Limit);

        // Assert
        Assert.Equal([7], reply.ToArray());
    }

    [Fact]
    public async Task ShouldServeRequestsGivenSlotsHeldInLostSessionWhenReconnected()
    {
        // Arrange
        await using var lost = new TestQueuedTransport();
        await using var replacement = new TestQueuedTransport();
        var transports = new Queue<TestQueuedTransport>([lost, replacement]);
        await using var connection = new FitzConnection(
            new ClientConfig(lost.Url) { MaxInFlightRequests = 1, Reconnect = new ReconnectOptions(Backoff: TimeSpan.FromMilliseconds(1)) },
            transports.Dequeue);
        await connection.ConnectAsync();
        var reconnected = HeldSendTransport.Signal();
        using var listener = connection.OnReconnect(_ =>
        {
            reconnected.TrySetResult();
            return ValueTask.CompletedTask;
        });
        await StartCallAsync(connection, Guid.NewGuid());

        // Act
        lost.QueueClosed();
        await reconnected.Task.WaitAsync(Limit);
        replacement.QueueResponse(MessageTypes.KvGet, [7]);
        var reply = await connection.RequestAsync(MessageTypes.KvGet, ReadOnlyMemory<byte>.Empty).AsTask().WaitAsync(Limit);

        // Assert
        Assert.Equal([7], reply.ToArray());
    }

    static async Task<FitzConnection> ConnectAsync(
        TestQueuedTransport transport,
        int maxInFlight,
        TimeProvider? time = null,
        TimeSpan? timeout = null
    )
    {
        var config = new ClientConfig(transport.Url) { MaxInFlightRequests = maxInFlight, Timeout = timeout };
        var connection = new FitzConnection(config, () => transport, time ?? TimeProvider.System);
        await connection.ConnectAsync();
        return connection;
    }

    // Completes once the call is written, as the RPC client's own send does.
    static Task<CancellationToken> StartCallAsync(FitzConnection connection, Guid call, CancellationToken ct = default) =>
        connection.SendInSessionAsync(
            MessageTypes.RpcRequest, Payload((ref BinaryBufferWriter writer) => writer.WriteBytes(call.ToByteArray(bigEndian: true))),
            correlate: true, ct, onWriteAttempt: static () => { }).AsTask();

    static Task<CancellationToken> CancelCallAsync(FitzConnection connection, Guid call) =>
        connection.SendInSessionAsync(
            MessageTypes.RpcCancel,
            Payload((ref BinaryBufferWriter writer) =>
            {
                writer.WriteU8(1);
                writer.WriteBytes(call.ToByteArray(bigEndian: true));
                writer.WriteU8(1);
            }),
            correlate: true, CancellationToken.None, connection.ConnectionClosedToken).AsTask();

    // Uses the reserved slot, and its reply proves that every earlier frame has been handled.
    static async Task RenewAsync(TestQueuedTransport transport, FitzConnection connection)
    {
        transport.QueueResponse(MessageTypes.LeaseRenew, [0]);
        await connection.RequestAsync(MessageTypes.LeaseRenew, ReadOnlyMemory<byte>.Empty).AsTask().WaitAsync(Limit);
    }

    static byte[] Response(Guid call, bool final) => FrameCodec.Encode(MessageTypes.RpcResponse, Payload((ref BinaryBufferWriter writer) =>
    {
        writer.WriteBytes(call.ToByteArray(bigEndian: true));
        writer.WriteU64(0);
        writer.WriteU8(final ? (byte)1 : (byte)0);
        writer.WriteLengthPrefixed([]);
    }));

    static byte[] CancellationResult(Guid call, byte status) => FrameCodec.Encode(MessageTypes.RpcLifecycle, Payload((ref BinaryBufferWriter writer) =>
    {
        writer.WriteU8(4);
        writer.WriteBytes(call.ToByteArray(bigEndian: true));
        writer.WriteU8(status);
    }));

    static byte[] Payload(ScriptedBroker.WritePayload write) => ScriptedBroker.Bytes(write);

    static bool WasSent(TestQueuedTransport transport, ushort messageType) =>
        transport.SentFrames.Any(frame => FrameCodec.DecodeStrict(frame).MessageType == messageType);
}
