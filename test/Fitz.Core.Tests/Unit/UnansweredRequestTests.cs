using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

/// <summary>
/// An abandoned request keeps its slot until the broker answers it. If the broker never does, only
/// a new session gives the slot back.
/// </summary>
public sealed class UnansweredRequestTests
{
    static readonly TimeSpan Limit = TimeSpan.FromSeconds(5);
    static readonly TimeSpan RequestTimeout = TimeSpan.FromSeconds(30);
    static readonly TimeSpan LongPoll = TimeSpan.FromMinutes(10);

    readonly ManualTimeProvider _time = new();
    readonly TaskCompletionSource _reconnected = HeldSendTransport.Signal();

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ShouldReconnectGivenUnansweredRequestsInEverySlotWhenNextRequestTimesOut(bool timedOut)
    {
        // Arrange
        await using var unanswered = new TestQueuedTransport();
        await using var replacement = new TestQueuedTransport();
        await using var connection = await ConnectAsync(maxInFlight: 4, unanswered, replacement);
        using var cancellation = new CancellationTokenSource();
        var abandoned = Enumerable.Range(0, 3)
            .Select(_ => connection.RequestAsync(MessageTypes.KvPut, ReadOnlyMemory<byte>.Empty, cancellation.Token).AsTask())
            .ToArray();

        if (timedOut)
            _time.Advance(RequestTimeout);
        else
            await cancellation.CancelAsync();

        foreach (var request in abandoned)
            _ = await Record.ExceptionAsync(() => request.WaitAsync(Limit));

        // Act
        var waiting = connection.RequestAsync(MessageTypes.KvGet, ReadOnlyMemory<byte>.Empty).AsTask();
        _time.Advance(RequestTimeout);
        var error = await Record.ExceptionAsync(() => waiting.WaitAsync(Limit));
        await _reconnected.Task.WaitAsync(Limit);
        var reply = await GetAsync(connection, replacement);

        // Assert
        Assert.IsType<RequestTimeoutException>(error);
        Assert.True(FitzRequestOutcome.WasNotSent(error));
        Assert.Equal([7], reply);
    }

    [Fact]
    public async Task ShouldReconnectGivenUnansweredRpcCancellationWhenNextRequestTimesOut()
    {
        // Arrange
        await using var unanswered = new TestQueuedTransport();
        await using var replacement = new TestQueuedTransport();
        await using var connection = await ConnectAsync(maxInFlight: 1, unanswered, replacement);
        var cancel = new byte[18];
        cancel[0] = cancel[17] = 1;
        await connection.SendInSessionAsync(MessageTypes.RpcRequest, new byte[16], correlate: true, CancellationToken.None).AsTask().WaitAsync(Limit);
        await connection.SendInSessionAsync(MessageTypes.RpcCancel, cancel, correlate: true, CancellationToken.None).AsTask().WaitAsync(Limit);

        // Act
        var waiting = connection.RequestAsync(MessageTypes.KvGet, ReadOnlyMemory<byte>.Empty).AsTask();
        _time.Advance(RequestTimeout);
        var error = await Record.ExceptionAsync(() => waiting.WaitAsync(Limit));
        await _reconnected.Task.WaitAsync(Limit);
        var reply = await GetAsync(connection, replacement);

        // Assert
        Assert.IsType<RequestTimeoutException>(error);
        Assert.Equal([7], reply);
    }

    [Fact]
    public async Task ShouldReconnectGivenCallersThatGiveUpEarlyWhenNoSlotFreesForAWholeTimeout()
    {
        // Arrange
        await using var unanswered = new TestQueuedTransport();
        await using var replacement = new TestQueuedTransport();
        await using var connection = await ConnectAsync(maxInFlight: 1, unanswered, replacement);
        await AbandonAsync(connection, MessageTypes.KvPut);

        // Act
        for (var caller = 0; caller < 3; caller++)
        {
            using var cancellation = new CancellationTokenSource();
            var waiting = connection.RequestAsync(MessageTypes.KvGet, ReadOnlyMemory<byte>.Empty, cancellation.Token).AsTask();
            _time.Advance(RequestTimeout / 3);
            await cancellation.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => waiting.WaitAsync(Limit));
        }

        await _reconnected.Task.WaitAsync(Limit);
        var reply = await GetAsync(connection, replacement);

        // Assert
        Assert.Equal([7], reply);
    }

    [Theory]
    [InlineData(MessageTypes.RpcRequest, false)]
    [InlineData(MessageTypes.QueueReserve, false)]
    [InlineData(MessageTypes.QueueReserve, true)]
    [InlineData(MessageTypes.LeaseAcquire, true)]
    public async Task ShouldKeepSessionGivenSlotTheBrokerMayStillHoldWhenNextRequestTimesOut(ushort messageType, bool abandoned)
    {
        // Arrange
        await using var transport = new TestQueuedTransport();
        await using var connection = await ConnectAsync(maxInFlight: 1, transport);
        var session = connection.ConnectionClosedToken;

        if (abandoned)
            await AbandonAsync(connection, messageType);
        else if (messageType == MessageTypes.RpcRequest)
            await connection.SendInSessionAsync(messageType, new byte[16], correlate: true, CancellationToken.None).AsTask().WaitAsync(Limit);
        else
            _ = connection.RequestInSessionAsync(messageType, ReadOnlyMemory<byte>.Empty, LongPoll).AsTask();

        // Act
        var waiting = connection.RequestAsync(MessageTypes.KvGet, ReadOnlyMemory<byte>.Empty).AsTask();
        _time.Advance(RequestTimeout);
        var error = await Record.ExceptionAsync(() => waiting.WaitAsync(Limit));

        if (messageType == MessageTypes.RpcRequest)
            transport.QueueIncomingFrame(FrameCodec.Encode(MessageTypes.RpcResponse, FinalResponse()));
        else
            transport.QueueResponse(messageType, [0]);

        var reply = await GetAsync(connection, transport);

        // Assert
        Assert.IsType<RequestTimeoutException>(error);
        Assert.Equal([7], reply);
        Assert.Equal(session, connection.ConnectionClosedToken);
    }

    async Task<FitzConnection> ConnectAsync(int maxInFlight, params TestQueuedTransport[] sessions)
    {
        var transports = new Queue<TestQueuedTransport>(sessions);
        var config = new ClientConfig(sessions[0].Url)
        {
            MaxInFlightRequests = maxInFlight,
            Timeout = RequestTimeout,
            Reconnect = new ReconnectOptions(Backoff: TimeSpan.Zero, MaxBackoff: TimeSpan.Zero),
        };
        var connection = new FitzConnection(config, transports.Dequeue, _time);
        _ = connection.OnReconnect(_ =>
        {
            _reconnected.TrySetResult();
            return ValueTask.CompletedTask;
        });
        await connection.ConnectAsync();
        return connection;
    }

    // Sends a request that its caller then gives up on, as a queue or lease client does.
    static async Task AbandonAsync(FitzConnection connection, ushort messageType)
    {
        using var cancellation = new CancellationTokenSource();
        var extra = messageType == MessageTypes.QueueReserve ? LongPoll : TimeSpan.Zero;
        var request = connection.RequestInSessionAsync(messageType, ReadOnlyMemory<byte>.Empty, extra, cancellation.Token).AsTask();
        await cancellation.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => request.WaitAsync(Limit));
    }

    static async Task<byte[]> GetAsync(FitzConnection connection, TestQueuedTransport transport)
    {
        transport.QueueResponse(MessageTypes.KvGet, [7]);
        return (await connection.RequestAsync(MessageTypes.KvGet, ReadOnlyMemory<byte>.Empty).AsTask().WaitAsync(Limit)).ToArray();
    }

    static byte[] FinalResponse() => ScriptedBroker.Bytes(static writer =>
    {
        writer.WriteBytes(new byte[16]);
        writer.WriteU64(0);
        writer.WriteU8(1);
        writer.WriteLengthPrefixed([]);
    });
}
