using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Domains.Notice;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

/// <summary>One deadline covers a request from the wait for a slot until its answer.</summary>
public sealed class RequestDeadlineTests
{
    const string TimeoutCounter = "fitz.request.timeout";
    static readonly TimeSpan Limit = TimeSpan.FromSeconds(5);
    static readonly TimeSpan RequestTimeout = TimeSpan.FromSeconds(30);
    static readonly TimeSpan LongPoll = TimeSpan.FromMinutes(10);

    readonly ManualTimeProvider _time = new();
    readonly MeterRecorder _meter = new();

    [Theory]
    [InlineData(MessageTypes.KvPut)]
    [InlineData(MessageTypes.RpcRequest)]
    public async Task ShouldFailUnsentGivenOnlySlotTakenWhenTimeoutElapses(ushort messageType)
    {
        // Arrange
        await using var transport = new TestQueuedTransport();
        await using var connection = await ConnectAsync(transport, maxInFlight: 1);
        var held = connection.RequestInSessionAsync(MessageTypes.QueueReserve, ReadOnlyMemory<byte>.Empty, LongPoll).AsTask();
        Task waiting = messageType == MessageTypes.RpcRequest
            ? connection.SendInSessionAsync(messageType, new byte[16], correlate: true, CancellationToken.None).AsTask()
            : connection.RequestAsync(messageType, ReadOnlyMemory<byte>.Empty).AsTask();

        // Act
        _time.Advance(RequestTimeout);
        var error = await Record.ExceptionAsync(() => waiting.WaitAsync(Limit));

        // Assert
        Assert.IsType<RequestTimeoutException>(error);
        Assert.True(FitzRequestOutcome.WasNotSent(error));
        Assert.False(WasSent(transport, messageType));
        Assert.Single(_meter.Named(TimeoutCounter));
        Assert.False(held.IsCompleted);
        Assert.Equal(ConnectionState.Authenticated, connection.State);
    }

    [Fact]
    public async Task ShouldNeverWriteRequestGivenBusyTransportWhenTimeoutElapses()
    {
        // Arrange
        await using var transport = new HeldSendTransport(MessageTypes.KvPut) { Turn = HeldSendTransport.Signal() };
        await using var connection = await ConnectAsync(transport);
        var request = connection.RequestAsync(MessageTypes.KvPut, ReadOnlyMemory<byte>.Empty).AsTask();
        await transport.Reached.Task.WaitAsync(Limit);

        // Act
        _time.Advance(RequestTimeout);
        var error = await Record.ExceptionAsync(() => request.WaitAsync(Limit));
        transport.Turn!.SetResult();
        transport.QueueResponse(MessageTypes.KvGet, [7]);
        await connection.RequestAsync(MessageTypes.KvGet, ReadOnlyMemory<byte>.Empty).AsTask().WaitAsync(Limit);

        // Assert
        Assert.IsType<RequestTimeoutException>(error);
        Assert.True(FitzRequestOutcome.WasNotSent(error));
        Assert.False(WasSent(transport, MessageTypes.KvPut));
        Assert.Single(_meter.Named(TimeoutCounter));
    }

    [Fact]
    public async Task ShouldFinishWriteGivenStartedWriteWhenTimeoutElapses()
    {
        // Arrange
        await using var transport = new HeldSendTransport(MessageTypes.KvPut) { Write = HeldSendTransport.Signal() };
        await using var connection = await ConnectAsync(transport);
        var request = connection.RequestAsync(MessageTypes.KvPut, ReadOnlyMemory<byte>.Empty).AsTask();
        await transport.Reached.Task.WaitAsync(Limit);

        // Act
        _time.Advance(RequestTimeout);
        var error = await Record.ExceptionAsync(() => request.WaitAsync(Limit));
        transport.Write!.SetResult();
        await transport.Written.Task.WaitAsync(Limit);

        // Assert
        Assert.IsType<RequestTimeoutException>(error);
        Assert.False(FitzRequestOutcome.WasNotSent(error));
        Assert.Equal(ConnectionState.Authenticated, connection.State);
    }

    [Fact]
    public async Task ShouldKeepWaitingGivenLongPollWhenOnlyTheTimeoutElapses()
    {
        // Arrange
        await using var transport = new HeldSendTransport(MessageTypes.QueueReserve);
        await using var connection = await ConnectAsync(transport);
        var request = connection.RequestInSessionAsync(MessageTypes.QueueReserve, ReadOnlyMemory<byte>.Empty, LongPoll).AsTask();
        await transport.Written.Task.WaitAsync(Limit);

        // Act
        _time.Advance(LongPoll);
        transport.QueueResponse(MessageTypes.QueueReserve, [7]);
        var response = await request.WaitAsync(Limit);

        // Assert
        Assert.Equal([7], response.Payload.ToArray());
    }

    [Fact]
    public async Task ShouldKeepSessionGivenSubscribeWaitingForSlotWhenTimeoutElapses()
    {
        // Arrange
        await using var transport = new TestQueuedTransport();
        await using var connection = await ConnectAsync(transport, maxInFlight: 1);
        await using var notice = new NoticeClient(connection);
        var session = connection.ConnectionClosedToken;
        _ = connection.RequestInSessionAsync(MessageTypes.QueueReserve, ReadOnlyMemory<byte>.Empty, LongPoll).AsTask();
        var subscribe = notice.SubscribeAsync("notice://prod/app/events");

        // Act
        await _time.WaitForTimerAsync(RequestTimeout);
        _time.Advance(RequestTimeout);
        var error = await Record.ExceptionAsync(() => subscribe.WaitAsync(Limit));

        // Assert
        Assert.IsType<RequestTimeoutException>(error);
        Assert.False(WasSent(transport, MessageTypes.NoticeSubscribe));
        Assert.Equal(session, connection.ConnectionClosedToken);
        Assert.False(session.IsCancellationRequested);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ShouldCountOneTimeoutGivenRetriedReadWhenItsDeadlineEnds(bool waitsForSlot)
    {
        // Arrange
        await using var transport = new HeldSendTransport(MessageTypes.KvGet);
        await using var connection = await ConnectAsync(transport, maxInFlight: 1);

        if (waitsForSlot)
            _ = connection.RequestInSessionAsync(MessageTypes.QueueReserve, ReadOnlyMemory<byte>.Empty, LongPoll).AsTask();

        var read = ReadAsync(connection);

        if (!waitsForSlot)
            await transport.Written.Task.WaitAsync(Limit);

        // Act
        _time.Advance(RequestTimeout);
        var error = await Record.ExceptionAsync(() => read.WaitAsync(Limit));

        // Assert
        Assert.IsType<RequestTimeoutException>(error);
        Assert.Equal(waitsForSlot, FitzRequestOutcome.WasNotSent(error));
        Assert.Single(_meter.Named(TimeoutCounter));
        Assert.Equal("timeout", Assert.Single(_meter.Attribute("fitz.request.count", "outcome")));
    }

    [Fact]
    public async Task ShouldCountNoTimeoutGivenRetriedReadWhenItsCallerCancels()
    {
        // Arrange
        await using var transport = new HeldSendTransport(MessageTypes.KvGet);
        await using var connection = await ConnectAsync(transport);
        using var cancellation = new CancellationTokenSource();
        var read = ReadAsync(connection, cancellation.Token);
        await transport.Written.Task.WaitAsync(Limit);

        // Act
        await cancellation.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => read.WaitAsync(Limit));

        // Assert
        Assert.Empty(_meter.Named(TimeoutCounter));
        Assert.Equal("canceled", Assert.Single(_meter.Attribute("fitz.request.count", "outcome")));
    }

    [Fact]
    public async Task ShouldReportLastFailureGivenRetryBackoffWhenDeadlineEnds()
    {
        // Arrange
        await using var transport = new TestQueuedTransport();
        await using var connection = await ConnectAsync(transport, retryBackoff: TimeSpan.FromMinutes(5));
        var read = connection.ExecuteWithRetryAsync<int>(
            RetryOperations.KvGet, _ => throw new IOException("The peer reset the connection.")).AsTask();

        // Act
        _time.Advance(RequestTimeout);
        var error = await Record.ExceptionAsync(() => read.WaitAsync(Limit));

        // Assert
        Assert.IsType<IOException>(Assert.IsType<RequestTimeoutException>(error).InnerException);
        Assert.Single(_meter.Named(TimeoutCounter));
    }

    async Task<FitzConnection> ConnectAsync(TestQueuedTransport transport, int maxInFlight = 64, TimeSpan? retryBackoff = null)
    {
        var config = new ClientConfig(transport.Url)
        {
            MaxInFlightRequests = maxInFlight,
            Timeout = RequestTimeout,
            Retry = new RetryOptions(true, MaxAttempts: 3, Backoff: retryBackoff, MaxBackoff: retryBackoff),
            Observability = new FitzObservabilityOptions(Meter: _meter),
        };
        var connection = new FitzConnection(config, () => transport, _time);
        await connection.ConnectAsync();
        return connection;
    }

    static Task<ReadOnlyMemory<byte>> ReadAsync(FitzConnection connection, CancellationToken ct = default) =>
        connection.RequestWithRetryAsync(RetryOperations.KvGet, MessageTypes.KvGet, ReadOnlyMemory<byte>.Empty, ct).AsTask();

    static bool WasSent(TestQueuedTransport transport, ushort messageType) =>
        transport.SentFrames.Any(frame => FrameCodec.DecodeStrict(frame).MessageType == messageType);
}
