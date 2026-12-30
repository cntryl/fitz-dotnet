using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

/// <summary>
/// A BEGIN the caller gave up on can still succeed on the broker. Nobody holds the transaction or
/// session it opened, so the client has to roll it back.
/// </summary>
public sealed class LateBeginReplyTests
{
    const string QueueRoute = "queue://prod/app/jobs";
    static readonly TimeSpan RequestTimeout = TimeSpan.FromSeconds(30);
    static readonly TimeSpan Deadline = TimeSpan.FromSeconds(10);

    [Theory]
    [InlineData(MessageTypes.KvBegin, MessageTypes.KvRollback)]
    [InlineData(MessageTypes.StreamBegin, MessageTypes.StreamRollback)]
    public async Task ShouldRollBackOnceGivenCanceledBeginWhenSuccessReplyArrivesLate(ushort begin, ushort rollback)
    {
        // Arrange
        await using var transport = new TestQueuedTransport();
        var sent = new SentFrameReader(transport);
        await using var client = new FitzClient(Config(transport));
        await client.ConnectAsync();
        using var caller = new CancellationTokenSource();
        var opening = BeginAsync(client, begin, caller.Token);
        await sent.NextAsync(begin);
        await caller.CancelAsync();
        var error = await Record.ExceptionAsync(() => opening.WaitAsync(Deadline));

        // Act
        transport.QueueResponse(begin, BeginReply(begin, 7));
        transport.QueueResponse(rollback, [0]);
        var released = await sent.NextAsync(rollback);
        await RoundTripAsync(client, transport);

        // Assert
        Assert.IsAssignableFrom<OperationCanceledException>(error);
        Assert.Equal(7UL, new BinaryBufferReader(released.Payload).ReadU64());
        Assert.Equal(1, sent.Count(rollback));
        Assert.True(client.IsConnected);
    }

    [Theory]
    [InlineData(MessageTypes.KvBegin, MessageTypes.KvRollback)]
    [InlineData(MessageTypes.StreamBegin, MessageTypes.StreamRollback)]
    public async Task ShouldRollBackGivenTimedOutBeginWhenSuccessReplyArrivesLate(ushort begin, ushort rollback)
    {
        // Arrange
        var time = new ManualTimeProvider();
        await using var transport = new TestQueuedTransport();
        var sent = new SentFrameReader(transport);
        await using var client = new FitzClient(Config(transport), time);
        await client.ConnectAsync();
        var opening = BeginAsync(client, begin);
        await sent.NextAsync(begin);
        time.Advance(RequestTimeout);
        var error = await Record.ExceptionAsync(() => opening.WaitAsync(Deadline));

        // Act
        transport.QueueResponse(begin, BeginReply(begin, 7));
        transport.QueueResponse(rollback, [0]);
        var released = await sent.NextAsync(rollback);

        // Assert
        Assert.IsType<RequestTimeoutException>(error);
        Assert.False(FitzRequestOutcome.WasNotSent(error));
        Assert.Equal(7UL, new BinaryBufferReader(released.Payload).ReadU64());
    }

    [Theory]
    [InlineData(MessageTypes.KvBegin, MessageTypes.KvRollback)]
    [InlineData(MessageTypes.StreamBegin, MessageTypes.StreamRollback)]
    public async Task ShouldNotRollBackGivenCanceledBeginWhenLateReplyIsAnError(ushort begin, ushort rollback)
    {
        // Arrange
        await using var transport = new TestQueuedTransport();
        var sent = new SentFrameReader(transport);
        await using var client = new FitzClient(Config(transport));
        await client.ConnectAsync();
        using var caller = new CancellationTokenSource();
        var opening = BeginAsync(client, begin, caller.Token);
        await sent.NextAsync(begin);
        await caller.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => opening.WaitAsync(Deadline));
        using var failure = new BinaryBufferWriter();
        failure.WriteU8(1);
        failure.WriteU32(TestErrorEnvelope.Fields(1009));
        failure.WriteString("write transaction already open");

        // Act
        transport.QueueResponse(begin, failure.WrittenSpan);
        await RoundTripAsync(client, transport);

        // Assert
        Assert.Equal(0, sent.Count(rollback));
        Assert.True(client.IsConnected);
    }

    [Theory]
    [InlineData(MessageTypes.KvBegin)]
    [InlineData(MessageTypes.StreamBegin)]
    public async Task ShouldSendNothingGivenBeginCanceledBeforeItWasSentWhenSlotFrees(ushort begin)
    {
        // Arrange
        await using var transport = new TestQueuedTransport();
        var sent = new SentFrameReader(transport);
        await using var client = new FitzClient(Config(transport) with { MaxInFlightRequests = 1 });
        await client.ConnectAsync();
        var holder = client.Queue.EnqueueAsync(QueueRoute, "job"u8.ToArray());
        await sent.NextAsync(MessageTypes.QueueEnqueue);
        using var caller = new CancellationTokenSource();
        var opening = BeginAsync(client, begin, caller.Token);

        // Act
        await caller.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => opening.WaitAsync(Deadline));
        transport.QueueResponse(MessageTypes.QueueEnqueue, [0]);
        await holder.WaitAsync(Deadline);
        await RoundTripAsync(client, transport);

        // Assert
        Assert.Equal(0, sent.Count(begin));
    }

    [Theory]
    [InlineData(MessageTypes.KvBegin)]
    [InlineData(MessageTypes.StreamBegin)]
    public async Task ShouldReportNotSentGivenNoFreeSlotWhenBeginTimesOut(ushort begin)
    {
        // Arrange
        var time = new ManualTimeProvider();
        await using var transport = new TestQueuedTransport();
        var sent = new SentFrameReader(transport);
        await using var client = new FitzClient(Config(transport) with { MaxInFlightRequests = 1 }, time);
        await client.ConnectAsync();
        using var worker = new CancellationTokenSource();
        var parked = client.Queue.ReserveAsync(QueueRoute, RequestTimeout, wait: TimeSpan.FromMinutes(5), ct: worker.Token);
        await sent.NextAsync(MessageTypes.QueueReserve);
        var opening = BeginAsync(client, begin);

        // Act
        time.Advance(RequestTimeout);
        var error = await Record.ExceptionAsync(() => opening.WaitAsync(Deadline));

        // Assert
        Assert.IsType<RequestTimeoutException>(error);
        Assert.True(FitzRequestOutcome.WasNotSent(error));
        Assert.Equal(0, sent.Count(begin));
        await worker.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => parked.WaitAsync(Deadline));
    }

    [Fact]
    public async Task ShouldCountOneTimeoutGivenBeginWithoutReplyWhenDeadlinePasses()
    {
        // Arrange
        var time = new ManualTimeProvider();
        var meter = new TimeoutMeter();
        await using var transport = new TestQueuedTransport();
        var sent = new SentFrameReader(transport);
        var config = Config(transport) with { Observability = new FitzObservabilityOptions(Meter: meter) };
        await using var client = new FitzClient(config, time);
        await client.ConnectAsync();
        var opening = BeginAsync(client, MessageTypes.KvBegin);
        await sent.NextAsync(MessageTypes.KvBegin);

        // Act
        time.Advance(RequestTimeout);
        await Assert.ThrowsAsync<RequestTimeoutException>(() => opening.WaitAsync(Deadline));
        time.Advance(RequestTimeout);
        await RoundTripAsync(client, transport);

        // Assert
        Assert.Equal(1, meter.Timeouts);
    }

    [Theory]
    [InlineData(MessageTypes.KvBegin, MessageTypes.KvRollback)]
    [InlineData(MessageTypes.StreamBegin, MessageTypes.StreamRollback)]
    public async Task ShouldLeaveNewSessionAloneGivenCanceledBeginWhenItsSessionEnds(ushort begin, ushort rollback)
    {
        // Arrange
        await using var first = new TestQueuedTransport();
        await using var second = new TestQueuedTransport();
        var sentFirst = new SentFrameReader(first);
        var sentSecond = new SentFrameReader(second);
        var attempts = 0;
        await using var client = new FitzClient(new ClientConfig(first.Url)
        {
            Reconnect = new ReconnectOptions(Backoff: TimeSpan.FromMilliseconds(1)),
            TransportFactory = _ => ++attempts == 1 ? first : second,
        });
        await client.ConnectAsync();
        using var caller = new CancellationTokenSource();
        var opening = BeginAsync(client, begin, caller.Token);
        await sentFirst.NextAsync(begin);
        await caller.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => opening.WaitAsync(Deadline));

        // Act
        first.QueueClosed();
        await sentSecond.NextAsync(MessageTypes.Connect);
        await RoundTripAsync(client, second);

        // Assert
        Assert.Equal(0, sentSecond.Count(begin));
        Assert.Equal(0, sentSecond.Count(rollback));
    }

    [Theory]
    [InlineData(MessageTypes.KvBegin)]
    [InlineData(MessageTypes.StreamBegin)]
    public async Task ShouldDisposePromptlyGivenCanceledBeginWhenNoReplyArrives(ushort begin)
    {
        // Arrange
        await using var transport = new TestQueuedTransport();
        var sent = new SentFrameReader(transport);
        await using var client = new FitzClient(Config(transport));
        await client.ConnectAsync();
        using var caller = new CancellationTokenSource();
        var opening = BeginAsync(client, begin, caller.Token);
        await sent.NextAsync(begin);
        await caller.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => opening.WaitAsync(Deadline));

        // Act
        var error = await Record.ExceptionAsync(() => client.DisposeAsync().AsTask().WaitAsync(Deadline));

        // Assert
        Assert.Null(error);
    }

    static ClientConfig Config(TestQueuedTransport transport) =>
        new(transport.Url) { Timeout = RequestTimeout, TransportFactory = _ => transport };

    static async Task BeginAsync(FitzClient client, ushort begin, CancellationToken ct = default)
    {
        if (begin == MessageTypes.KvBegin)
            _ = await client.Kv.BeginAsync("kv://prod/app/data", ct: ct);
        else
            _ = await client.Stream.BeginAsync("stream://prod/app/events", ct: ct);
    }

    static byte[] BeginReply(ushort begin, ulong id)
    {
        using var reply = new BinaryBufferWriter();
        reply.WriteU8(0);
        reply.WriteU64(id);

        if (begin == MessageTypes.StreamBegin)
            reply.WriteU32(0);

        return reply.Build();
    }

    // The broker answers in order, so anything the earlier replies caused has had its turn.
    static async Task RoundTripAsync(FitzClient client, TestQueuedTransport transport)
    {
        transport.QueueResponse(MessageTypes.QueueEnqueue, [0]);
        _ = await client.Queue.EnqueueAsync(QueueRoute, "barrier"u8.ToArray()).WaitAsync(Deadline);
    }

    sealed class TimeoutMeter : IFitzMeter
    {
        int _timeouts;

        internal int Timeouts => Volatile.Read(ref _timeouts);

        public void Counter(string name, long value, IReadOnlyDictionary<string, object?>? attributes = null)
        {
            if (name == "fitz.request.timeout")
                Interlocked.Increment(ref _timeouts);
        }

        public void Histogram(string name, double value, IReadOnlyDictionary<string, object?>? attributes = null)
        {
        }

        public void Gauge(string name, double value, IReadOnlyDictionary<string, object?>? attributes = null)
        {
        }
    }
}
