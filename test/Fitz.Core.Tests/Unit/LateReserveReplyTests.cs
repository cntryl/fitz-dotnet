using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

/// <summary>
/// A waiting RESERVE the caller gave up on can still be handed messages. The client returns them
/// at once, instead of leaving them hidden until their lease expires.
/// </summary>
public sealed class LateReserveReplyTests
{
    const string QueueRoute = "queue://prod/app/jobs";
    static readonly TimeSpan RequestTimeout = TimeSpan.FromSeconds(30);
    static readonly TimeSpan PollWait = TimeSpan.FromSeconds(20);
    static readonly TimeSpan Lease = TimeSpan.FromMinutes(5);
    static readonly TimeSpan Deadline = TimeSpan.FromSeconds(10);

    [Theory]
    [InlineData(QueueRoute)]
    [InlineData("queue://prod/app/*")]
    public async Task ShouldReturnEveryItemGivenCanceledReserveWhenReplyArrivesLate(string pattern)
    {
        // Arrange
        await using var transport = new TestQueuedTransport();
        var sent = new SentFrameReader(transport);
        await using var client = new FitzClient(Config(transport));
        await client.ConnectAsync();
        using var caller = new CancellationTokenSource();
        var reserving = client.Queue.ReserveAsync(pattern, Lease, batchSize: 2, wait: PollWait, ct: caller.Token);
        await sent.NextAsync(MessageTypes.QueueReserve);
        await caller.CancelAsync();
        var error = await Record.ExceptionAsync(() => reserving.WaitAsync(Deadline));

        // Act
        transport.QueueResponse(MessageTypes.QueueNack, [0]);
        transport.QueueResponse(MessageTypes.QueueNack, [0]);
        transport.QueueResponse(MessageTypes.QueueReserve, ReserveReply(pattern, 11, 12));
        var first = await sent.NextAsync(MessageTypes.QueueNack);
        var second = await sent.NextAsync(MessageTypes.QueueNack);
        await RoundTripAsync(client, transport);

        // Assert
        Assert.IsAssignableFrom<OperationCanceledException>(error);
        AssertReturned(first, 11);
        AssertReturned(second, 12);
        Assert.Equal(2, sent.Count(MessageTypes.QueueNack));
        Assert.True(client.IsConnected);
    }

    [Fact]
    public async Task ShouldReturnItemGivenTimedOutReserveWhenReplyArrivesLate()
    {
        // Arrange
        var time = new ManualTimeProvider();
        await using var transport = new TestQueuedTransport();
        var sent = new SentFrameReader(transport);
        await using var client = new FitzClient(Config(transport), time);
        await client.ConnectAsync();
        var reserving = client.Queue.ReserveAsync(QueueRoute, Lease, wait: PollWait);
        await sent.NextAsync(MessageTypes.QueueReserve);
        time.Advance(RequestTimeout + PollWait - TimeSpan.FromTicks(1));
        var endedEarly = reserving.IsCompleted;
        time.Advance(TimeSpan.FromTicks(1));
        var error = await Record.ExceptionAsync(() => reserving.WaitAsync(Deadline));

        // Act
        transport.QueueResponse(MessageTypes.QueueNack, [0]);
        transport.QueueResponse(MessageTypes.QueueReserve, ReserveReply(QueueRoute, 11));
        var returned = await sent.NextAsync(MessageTypes.QueueNack);

        // Assert
        Assert.False(endedEarly);
        Assert.IsType<RequestTimeoutException>(error);
        AssertReturned(returned, 11);
    }

    [Fact]
    public async Task ShouldReturnRemainingItemsGivenRejectedNackWhenReplyArrivesLate()
    {
        // Arrange
        await using var transport = new TestQueuedTransport();
        var sent = new SentFrameReader(transport);
        await using var client = new FitzClient(Config(transport));
        await client.ConnectAsync();
        using var caller = new CancellationTokenSource();
        var reserving = client.Queue.ReserveAsync(QueueRoute, Lease, batchSize: 2, wait: PollWait, ct: caller.Token);
        await sent.NextAsync(MessageTypes.QueueReserve);
        await caller.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => reserving.WaitAsync(Deadline));
        using var rejection = new BinaryBufferWriter();
        rejection.WriteU8(1);
        rejection.WriteU32(TestErrorEnvelope.Fields(4050));
        rejection.WriteString("InvalidToken");

        // Act
        transport.QueueResponse(MessageTypes.QueueNack, rejection.WrittenSpan);
        transport.QueueResponse(MessageTypes.QueueNack, [0]);
        transport.QueueResponse(MessageTypes.QueueReserve, ReserveReply(QueueRoute, 11, 12));
        var first = await sent.NextAsync(MessageTypes.QueueNack);
        var second = await sent.NextAsync(MessageTypes.QueueNack);

        // Assert
        AssertReturned(first, 11);
        AssertReturned(second, 12);
        Assert.True(client.IsConnected);
    }

    [Fact]
    public async Task ShouldSendNothingGivenCanceledReserveWhenLateReplyIsEmpty()
    {
        // Arrange
        await using var transport = new TestQueuedTransport();
        var sent = new SentFrameReader(transport);
        await using var client = new FitzClient(Config(transport));
        await client.ConnectAsync();
        using var caller = new CancellationTokenSource();
        var reserving = client.Queue.ReserveAsync(QueueRoute, Lease, wait: PollWait, ct: caller.Token);
        await sent.NextAsync(MessageTypes.QueueReserve);
        await caller.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => reserving.WaitAsync(Deadline));

        // Act
        transport.QueueResponse(MessageTypes.QueueReserve, ReserveReply(QueueRoute));
        await RoundTripAsync(client, transport);

        // Assert
        Assert.Equal(0, sent.Count(MessageTypes.QueueNack));
        Assert.True(client.IsConnected);
    }

    static ClientConfig Config(TestQueuedTransport transport) =>
        new(transport.Url) { Timeout = RequestTimeout, TransportFactory = _ => transport };

    // A wildcard RESERVE names the route of each item; an exact one does not.
    static byte[] ReserveReply(string pattern, params ulong[] ids)
    {
        using var reply = new BinaryBufferWriter();
        reply.WriteU8(0);
        reply.WriteU32((uint)ids.Length);

        foreach (var id in ids)
        {
            if (pattern != QueueRoute)
                reply.WriteString(QueueRoute);

            reply.WriteU64(id);
            reply.WriteU64(id + 100);
            reply.WriteLengthPrefixed("job"u8);
        }

        return reply.Build();
    }

    static void AssertReturned(Frame nack, ulong id)
    {
        var request = new BinaryBufferReader(nack.Payload);
        Assert.Equal(QueueRoute, request.ReadString());
        Assert.Equal(id, request.ReadU64());
        Assert.Equal(id + 100, request.ReadU64());
        Assert.Equal(0UL, request.ReadU64());
        Assert.True(request.IsEof);
    }

    static async Task RoundTripAsync(FitzClient client, TestQueuedTransport transport)
    {
        transport.QueueResponse(MessageTypes.QueueEnqueue, [0]);
        _ = await client.Queue.EnqueueAsync(QueueRoute, "barrier"u8.ToArray()).WaitAsync(Deadline);
    }
}
