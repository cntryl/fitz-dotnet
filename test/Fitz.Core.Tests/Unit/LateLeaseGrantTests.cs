using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

/// <summary>
/// The broker can still grant a lease the caller has stopped waiting for. The client releases it at
/// once, instead of keeping everyone else out until it expires.
/// </summary>
public sealed class LateLeaseGrantTests
{
    const string Route = "lease://prod/app/leader";
    const byte Acquired = 0;
    const byte Queued = 2;
    const byte AlreadyQueued = 3;
    static readonly TimeSpan RequestTimeout = TimeSpan.FromSeconds(30);
    static readonly TimeSpan Ttl = TimeSpan.FromMinutes(5);
    static readonly TimeSpan GrantGrace = TimeSpan.FromSeconds(5);
    static readonly TimeSpan Deadline = TimeSpan.FromSeconds(10);

    [Theory]
    [InlineData(0)]
    [InlineData(20)]
    public async Task ShouldReleaseLeaseGivenCanceledAcquireWhenGrantArrivesLate(int waitSeconds)
    {
        // Arrange
        await using var transport = new TestQueuedTransport();
        var sent = new SentFrameReader(transport);
        await using var client = new FitzClient(Config(transport));
        await client.ConnectAsync();
        using var caller = new CancellationTokenSource();
        var acquiring = client.Lease.AcquireAsync(Route, Ttl, TimeSpan.FromSeconds(waitSeconds), caller.Token);
        var request = await sent.NextAsync(MessageTypes.LeaseAcquire);
        await caller.CancelAsync();
        var error = await Record.ExceptionAsync(() => acquiring.WaitAsync(Deadline));

        // Act
        transport.QueueResponse(MessageTypes.LeaseRelease, [0]);
        transport.QueueResponse(MessageTypes.LeaseAcquire, Reply(Acquired, 41));
        var release = await sent.NextAsync(MessageTypes.LeaseRelease);

        // Assert
        Assert.IsAssignableFrom<OperationCanceledException>(error);
        AssertReleased(release, OwnerOf(request), 41);
        Assert.True(client.IsConnected);
    }

    [Fact]
    public async Task ShouldReleaseEveryLeaseGivenSeveralCanceledWaitsWhenGrantsArriveLate()
    {
        // Arrange
        await using var transport = new TestQueuedTransport();
        var sent = new SentFrameReader(transport);
        await using var client = new FitzClient(Config(transport));
        await client.ConnectAsync();
        using var caller = new CancellationTokenSource();
        var first = client.Lease.AcquireAsync(Route, Ttl, TimeSpan.FromSeconds(20), caller.Token);
        var firstOwner = OwnerOf(await sent.NextAsync(MessageTypes.LeaseAcquire));
        var second = client.Lease.AcquireAsync(Route, Ttl, TimeSpan.FromSeconds(20), caller.Token);
        var secondOwner = OwnerOf(await sent.NextAsync(MessageTypes.LeaseAcquire));
        await caller.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => first.WaitAsync(Deadline));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => second.WaitAsync(Deadline));

        // Act
        transport.QueueResponse(MessageTypes.LeaseRelease, [0]);
        transport.QueueResponse(MessageTypes.LeaseAcquire, Reply(Acquired, 41));
        var firstRelease = await sent.NextAsync(MessageTypes.LeaseRelease);
        transport.QueueResponse(MessageTypes.LeaseRelease, [0]);
        transport.QueueResponse(MessageTypes.LeaseAcquire, Reply(Acquired, 42));
        var secondRelease = await sent.NextAsync(MessageTypes.LeaseRelease);

        // Assert
        AssertReleased(firstRelease, firstOwner, 41);
        AssertReleased(secondRelease, secondOwner, 42);
    }

    [Fact]
    public async Task ShouldReleaseLeaseGivenElapsedWaitWhenGrantArrivesLate()
    {
        // Arrange
        var time = new ManualTimeProvider();
        var wait = TimeSpan.FromSeconds(20);
        await using var transport = new TestQueuedTransport();
        var sent = new SentFrameReader(transport);
        await using var client = new FitzClient(Config(transport), time);
        await client.ConnectAsync();
        var acquiring = client.Lease.AcquireAsync(Route, Ttl, wait);
        var request = await sent.NextAsync(MessageTypes.LeaseAcquire);
        transport.QueueIncomingFrame(FrameCodec.Encode(
            MessageTypes.LeaseAcquire, Reply(Queued, 0), correlationId: request.CorrelationId));
        time.Advance(wait + GrantGrace);
        var error = await Record.ExceptionAsync(() => acquiring.WaitAsync(Deadline));

        // Act
        transport.QueueResponse(MessageTypes.LeaseRelease, [0]);
        transport.QueueResponse(MessageTypes.LeaseAcquire, Reply(Acquired, 41));
        var release = await sent.NextAsync(MessageTypes.LeaseRelease);

        // Assert
        Assert.IsType<RequestTimeoutException>(error);
        AssertReleased(release, OwnerOf(request), 41);
    }

    [Fact]
    public async Task ShouldSendNothingGivenCanceledWaitWhenLateReplyGrantsNothing()
    {
        // Arrange
        await using var transport = new TestQueuedTransport();
        var sent = new SentFrameReader(transport);
        await using var client = new FitzClient(Config(transport));
        await client.ConnectAsync();
        using var caller = new CancellationTokenSource();
        var acquiring = client.Lease.AcquireAsync(Route, Ttl, TimeSpan.FromSeconds(20), caller.Token);
        await sent.NextAsync(MessageTypes.LeaseAcquire);
        await caller.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => acquiring.WaitAsync(Deadline));

        // Act
        transport.QueueResponse(MessageTypes.LeaseAcquire, Reply(AlreadyQueued, 0));
        transport.QueueResponse(MessageTypes.LeaseAcquire, Reply(Acquired, 43));
        await using var barrier = await client.Lease.AcquireAsync("lease://prod/app/barrier", Ttl).WaitAsync(Deadline);

        // Assert
        Assert.Equal(0, sent.Count(MessageTypes.LeaseRelease));
        Assert.True(client.IsConnected);
        transport.QueueResponse(MessageTypes.LeaseRelease, [0]);
    }

    static ClientConfig Config(TestQueuedTransport transport) =>
        new(transport.Url) { Timeout = RequestTimeout, TransportFactory = _ => transport };

    static byte[] Reply(byte type, ulong token)
    {
        using var reply = new BinaryBufferWriter();
        reply.WriteU8(0);
        reply.WriteU8(type);
        reply.WriteU64(token);
        return reply.Build();
    }

    static string OwnerOf(Frame acquire)
    {
        var request = new BinaryBufferReader(acquire.Payload);
        Assert.Equal(Route, request.ReadString());
        return request.ReadString();
    }

    static void AssertReleased(Frame release, string owner, ulong token)
    {
        var request = new BinaryBufferReader(release.Payload);
        Assert.Equal(Route, request.ReadString());
        Assert.Equal(owner, request.ReadString());
        Assert.Equal(token, request.ReadU64());
        Assert.True(request.IsEof);
    }
}
