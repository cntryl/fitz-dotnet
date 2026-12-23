using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Domains.Lease;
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
    public async Task ShouldTimeOutGivenAcquireStartedBeforeConnectedWhenEverySlotIsTaken()
    {
        // Arrange
        var time = new ManualTimeProvider();
        await using var original = new TestQueuedTransport();
        await using var replacement = new TestQueuedTransport();
        var transports = new Queue<TestQueuedTransport>([original, replacement]);
        var sent = new SentFrameReader(replacement);
        var restoring = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var restore = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var connection = new FitzConnection(new ClientConfig(original.Url)
        {
            Timeout = RequestTimeout,
            MaxInFlightRequests = 4,
            Reconnect = new ReconnectOptions(Backoff: TimeSpan.Zero, MaxBackoff: TimeSpan.Zero),
        }, transports.Dequeue, time);

        // Long polls that nobody answers take every slot that is not kept for renewals, before the
        // session is ready for anyone else.
        using var registration = connection.OnReconnect(async _ =>
        {
            for (var i = 0; i < 3; i++)
            {
                Forget(connection.RequestInSessionAsync(MessageTypes.KvGet, ReadOnlyMemory<byte>.Empty, TimeSpan.FromDays(1), CancellationToken.None).AsTask());
                await sent.NextAsync(MessageTypes.KvGet);
            }

            restoring.SetResult();
            await restore.Task;
        });
        await connection.ConnectAsync();
        await using var leases = new LeaseClient(connection);
        original.QueueClosed();
        await restoring.Task.WaitAsync(Deadline);
        var acquiring = leases.AcquireAsync(Route, Ttl);
        restore.SetResult();
        await connection.ConnectAsync().WaitAsync(Deadline);

        // Act
        for (var i = 0; i < 100 && !acquiring.IsCompleted; i++)
        {
            time.Advance(TimeSpan.FromSeconds(10));
            await Task.Delay(TimeSpan.FromMilliseconds(20));
        }

        var error = await Record.ExceptionAsync(() => acquiring.WaitAsync(TimeSpan.Zero));

        // Assert
        Assert.IsType<RequestTimeoutException>(error);
        Assert.True(FitzRequestOutcome.WasNotSent(error));
        Assert.Equal(0, sent.Count(MessageTypes.LeaseAcquire));
    }

    [Theory]
    // The broker may hold a request for its 30-second wait, then has the timeout to answer: 60 in all.
    [InlineData(0, false)]
    [InlineData(40, true)]
    public async Task ShouldReconnectOnlyOnceOverdueGivenSilentBrokerWhenNextAcquireTimesOut(int startSeconds, bool reconnects)
    {
        // Arrange
        var time = new ManualTimeProvider();
        var lifecycle = new LifecycleProbe();
        var lost = lifecycle.WaitForAsync("connection_lost");
        await using var transport = new TestQueuedTransport();
        var sent = new SentFrameReader(transport);
        await using var client = new FitzClient(new ClientConfig(transport.Url)
        {
            TransportFactory = _ => transport,
            Timeout = RequestTimeout,
            MaxInFlightRequests = 4,
            Reconnect = new ReconnectOptions(false),
            Observability = lifecycle.Observability,
        }, time);
        await client.ConnectAsync();
        using var caller = new CancellationTokenSource();

        for (var i = 0; i < 2; i++)
        {
            Forget(client.Lease.AcquireAsync($"{Route}{i}", Ttl, TimeSpan.FromSeconds(30), caller.Token));
            await sent.NextAsync(MessageTypes.LeaseAcquire);
        }

        await caller.CancelAsync();
        time.Advance(TimeSpan.FromSeconds(startSeconds));

        // Act
        var next = client.Lease.AcquireAsync(Route, Ttl);
        time.Advance(RequestTimeout - TimeSpan.FromSeconds(10));
        time.Advance(TimeSpan.FromSeconds(10));
        var error = await Record.ExceptionAsync(() => next.WaitAsync(Deadline));
        var limit = reconnects ? Deadline : TimeSpan.FromMilliseconds(200);
        var kept = await Record.ExceptionAsync(() => lost.WaitAsync(limit));

        // Assert
        Assert.IsType<RequestTimeoutException>(error);
        Assert.Equal(reconnects, kept is null);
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

    static void Forget(Task task) =>
        _ = task.ContinueWith(static done => _ = done.Exception, TaskScheduler.Default);
}
