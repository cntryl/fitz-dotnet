using System.Collections.Concurrent;
using Cntryl.Fitz.Protocol;
using Cntryl.Fitz.Runtime;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class SubscriptionDisposalTests
{
    const string First = "notice://prod/app/first";
    const string Second = "notice://prod/app/second";
    static readonly TimeSpan CleanupBudget = TimeSpan.FromSeconds(5);
    static readonly TimeSpan Deadline = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task ShouldRestoreOnlyLiveSubscriptionsGivenHandleDisposedDuringOutageWhenReconnecting()
    {
        // Arrange
        var time = new ManualTimeProvider();
        var open = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reconnected = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var original = new TestQueuedTransport();
        await using var replacement = new GatedTransport(open.Task);
        var connects = 0;
        await using var client = new FitzClient(new ClientConfig(original.Url)
        {
            TransportFactory = _ => Interlocked.Increment(ref connects) == 1 ? original : replacement,
            Reconnect = new ReconnectOptions(Backoff: TimeSpan.Zero, MaxBackoff: TimeSpan.Zero),
            Observability = new FitzObservabilityOptions(OnLifecycleEvent: evt =>
            {
                if (evt.Event == "reconnect_succeeded")
                    reconnected.TrySetResult();
            }),
        }, time);
        await client.ConnectAsync();
        original.QueueResponse(MessageTypes.NoticeSubscribe, SubscribeReply(55));
        original.QueueResponse(MessageTypes.NoticeSubscribe, SubscribeReply(56));
        var disposed = await client.Notice.SubscribeAsync(First);
        _ = await client.Notice.SubscribeAsync(Second);
        replacement.QueueResponse(MessageTypes.NoticeSubscribe, SubscribeReply(57));
        replacement.QueueResponse(MessageTypes.NoticeSubscribe, SubscribeReply(58));
        original.QueueClosed();
        await replacement.Connecting.Task.WaitAsync(Deadline);

        // Act
        var disposing = disposed.DisposeAsync().AsTask();
        await time.WaitForTimerAsync(CleanupBudget);
        time.Advance(CleanupBudget);
        await disposing.WaitAsync(Deadline);
        open.SetResult();
        await reconnected.Task.WaitAsync(Deadline);

        // Assert
        Assert.Equal([Second], SubscribedPatterns(replacement));
        Assert.True(disposed.Completion.IsCompletedSuccessfully);
    }

    [Fact]
    public async Task ShouldWithdrawAfterRestoreGivenOtherDomainStillRestoringWhenHandleIsDisposed()
    {
        // Arrange
        var time = new ManualTimeProvider();
        var lifecycle = new LifecycleProbe();
        await using var original = new TestQueuedTransport();
        await using var replacement = new TestQueuedTransport();
        var sent = new SentFrameReader(replacement);
        var connects = 0;
        await using var client = new FitzClient(new ClientConfig(original.Url)
        {
            TransportFactory = _ => Interlocked.Increment(ref connects) == 1 ? original : replacement,
            Reconnect = new ReconnectOptions(Backoff: TimeSpan.Zero, MaxBackoff: TimeSpan.Zero),
            Observability = lifecycle.Observability,
        }, time);
        await client.ConnectAsync();
        original.QueueResponse(MessageTypes.NoticeSubscribe, SubscribeReply(55));
        original.QueueResponse(MessageTypes.KvSubscribe, KvSubscribeReply(56));
        var disposed = await client.Notice.SubscribeAsync(First);
        _ = await client.Kv.SubscribeAsync("kv://prod/app/rows");
        var restored = lifecycle.WaitForAsync("reconnect_succeeded");
        replacement.QueueResponse(MessageTypes.NoticeSubscribe, SubscribeReply(57));
        original.QueueClosed();
        await sent.NextAsync(MessageTypes.KvSubscribe);

        // Act
        var disposing = disposed.DisposeAsync().AsTask();
        await time.WaitForTimerAsync(CleanupBudget);
        time.Advance(CleanupBudget);
        await disposing.WaitAsync(Deadline);
        await time.WaitForTimerAsync(TimeSpan.FromMilliseconds(250)).WaitAsync(Deadline);
        replacement.QueueResponse(MessageTypes.KvSubscribe, KvSubscribeReply(58));
        await restored;
        replacement.QueueResponse(MessageTypes.NoticeUnsubscribe, [0]);
        time.Advance(TimeSpan.FromMilliseconds(250));
        await sent.NextAsync(MessageTypes.NoticeUnsubscribe);

        // Assert
        Assert.Equal(2, connects);
        Assert.True(client.IsConnected);
        Assert.True(disposed.Completion.IsCompletedSuccessfully);
    }

    [Fact]
    public async Task ShouldWithdrawInBackgroundGivenBudgetExpiredBeforeSendingWhenHandleIsDisposed()
    {
        // Arrange
        var time = new ManualTimeProvider();
        var firstReply = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var wire = new ScriptedWire
        {
            Unsubscribe = pattern => pattern == First ? firstReply.Task : Task.CompletedTask,
        };
        await using var table = wire.CreateTable(time);
        var first = await SubscribeAsync(table, First);
        var queued = await SubscribeAsync(table, Second);
        var removing = first.UnsubscribeAsync().AsTask();

        // Act
        var disposing = queued.DisposeAsync().AsTask();
        await time.WaitForTimerAsync(CleanupBudget);
        time.Advance(CleanupBudget);
        await disposing.WaitAsync(Deadline);
        firstReply.SetResult();
        await removing.WaitAsync(Deadline);
        await table.RestoreAsync(CancellationToken.None);
        await wire.WaitForUnsubscribesAsync(2).WaitAsync(Deadline);

        // Assert
        Assert.Equal([First, Second], wire.Subscribed);
        Assert.Equal([First, Second], wire.Unsubscribed);
        Assert.True(queued.Completion.IsCompletedSuccessfully);
    }

    [Fact]
    public async Task ShouldNotRestoreSubscriptionGivenRefusalAfterBudgetExpiredWhenHandleIsDisposed()
    {
        // Arrange
        var time = new ManualTimeProvider();
        var reply = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var wire = new ScriptedWire { Unsubscribe = _ => reply.Task };
        await using var table = wire.CreateTable(time);
        var handle = await SubscribeAsync(table, First);

        // Act
        var disposing = handle.DisposeAsync().AsTask();
        await time.WaitForTimerAsync(CleanupBudget);
        time.Advance(CleanupBudget);
        await disposing.WaitAsync(Deadline);
        reply.SetException(new NoticeException("refused", "UNSUBSCRIBE_FAILED"));
        await table.RestoreAsync(CancellationToken.None);

        // Assert
        Assert.Equal([First], wire.Subscribed);
        Assert.True(handle.Completion.IsCompletedSuccessfully);
    }

    [Fact]
    public async Task ShouldNotRestoreSubscriptionGivenRefusedCleanupWhenHandleOverflowed()
    {
        // Arrange
        var wire = new ScriptedWire
        {
            Unsubscribe = static _ => Task.FromException(new NoticeException("refused", "UNSUBSCRIBE_FAILED")),
        };
        await using var table = wire.CreateTable(bufferCapacity: 1);
        var handle = await SubscribeAsync(table, First);
        wire.Notify();

        // Act
        wire.Notify();
        await Assert.ThrowsAsync<SubscriptionBackpressureException>(() => handle.Completion.WaitAsync(Deadline));
        await table.RestoreAsync(CancellationToken.None);

        // Assert
        Assert.Equal([First], wire.Subscribed);
    }

    [Fact]
    public async Task ShouldWithdrawSubscriptionGivenRefusedUnsubscribeAllWhenHandleWasDisposedMeanwhile()
    {
        // Arrange
        var time = new ManualTimeProvider();
        var reply = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var wire = new ScriptedWire();
        await using var table = wire.CreateTable(time);
        var handle = await SubscribeAsync(table, First);
        var removing = table.RemoveAllAsync((_, _) => reply.Task, CancellationToken.None);
        var disposing = handle.DisposeAsync().AsTask();
        await time.WaitForTimerAsync(CleanupBudget);
        time.Advance(CleanupBudget);
        await disposing.WaitAsync(Deadline);

        // Act
        reply.SetException(new NoticeException("refused", "UNSUBSCRIBE_ALL_FAILED"));
        await Assert.ThrowsAsync<NoticeException>(() => removing.WaitAsync(Deadline));
        await table.RestoreAsync(CancellationToken.None);

        // Assert
        Assert.Equal([First], wire.Subscribed);
        Assert.Equal([First], wire.Unsubscribed);
        Assert.True(handle.Completion.IsCompletedSuccessfully);
    }

    [Fact]
    public async Task ShouldResetSessionGivenRefusedUnsubscribeWhenHandleIsDisposed()
    {
        // Arrange
        var lost = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var transport = new TestQueuedTransport();
        await using var client = new FitzClient(new ClientConfig(transport.Url)
        {
            TransportFactory = _ => transport,
            Reconnect = new ReconnectOptions(Enabled: false),
            Observability = new FitzObservabilityOptions(OnLifecycleEvent: evt =>
            {
                if (evt.Event == "connection_lost")
                    lost.TrySetResult();
            }),
        });
        await client.ConnectAsync();
        transport.QueueResponse(MessageTypes.NoticeSubscribe, SubscribeReply(55));
        var handle = await client.Notice.SubscribeAsync(First);
        transport.QueueResponse(MessageTypes.NoticeUnsubscribe, Refusal());

        // Act
        await handle.DisposeAsync();

        // Assert
        await lost.Task.WaitAsync(Deadline);
        Assert.True(handle.Completion.IsCompletedSuccessfully);
    }

    [Fact]
    public async Task ShouldAskOwnerToEndLocallyGivenFailedUnsubscribeWhenHandleIsDisposed()
    {
        // Arrange
        var canceled = new List<bool>();
        var handle = new NoticeSubscription(First, ct =>
        {
            canceled.Add(ct.IsCancellationRequested);
            return ValueTask.FromException(new ConnectionException("connection lost"));
        });

        // Act
        await handle.DisposeAsync();

        // Assert
        Assert.Equal([false, true], canceled);
    }

    static Task<NoticeSubscription> SubscribeAsync(SubscriptionTable<NoticeMessage> table, string pattern) =>
        table.SubscribeReaderAsync(
            pattern,
            static (route, notifications, unsubscribe, completion, time) => new NoticeSubscription(route, notifications, unsubscribe, completion, time),
            CancellationToken.None);

    static List<string> SubscribedPatterns(TestQueuedTransport transport) =>
    [
        .. transport.SentFrames
            .Select(frame => FrameCodec.DecodeStrict(frame))
            .Where(frame => frame.MessageType == MessageTypes.NoticeSubscribe)
            .Select(frame => new BinaryBufferReader(frame.Payload).ReadString()),
    ];

    static byte[] SubscribeReply(ulong id)
    {
        using var writer = new BinaryBufferWriter();
        writer.WriteU8(0);
        writer.WriteU8(1);
        writer.WriteU64(id);
        return writer.Build();
    }

    static byte[] KvSubscribeReply(ulong id)
    {
        using var writer = new BinaryBufferWriter();
        writer.WriteU8(0);
        writer.WriteU64(id);
        return writer.Build();
    }

    static byte[] Refusal()
    {
        using var writer = new BinaryBufferWriter();
        writer.WriteU8(1);
        writer.WriteU32(TestErrorEnvelope.Fields(FitzErrorCodes.NoticeInvalidPattern));
        writer.WriteString("refused");
        return writer.Build();
    }

    // Holds a connection attempt open, so the outage lasts until the test ends it.
    sealed class GatedTransport(Task open) : TestQueuedTransport
    {
        internal TaskCompletionSource Connecting { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override async Task ConnectAsync(CancellationToken ct = default)
        {
            Connecting.TrySetResult();
            await open.WaitAsync(ct);
            await base.ConnectAsync(ct);
        }
    }

    // Records requests and scripts the outcome of UNSUBSCRIBE; SUBSCRIBE always succeeds.
    sealed class ScriptedWire
    {
        Action<ReadOnlyMemory<byte>>? _notify;

        // The table also sends from background work, so tests must be able to read these meanwhile.
        internal ConcurrentQueue<string> Subscribed { get; } = [];

        internal ConcurrentQueue<string> Unsubscribed { get; } = [];

        internal Func<string, Task> Unsubscribe { get; init; } = static _ => Task.CompletedTask;

        internal SubscriptionTable<NoticeMessage> CreateTable(TimeProvider? time = null, int bufferCapacity = 8) => new(
            this,
            "notice",
            MessageTypes.NoticeNotify,
            (_, handler) =>
            {
                _notify = handler;
                return new TestRegistration();
            },
            dispatchAsyncHandler: null,
            bufferCapacity,
            (pattern, _, _) =>
            {
                Subscribed.Enqueue(pattern);
                return Task.FromResult((ulong)Subscribed.Count);
            },
            (pattern, _, _, _) =>
            {
                Unsubscribed.Enqueue(pattern);
                return Unsubscribe(pattern);
            },
            static payload => new DecodedNotification<NoticeMessage>(1, First, new NoticeMessage(First, payload)),
            time);

        internal void Notify() => _notify!(ReadOnlyMemory<byte>.Empty);

        internal async Task WaitForUnsubscribesAsync(int count)
        {
            while (Unsubscribed.Count < count)
                await Task.Delay(TimeSpan.FromMilliseconds(1));
        }
    }
}
