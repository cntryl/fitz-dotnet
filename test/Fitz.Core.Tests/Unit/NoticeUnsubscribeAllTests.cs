using System.Text;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class NoticeUnsubscribeAllTests
{
    const string Route = "notice://prod/app/events";
    const ulong FirstId = 55;
    const ulong RestoredId = 77;
    static readonly TimeSpan Deadline = TimeSpan.FromSeconds(5);
    static readonly TimeSpan RequestTimeout = TimeSpan.FromSeconds(19);

    [Fact]
    public async Task ShouldReceiveOnNewSessionGivenCancellationAfterSendWhenUnsubscribingAll()
    {
        // Arrange
        await using var broker = new Broker();
        using var cancel = new CancellationTokenSource();
        await using var subscription = await broker.SubscribeAsync();
        broker.Original.AfterSend = _ =>
        {
            broker.Original.AfterSend = null;
            cancel.Cancel();
        };

        // Act
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => broker.Client.Notice.UnsubscribeAllAsync(cancel.Token));

        // Assert
        Assert.Equal("restored", await broker.ReceiveOnNewSessionAsync(subscription));
        Assert.Equal(1, broker.UnsubscribeAllRequests);
    }

    [Fact]
    public async Task ShouldReceiveOnNewSessionGivenNoReplyWhenUnsubscribingAll()
    {
        // Arrange
        var time = new ManualTimeProvider();
        await using var broker = new Broker(time);
        await using var subscription = await broker.SubscribeAsync();

        // Act
        var removing = broker.Client.Notice.UnsubscribeAllAsync();
        await time.WaitForTimerAsync(RequestTimeout);
        time.Advance(RequestTimeout);
        await Assert.ThrowsAsync<RequestTimeoutException>(() => removing.WaitAsync(Deadline));

        // Assert
        Assert.Equal("restored", await broker.ReceiveOnNewSessionAsync(subscription));
    }

    [Fact]
    public async Task ShouldReceiveOnNewSessionGivenMalformedReplyWhenUnsubscribingAll()
    {
        // Arrange
        await using var broker = new Broker();
        await using var subscription = await broker.SubscribeAsync();
        broker.Original.QueueResponse(MessageTypes.NoticeUnsubscribeAll, [0, 1]);

        // Act
        await Assert.ThrowsAsync<NoticeException>(() => broker.Client.Notice.UnsubscribeAllAsync());

        // Assert
        Assert.Equal("restored", await broker.ReceiveOnNewSessionAsync(subscription));
    }

    [Fact]
    public async Task ShouldKeepSessionGivenCancellationBeforeSendWhenUnsubscribingAll()
    {
        // Arrange
        await using var broker = new Broker();
        using var cancel = new CancellationTokenSource();
        await using var subscription = await broker.SubscribeAsync();
        await using var messages = subscription.GetAsyncEnumerator();
        var publishing = broker.Client.Notice.PublishWithAckAsync(Route, "ack"u8.ToArray());

        // Act
        var removing = broker.Client.Notice.UnsubscribeAllAsync(cancel.Token);
        await cancel.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => removing);
        broker.Original.QueueResponse(MessageTypes.NoticePublish, [0]);
        await publishing.WaitAsync(Deadline);
        broker.Original.QueueIncomingFrame(Notification(FirstId, "kept"));

        // Assert
        Assert.True(await messages.MoveNextAsync().AsTask().WaitAsync(Deadline));
        Assert.Equal("kept", Encoding.UTF8.GetString(messages.Current.Body.Span));
        Assert.Equal(0, broker.UnsubscribeAllRequests);
    }

    static byte[] SubscribeReply(ulong id)
    {
        using var writer = new BinaryBufferWriter();
        writer.WriteU8(0);
        writer.WriteU8(1);
        writer.WriteU64(id);
        return writer.Build();
    }

    static byte[] Notification(ulong id, string body)
    {
        using var writer = new BinaryBufferWriter();
        writer.WriteU64(id);
        writer.WriteString(Route);
        writer.WriteString(body);
        return FrameCodec.Encode(MessageTypes.NoticeNotify, writer.WrittenMemory.Span);
    }

    // A client with one request slot, its first connection, and the one that replaces it.
    sealed class Broker : IAsyncDisposable
    {
        readonly TestQueuedTransport _replacement = new();
        readonly TaskCompletionSource _reconnected = new(TaskCreationOptions.RunContinuationsAsynchronously);
        int _connects;

        internal Broker(TimeProvider? time = null)
        {
            Client = new FitzClient(new ClientConfig(Original.Url)
            {
                TransportFactory = _ => Interlocked.Increment(ref _connects) == 1 ? Original : _replacement,
                Timeout = RequestTimeout,
                MaxInFlightRequests = 1,
                Reconnect = new ReconnectOptions(Backoff: TimeSpan.Zero, MaxBackoff: TimeSpan.Zero),
                Observability = new FitzObservabilityOptions(OnLifecycleEvent: evt =>
                {
                    if (evt.Event == "reconnect_succeeded")
                        _reconnected.TrySetResult();
                }),
            }, time ?? TimeProvider.System);
        }

        internal FitzClient Client { get; }

        internal TestQueuedTransport Original { get; } = new();

        internal int UnsubscribeAllRequests =>
            Original.SentFrames.Count(frame => FrameCodec.DecodeStrict(frame).MessageType == MessageTypes.NoticeUnsubscribeAll);

        internal async Task<NoticeSubscription> SubscribeAsync()
        {
            await Client.ConnectAsync();
            Original.QueueResponse(MessageTypes.NoticeSubscribe, SubscribeReply(FirstId));
            Original.QueueResponse(MessageTypes.NoticeUnsubscribe, [0]);
            _replacement.QueueResponse(MessageTypes.NoticeSubscribe, SubscribeReply(RestoredId));
            _replacement.QueueResponse(MessageTypes.NoticeUnsubscribe, [0]);
            return await Client.Notice.SubscribeAsync(Route);
        }

        internal async Task<string> ReceiveOnNewSessionAsync(NoticeSubscription subscription)
        {
            await _reconnected.Task.WaitAsync(Deadline);
            _replacement.QueueIncomingFrame(Notification(RestoredId, "restored"));
            await using var messages = subscription.GetAsyncEnumerator();
            Assert.True(await messages.MoveNextAsync().AsTask().WaitAsync(Deadline));
            return Encoding.UTF8.GetString(messages.Current.Body.Span);
        }

        public async ValueTask DisposeAsync()
        {
            await Client.DisposeAsync();
            await Original.DisposeAsync();
            await _replacement.DisposeAsync();
        }
    }
}
