using System.Text;
using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Domains.Notice;
using Cntryl.Fitz.Protocol;
using Cntryl.Fitz.Runtime;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class SubscriptionDirectDeliveryTests
{
    const string Route = "notice://prod/app/events";
    const ulong Id = 55;
    static readonly TimeSpan Deadline = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task ShouldReachEveryHandleInOrderGivenBusyDispatcherWithoutQueueWhenNotified()
    {
        // Arrange
        await using var transport = new TestQueuedTransport();
        await using var connection = Connect(transport, new AsyncHandlerOptions(MaxConcurrency: 1, QueueCapacity: 0));
        await using var notice = new NoticeClient(connection);
        await connection.ConnectAsync();
        transport.QueueResponse(MessageTypes.NoticeSubscribe, SubscribeReply());
        var first = await notice.SubscribeAsync(Route);
        var second = await notice.SubscribeAsync(Route);
        OccupyDispatcher(connection);

        // Act
        transport.QueueIncomingFrame(Notification("one"));
        transport.QueueIncomingFrame(Notification("two"));

        // Assert
        Assert.Equal(["one", "two"], await ReadAsync(first, 2));
        Assert.Equal(["one", "two"], await ReadAsync(second, 2));
    }

    [Fact]
    public async Task ShouldYieldQueuedNotificationThenEndGivenBusyDispatcherWhenClosing()
    {
        // Arrange
        await using var transport = new TestQueuedTransport();
        await using var connection = Connect(transport, new AsyncHandlerOptions(MaxConcurrency: 1));
        await using var notice = new NoticeClient(connection);
        await connection.ConnectAsync();
        transport.QueueResponse(MessageTypes.NoticeSubscribe, SubscribeReply());
        var subscription = await notice.SubscribeAsync(Route);
        OccupyDispatcher(connection);

        // Frames are delivered one at a time, so the second type shows that the first arrived.
        var delivered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var probe = connection.RegisterNotificationHandler(MessageTypes.StreamNotify, _ => delivered.TrySetResult());
        transport.QueueIncomingFrame(Notification("queued"));
        transport.QueueIncomingFrame(FrameCodec.Encode(MessageTypes.StreamNotify, [0]));
        await delivered.Task.WaitAsync(Deadline);

        // Act
        await connection.CloseAsync().WaitAsync(Deadline);
        await notice.DisposeAsync();

        // Assert
        await using var messages = subscription.GetAsyncEnumerator();
        Assert.True(await messages.MoveNextAsync().AsTask().WaitAsync(Deadline));
        Assert.Equal("queued", Encoding.UTF8.GetString(messages.Current.Body.Span));
        Assert.False(await messages.MoveNextAsync().AsTask().WaitAsync(Deadline));
        await subscription.Completion.WaitAsync(Deadline);
    }

    [Fact]
    public async Task ShouldTerminateOnlySlowHandleGivenCapacityExceededWhenNotified()
    {
        // Arrange
        Action<ReadOnlyMemory<byte>>? notify = null;
        await using var table = CreateTable(handler => notify = handler, bufferCapacity: 1);
        var slow = await SubscribeAsync(table);
        var sibling = await SubscribeAsync(table);
        await using var slowMessages = slow.GetAsyncEnumerator();

        // Act
        notify!("first"u8.ToArray());
        var beforeOverflow = await ReadAsync(sibling, 1);
        notify("second"u8.ToArray());

        // Assert
        Assert.Equal(["first"], beforeOverflow);
        Assert.Equal(["second"], await ReadAsync(sibling, 1));
        Assert.False(sibling.Completion.IsCompleted);
        Assert.True(await slowMessages.MoveNextAsync().AsTask().WaitAsync(Deadline));
        Assert.Equal("first", Encoding.UTF8.GetString(slowMessages.Current.Body.Span));
        await Assert.ThrowsAsync<SubscriptionBackpressureException>(() => slowMessages.MoveNextAsync().AsTask().WaitAsync(Deadline));
        await Assert.ThrowsAsync<SubscriptionBackpressureException>(() => slow.Completion.WaitAsync(Deadline));
    }

    [Fact]
    public async Task ShouldRunHookOnReceivePathGivenFailingSiblingHookWhenNotified()
    {
        // Arrange
        Action<ReadOnlyMemory<byte>>? notify = null;
        var hooked = new List<string>();
        await using var table = CreateTable(handler => notify = handler, bufferCapacity: 8);
        var failing = await SubscribeAsync(table, static _ => throw new FitzException("rejected"));
        var hookedHandle = await SubscribeAsync(table, message => hooked.Add(Encoding.UTF8.GetString(message.Body.Span)));

        // Act
        notify!("value"u8.ToArray());
        List<string> hookedDuringNotify = [.. hooked];

        // Assert
        Assert.Equal(["value"], hookedDuringNotify);
        Assert.Equal(["value"], await ReadAsync(hookedHandle, 1));
        var error = await Assert.ThrowsAsync<FitzException>(() => failing.Completion.WaitAsync(Deadline));
        Assert.Equal("rejected", error.Message);
        Assert.False(hookedHandle.Completion.IsCompleted);
    }

    static FitzConnection Connect(TestQueuedTransport transport, AsyncHandlerOptions handlers) =>
        new(new ClientConfig(transport.Url) { AsyncHandlers = handlers }, () => transport);

    // Holds the domain's only callback slot until the connection closes.
    static void OccupyDispatcher(FitzConnection connection)
    {
        var closed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        connection.ConnectionClosedToken.Register(() => closed.TrySetResult());
        Assert.True(connection.TryDispatchAsyncHandler("notice", _ => new ValueTask(closed.Task)));
    }

    static SubscriptionTable<NoticeMessage> CreateTable(Action<Action<ReadOnlyMemory<byte>>> register, int bufferCapacity) => new(
        new object(),
        "notice",
        MessageTypes.NoticeNotify,
        (_, handler) =>
        {
            register(handler);
            return new TestRegistration();
        },
        dispatchAsyncHandler: null,
        bufferCapacity,
        static (_, _, _) => Task.FromResult(Id),
        static (_, _, _, _) => Task.CompletedTask,
        static payload => new DecodedNotification<NoticeMessage>(Id, Route, new NoticeMessage(Route, payload)));

    static Task<NoticeSubscription> SubscribeAsync(SubscriptionTable<NoticeMessage> table, Action<NoticeMessage>? hook = null) =>
        table.SubscribeBufferedAsync(
            Route,
            static (route, notifications, unsubscribe, completion, time) => new NoticeSubscription(route, notifications, unsubscribe, completion, time),
            hook,
            CancellationToken.None);

    static async Task<List<string>> ReadAsync(NoticeSubscription subscription, int count)
    {
        var bodies = new List<string>(count);
        await using var messages = subscription.GetAsyncEnumerator();

        for (var i = 0; i < count; i++)
        {
            Assert.True(await messages.MoveNextAsync().AsTask().WaitAsync(Deadline));
            bodies.Add(Encoding.UTF8.GetString(messages.Current.Body.Span));
        }

        return bodies;
    }

    static byte[] SubscribeReply()
    {
        using var writer = new BinaryBufferWriter();
        writer.WriteU8(0);
        writer.WriteU8(1);
        writer.WriteU64(Id);
        return writer.Build();
    }

    static byte[] Notification(string body)
    {
        using var writer = new BinaryBufferWriter();
        writer.WriteU64(Id);
        writer.WriteString(Route);
        writer.WriteString(body);
        return FrameCodec.Encode(MessageTypes.NoticeNotify, writer.WrittenMemory.Span);
    }
}
