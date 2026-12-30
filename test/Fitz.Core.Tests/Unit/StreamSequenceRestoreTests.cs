using System.Text;
using System.Threading.Channels;
using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Domains.Stream;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class StreamSequenceRestoreTests
{
    const uint GapSequenceCapability = 4;
    const string FirstPattern = "stream://prod/app/first";
    const string SecondPattern = "stream://prod/app/second";
    static readonly TimeSpan Deadline = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task ShouldReportGapGivenReusedSubscriptionIdWhenPatternsAreRestoredInTurn()
    {
        // Arrange
        await using var before = Broker();
        await using var after = Broker();
        QueueAck(before, 1);
        QueueAck(before, 2);
        // The restarted broker numbers subscriptions again, so the first pattern gets the id the second one had.
        QueueAck(after, 2);
        QueueAck(after, 3);
        var attempts = 0;
        var config = new ClientConfig(before.Url)
        {
            // A limit this low restores one subscription at a time.
            MaxInFlightRequests = 4,
            Reconnect = new ReconnectOptions(Backoff: TimeSpan.FromMilliseconds(1)),
        };
        await using var connection = new FitzConnection(config, () => ++attempts == 1 ? before : after);
        await using var stream = new StreamClient(connection);
        await connection.ConnectAsync();
        var commits = Channel.CreateUnbounded<StreamCommitEvent>();
        await using var first = await stream.SubscribeAsync(FirstPattern, (commit, ct) => commits.Writer.WriteAsync(commit, ct));
        await using var second = await stream.SubscribeAsync(SecondPattern, static (_, _) => ValueTask.CompletedTask);
        var lost = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var listening = connection.OnDisconnect(() => lost.TrySetResult());

        // Act
        before.QueueClosed();
        await lost.Task.WaitAsync(Deadline);
        await connection.WaitUntilReadyAsync(Deadline);
        after.QueueIncomingFrame(Commit(2, FirstPattern, sequence: 5));
        using var deadline = new CancellationTokenSource(Deadline);
        var received = await commits.Reader.ReadAsync(deadline.Token);

        // Assert
        Assert.Equal(new StreamNotificationGap(StreamNotificationGapReason.Reconnected, 1, 5), received.NotificationGap);
    }

    [Fact]
    public async Task ShouldStartFreshSequenceGivenLocalDisposalAfterDisconnectWhenSubscribingAgain()
    {
        // Arrange
        await using var before = Broker();
        await using var after = Broker();
        QueueAck(before, 1);
        QueueAck(after, 1);
        after.QueueResponse(MessageTypes.StreamUnsubscribe, new byte[] { 0 });
        var attempts = 0;
        await using var connection = new FitzConnection(
            new ClientConfig(before.Url) { Reconnect = new ReconnectOptions(false) },
            () => ++attempts == 1 ? before : after);
        await using var stream = new StreamClient(connection);
        await connection.ConnectAsync();
        await using var first = await stream.SubscribeAsync(FirstPattern);
        var lost = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var listener = connection.OnDisconnect(() => lost.TrySetResult());

        // Act
        before.QueueClosed();
        await lost.Task.WaitAsync(Deadline);
        await first.DisposeAsync();
        await connection.ConnectAsync();
        await using var fresh = await stream.SubscribeAsync(FirstPattern);
        after.QueueIncomingFrame(Commit(1, FirstPattern, sequence: 1));
        await using var commits = fresh.GetAsyncEnumerator();
        var received = await commits.MoveNextAsync().AsTask().WaitAsync(Deadline);

        // Assert
        Assert.True(received);
        Assert.Null(commits.Current.NotificationGap);
    }

    [Fact]
    public async Task ShouldReportReconnectGapGivenSubscriptionRestoredThroughLegacyBroker()
    {
        // Arrange
        await using var before = Broker();
        await using var legacy = Broker(capability: 0);
        await using var after = Broker();
        QueueAck(before, 1);
        QueueAck(legacy, 2, nextSequence: null);
        QueueAck(after, 3, nextSequence: 5);
        after.QueueResponse(MessageTypes.StreamUnsubscribe, [0]);
        TestQueuedTransport[] transports = [before, legacy, after];
        var attempts = -1;
        await using var connection = new FitzConnection(new ClientConfig(before.Url)
        {
            Reconnect = new ReconnectOptions(Backoff: TimeSpan.FromMilliseconds(1)),
        }, () => transports[Interlocked.Increment(ref attempts)]);
        await using var stream = new StreamClient(connection);
        using var deadline = new CancellationTokenSource(Deadline);
        await connection.ConnectAsync(deadline.Token);
        await using var subscription = await stream.SubscribeAsync(FirstPattern, ct: deadline.Token);
        await using var commits = subscription.GetAsyncEnumerator(deadline.Token);
        using var disconnected = new SemaphoreSlim(0);
        using var listener = connection.OnDisconnect(() => disconnected.Release());

        before.QueueIncomingFrame(Commit(1, FirstPattern, sequence: 1));
        Assert.True(await commits.MoveNextAsync());

        // Act
        before.QueueClosed();
        await disconnected.WaitAsync(deadline.Token);
        await connection.WaitUntilReadyAsync(Deadline, deadline.Token);
        legacy.QueueIncomingFrame(Commit(2, FirstPattern, sequence: 3));
        Assert.True(await commits.MoveNextAsync());
        var legacyGap = commits.Current.NotificationGap;

        legacy.QueueClosed();
        await disconnected.WaitAsync(deadline.Token);
        await connection.WaitUntilReadyAsync(Deadline, deadline.Token);
        after.QueueIncomingFrame(Commit(3, FirstPattern, sequence: 5));
        Assert.True(await commits.MoveNextAsync());

        // Assert
        Assert.Null(legacyGap);
        Assert.Equal(new StreamNotificationGap(StreamNotificationGapReason.Reconnected, 2, 5), commits.Current.NotificationGap);
    }

    static TestQueuedTransport Broker(uint capability = GapSequenceCapability)
    {
        var transport = new TestQueuedTransport { AutoHello = false };
        transport.AfterSend = count =>
        {
            if (count == 1)
                transport.QueueIncomingFrame(ConnectionNegotiationTests.HelloFrame(capability));
        };
        return transport;
    }

    static void QueueAck(TestQueuedTransport transport, ulong subscriptionId, ulong? nextSequence = 1)
    {
        using var ack = new BinaryBufferWriter();
        ack.WriteU8(0);
        ack.WriteU8(1);
        ack.WriteU64(subscriptionId);

        if (nextSequence is { } number)
        {
            ack.WriteU64(number);
        }


        transport.QueueResponse(MessageTypes.StreamSubscribe, ack.WrittenSpan);
    }

    static byte[] Commit(ulong subscriptionId, string route, ulong sequence)
    {
        using var notification = new BinaryBufferWriter();
        notification.WriteU64(subscriptionId);
        notification.WriteString(route);
        notification.WriteLengthPrefixed(Encoding.UTF8.GetBytes($$"""{"last_resource_offset":9,"seq":{{sequence}}}"""));
        return FrameCodec.Encode(MessageTypes.StreamNotify, notification.WrittenSpan);
    }
}
