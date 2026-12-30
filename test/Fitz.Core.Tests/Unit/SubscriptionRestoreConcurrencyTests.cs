using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Protocol;
using Cntryl.Fitz.Runtime;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class SubscriptionRestoreConcurrencyTests
{
    const int PatternCount = 32;
    static readonly TimeSpan Deadline = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task ShouldSendSeveralSubscribesGivenNoReplyYetWhenReconnecting()
    {
        // Arrange
        var several = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var original = new TestQueuedTransport();
        await using var replacement = new TestQueuedTransport
        {
            // CONNECT and two SUBSCRIBE frames.
            AfterSend = count =>
            {
                if (count == 3)
                    several.TrySetResult();
            },
        };
        var reconnected = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var client = CreateClient([original, replacement], reconnected);
        await client.ConnectAsync();
        var patterns = await SubscribeAsync(client, original, PatternCount);

        // Act
        original.QueueClosed();
        await several.Task.WaitAsync(Deadline);

        for (var i = 0; i < PatternCount; i++)
            replacement.QueueResponse(MessageTypes.NoticeSubscribe, SubscribeReply(100 + (ulong)i));

        await reconnected.Task.WaitAsync(Deadline);

        // Assert
        Assert.Equal(patterns.Keys.Order(StringComparer.Ordinal), SubscribedPatterns(replacement));
    }

    [Theory]
    [InlineData(256, 16)]
    [InlineData(8, 2)]
    public async Task ShouldBoundSubscribesInFlightGivenRequestLimitWhenRestoring(int maxInFlightRequests, int expected)
    {
        // Arrange
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var full = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var counts = new Lock();
        var restoring = false;
        var nextId = 0UL;
        var inFlight = 0;
        var peak = 0;
        await using var transport = new TestQueuedTransport();
        await using var connection = new FitzConnection(new ClientConfig(transport.Url)
        {
            MaxInFlightRequests = maxInFlightRequests,
        }, () => transport);
        await using var table = new SubscriptionTable<string>(
            this,
            "notice",
            MessageTypes.NoticeNotify,
            registerNotificationHandler: null,
            dispatchAsyncHandler: null,
            bufferCapacity: 8,
            async (_, _, _) =>
            {
                ulong id;
                lock (counts)
                {
                    id = ++nextId;
                    inFlight++;
                    peak = Math.Max(peak, inFlight);

                    if (inFlight == expected)
                        full.TrySetResult();
                }

                if (Volatile.Read(ref restoring))
                    await release.Task;

                lock (counts)
                    inFlight--;

                return id;
            },
            static (_, _, _, _) => Task.CompletedTask,
            static _ => null
        );
        using var binding = table.AttachTo(connection);
        await connection.ConnectAsync();

        for (var i = 0; i < PatternCount; i++)
            _ = await table.SubscribeAsync($"notice://prod/app/{i}", static (_, _) => ValueTask.CompletedTask, preDispatch: null, CancellationToken.None);

        // Act
        Volatile.Write(ref restoring, true);
        var restore = table.RestoreAsync(CancellationToken.None).AsTask();

        try
        {
            await full.Task.WaitAsync(Deadline);
        }
        finally
        {
            release.SetResult();
        }

        await restore.WaitAsync(Deadline);

        // Assert
        Assert.Equal(expected, peak);
        Assert.Equal(PatternCount * 2UL, nextId);
    }

    [Fact]
    public async Task ShouldRestoreEveryPatternOnNextSessionGivenRefusedSubscribeWhenReconnecting()
    {
        // Arrange
        await using var original = new TestQueuedTransport();
        await using var refusing = new TestQueuedTransport();
        await using var replacement = new TestQueuedTransport();
        var reconnected = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var client = CreateClient([original, refusing, replacement], reconnected);
        await client.ConnectAsync();
        var patterns = await SubscribeAsync(client, original, 3);
        refusing.QueueResponse(MessageTypes.NoticeSubscribe, SubscribeReply(100));
        refusing.QueueResponse(MessageTypes.NoticeSubscribe, Refusal());
        refusing.QueueResponse(MessageTypes.NoticeSubscribe, SubscribeReply(101));

        for (var i = 0; i < 3; i++)
            replacement.QueueResponse(MessageTypes.NoticeSubscribe, SubscribeReply(200 + (ulong)i));

        // Act
        original.QueueClosed();
        await reconnected.Task.WaitAsync(Deadline);

        // Assert
        Assert.Equal(patterns.Keys.Order(StringComparer.Ordinal), SubscribedPatterns(replacement));
        Assert.All(patterns.Values, static handle => Assert.False(handle.Completion.IsCompleted));
    }

    static FitzClient CreateClient(TestQueuedTransport[] transports, TaskCompletionSource reconnected)
    {
        var connects = 0;
        return new FitzClient(new ClientConfig(transports[0].Url)
        {
            TransportFactory = _ => transports[Interlocked.Increment(ref connects) - 1],
            Reconnect = new ReconnectOptions(Backoff: TimeSpan.Zero, MaxBackoff: TimeSpan.Zero),
            Observability = new FitzObservabilityOptions(OnLifecycleEvent: evt =>
            {
                if (evt.Event == "reconnect_succeeded")
                    reconnected.TrySetResult();
            }),
        });
    }

    static async Task<Dictionary<string, NoticeSubscription>> SubscribeAsync(FitzClient client, TestQueuedTransport transport, int count)
    {
        var handles = new Dictionary<string, NoticeSubscription>(StringComparer.Ordinal);

        for (var i = 0; i < count; i++)
        {
            var pattern = $"notice://prod/app/{i}";
            transport.QueueResponse(MessageTypes.NoticeSubscribe, SubscribeReply((ulong)i + 1));
            handles.Add(pattern, await client.Notice.SubscribeAsync(pattern));
        }

        return handles;
    }

    static IEnumerable<string> SubscribedPatterns(TestQueuedTransport transport) =>
        transport.SentFrames
            .Select(frame => FrameCodec.DecodeStrict(frame))
            .Where(frame => frame.MessageType == MessageTypes.NoticeSubscribe)
            .Select(frame => new BinaryBufferReader(frame.Payload).ReadString())
            .Order(StringComparer.Ordinal);

    static byte[] SubscribeReply(ulong id)
    {
        using var writer = new BinaryBufferWriter();
        writer.WriteU8(0);
        writer.WriteU8(1);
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
}
