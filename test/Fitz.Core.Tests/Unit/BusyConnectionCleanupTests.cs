using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

/// <summary>
/// Cleaning up on a connection that is only busy must not reset it: every other caller, lease and
/// subscription shares it.
/// </summary>
public sealed class BusyConnectionCleanupTests
{
    const string Pattern = "notice://prod/app/first";
    const string Other = "notice://prod/app/other";
    const string Worker = "rpc://prod/app/worker";
    static readonly byte[] WorkerReply = [0, 0, 0, 0, 0];
    static readonly TimeSpan RetryDelay = TimeSpan.FromMilliseconds(250);
    static readonly TimeSpan Deadline = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task ShouldWithdrawLaterGivenFullRequestQueueWhenSubscriptionIsDisposed()
    {
        // Arrange
        var time = new ManualTimeProvider();
        await using var transport = new TestQueuedTransport();
        var sent = new SentFrameReader(transport);
        await using var client = new FitzClient(Config(transport), time);
        await client.ConnectAsync();
        transport.QueueResponse(MessageTypes.NoticeSubscribe, SubscribeReply(55));
        var handle = await client.Notice.SubscribeAsync(Pattern);
        var busy = await FillAsync(client, sent, count: 6);

        // Act
        await handle.DisposeAsync().AsTask().WaitAsync(Deadline);
        await time.WaitForTimerAsync(RetryDelay).WaitAsync(Deadline);
        Answer(transport, busy.Length);
        await Task.WhenAll(busy).WaitAsync(Deadline);
        transport.QueueResponse(MessageTypes.NoticeUnsubscribe, [0]);
        time.Advance(RetryDelay);
        await sent.NextAsync(MessageTypes.NoticeUnsubscribe);

        // Assert
        Assert.True(handle.Completion.IsCompletedSuccessfully);
        Assert.Equal(1, sent.Count(MessageTypes.NoticeUnsubscribe));
        Assert.True(client.IsConnected);
    }

    [Fact]
    public async Task ShouldNotUnregisterGivenCanceledWaitForSlotWhenWorkerWasNeverRegistered()
    {
        // Arrange
        var time = new ManualTimeProvider();
        await using var transport = new TestQueuedTransport();
        var sent = new SentFrameReader(transport);
        await using var client = new FitzClient(Config(transport), time);
        await client.ConnectAsync();
        var busy = await FillAsync(client, sent, count: 3);
        using var caller = new CancellationTokenSource();
        var abandoned = client.Rpc.RegisterWorkerAsync(Worker, static (_, _, _) => ValueTask.CompletedTask, ct: caller.Token);
        transport.QueueResponse(MessageTypes.RpcUnsubscribeWorker, WorkerReply);
        transport.QueueResponse(MessageTypes.RpcSubscribeWorker, WorkerReply);

        // Act
        await caller.CancelAsync();
        var error = await Record.ExceptionAsync(() => abandoned.WaitAsync(Deadline));
        var registering = client.Rpc.RegisterWorkerAsync(Worker, static (_, _, _) => ValueTask.CompletedTask);
        Answer(transport, busy.Length);
        _ = await registering.WaitAsync(Deadline);

        // Assert
        Assert.IsAssignableFrom<OperationCanceledException>(error);
        Assert.Equal(0, sent.Count(MessageTypes.RpcUnsubscribeWorker));
        Assert.Equal(1, sent.Count(MessageTypes.RpcSubscribeWorker));
        Assert.True(client.IsConnected);
    }

    // Three requests fill every slot that is not kept for lease renewals. Three more fill the queue.
    static ClientConfig Config(TestQueuedTransport transport) => new(transport.Url)
    {
        TransportFactory = _ => transport,
        MaxInFlightRequests = 4,
        MaxRequestQueueSize = 4,
        Reconnect = new ReconnectOptions(false),
    };

    static async Task<Task[]> FillAsync(FitzClient client, SentFrameReader sent, int count)
    {
        Task[] requests = [.. Enumerable.Range(0, count).Select(_ => client.Notice.PublishWithAckAsync(Other, "busy"u8.ToArray()))];

        for (var i = 0; i < 3; i++)
            await sent.NextAsync(MessageTypes.NoticePublish);

        return requests;
    }

    static void Answer(TestQueuedTransport transport, int count)
    {
        for (var i = 0; i < count; i++)
            transport.QueueResponse(MessageTypes.NoticePublish, [0]);
    }

    static byte[] SubscribeReply(ulong id)
    {
        using var writer = new BinaryBufferWriter();
        writer.WriteU8(0);
        writer.WriteU8(1);
        writer.WriteU64(id);
        return writer.Build();
    }
}
