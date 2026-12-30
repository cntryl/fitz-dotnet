using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

/// <summary>
/// The broker may still hold a registration that nobody uses any more. The client withdraws it in the
/// background, but neither forgets one nor makes the next registration wait for it without a limit.
/// </summary>
public sealed class WithdrawalLimitTests
{
    const string Worker = "rpc://prod/app/worker";
    const string Pattern = "notice://prod/app/first";
    const string Other = "notice://prod/app/other";
    static readonly byte[] WorkerReply = [0, 0, 0, 0, 0];
    static readonly TimeSpan RequestTimeout = TimeSpan.FromSeconds(30);
    static readonly TimeSpan Deadline = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task ShouldFailGivenFailedRestoreAndNoMoreAttemptsWhenWorkerIsRegisteredAgain()
    {
        // Arrange
        var lifecycle = new LifecycleProbe();
        await using var original = new TestQueuedTransport();
        await using var replacement = new TestQueuedTransport();
        var transports = new Queue<TestQueuedTransport>([original, replacement]);
        await using var client = new FitzClient(new ClientConfig(original.Url)
        {
            TransportFactory = _ => transports.Dequeue(),
            Reconnect = new ReconnectOptions(MaxAttempts: 1, Backoff: TimeSpan.Zero, MaxBackoff: TimeSpan.Zero),
            Observability = lifecycle.Observability,
        });
        await client.ConnectAsync();
        original.QueueResponse(MessageTypes.RpcSubscribeWorker, WorkerReply);
        original.QueueResponse(MessageTypes.NoticeSubscribe, SubscribeReply(55));
        var worker = await client.Rpc.RegisterWorkerAsync(Worker, Ignore);
        _ = await client.Notice.SubscribeAsync(Pattern);
        replacement.QueueResponse(MessageTypes.RpcSubscribeWorker, WorkerReply);
        replacement.QueueResponse(MessageTypes.NoticeSubscribe, Refusal());
        var failed = lifecycle.WaitForAsync("reconnect_failed");
        original.QueueClosed();
        await failed;
        await worker.DisposeAsync().AsTask().WaitAsync(Deadline);

        // Act
        var error = await Record.ExceptionAsync(() => client.Rpc.RegisterWorkerAsync(Worker, Ignore).WaitAsync(Deadline));

        // Assert
        Assert.IsType<ConnectionException>(error);
    }

    [Fact]
    public async Task ShouldTimeOutGivenBusyConnectionWhenWorkerIsRegisteredAgain()
    {
        // Arrange
        var time = new ManualTimeProvider();
        await using var transport = new TestQueuedTransport();
        var sent = new SentFrameReader(transport);
        await using var client = new FitzClient(BusyConfig(transport), time);
        await client.ConnectAsync();
        transport.QueueResponse(MessageTypes.RpcSubscribeWorker, WorkerReply);
        var worker = await client.Rpc.RegisterWorkerAsync(Worker, Ignore);
        await FillAsync(client, sent);
        await worker.DisposeAsync().AsTask().WaitAsync(Deadline);

        // Act
        var registering = client.Rpc.RegisterWorkerAsync(Worker, Ignore);
        time.Advance(RequestTimeout);
        var error = await Record.ExceptionAsync(() => registering.WaitAsync(Deadline));

        // Assert
        Assert.IsType<RequestTimeoutException>(error);
        Assert.True(FitzRequestOutcome.WasNotSent(error));
        Assert.True(client.IsConnected);
    }

    [Fact]
    public async Task ShouldTimeOutGivenBusyConnectionWhenSubscribingAgain()
    {
        // Arrange
        var time = new ManualTimeProvider();
        await using var transport = new TestQueuedTransport();
        var sent = new SentFrameReader(transport);
        await using var client = new FitzClient(BusyConfig(transport), time);
        await client.ConnectAsync();
        transport.QueueResponse(MessageTypes.NoticeSubscribe, SubscribeReply(55));
        var handle = await client.Notice.SubscribeAsync(Pattern);
        await FillAsync(client, sent);
        await handle.DisposeAsync().AsTask().WaitAsync(Deadline);

        // Act
        var subscribing = client.Notice.SubscribeAsync(Pattern);
        time.Advance(RequestTimeout);
        var error = await Record.ExceptionAsync(() => subscribing.WaitAsync(Deadline));

        // Assert
        Assert.IsType<RequestTimeoutException>(error);
        Assert.True(FitzRequestOutcome.WasNotSent(error));
        Assert.True(client.IsConnected);
    }

    [Fact]
    public async Task ShouldUnregisterGivenWriteStartsAfterCancellationWhenWorkerIsRegistered()
    {
        // Arrange
        await using var transport = new LateWriteTransport(MessageTypes.RpcSubscribeWorker);
        var sent = new SentFrameReader(transport.Inner);
        await using var client = new FitzClient(new ClientConfig(transport.Url)
        {
            TransportFactory = _ => transport,
            Reconnect = new ReconnectOptions(false),
        });
        await client.ConnectAsync();
        using var caller = new CancellationTokenSource();
        var registering = client.Rpc.RegisterWorkerAsync(Worker, Ignore, ct: caller.Token);
        await transport.Admitted.Task.WaitAsync(Deadline);
        await caller.CancelAsync();
        var error = await Record.ExceptionAsync(() => registering.WaitAsync(Deadline));

        // Act
        transport.Inner.QueueResponse(MessageTypes.RpcUnsubscribeWorker, WorkerReply);
        transport.Resume.SetResult();
        await sent.NextAsync(MessageTypes.RpcSubscribeWorker);
        await sent.NextAsync(MessageTypes.RpcUnsubscribeWorker);

        // Assert
        Assert.IsAssignableFrom<OperationCanceledException>(error);
        Assert.True(client.IsConnected);
    }

    [Fact]
    public async Task ShouldUnregisterGivenSecondCallerAlsoGivesUpWhenFirstRegistrationIsWrittenLate()
    {
        // Arrange
        await using var transport = new LateWriteTransport(MessageTypes.RpcSubscribeWorker);
        var sent = new SentFrameReader(transport.Inner);
        await using var client = new FitzClient(new ClientConfig(transport.Url)
        {
            TransportFactory = _ => transport,
            MaxInFlightRequests = 2,
            Reconnect = new ReconnectOptions(false),
        });
        await client.ConnectAsync();
        using var firstCaller = new CancellationTokenSource();
        using var secondCaller = new CancellationTokenSource();
        var first = client.Rpc.RegisterWorkerAsync(Worker, Ignore, ct: firstCaller.Token);
        await transport.Admitted.Task.WaitAsync(Deadline);
        await firstCaller.CancelAsync();
        var firstError = await Record.ExceptionAsync(() => first.WaitAsync(Deadline));

        // The first registration keeps the only slot until it is answered, so the second is never sent.
        var second = client.Rpc.RegisterWorkerAsync(Worker, Ignore, ct: secondCaller.Token);
        transport.Resume.SetResult();
        await sent.NextAsync(MessageTypes.RpcSubscribeWorker);

        // Act
        await secondCaller.CancelAsync();
        var secondError = await Record.ExceptionAsync(() => second.WaitAsync(Deadline));
        transport.Inner.QueueResponse(MessageTypes.RpcUnsubscribeWorker, WorkerReply);
        transport.Inner.QueueResponse(MessageTypes.RpcSubscribeWorker, WorkerReply);
        await sent.NextAsync(MessageTypes.RpcUnsubscribeWorker);

        // Assert
        Assert.IsAssignableFrom<OperationCanceledException>(firstError);
        Assert.IsAssignableFrom<OperationCanceledException>(secondError);
        Assert.Equal(1, sent.Count(MessageTypes.RpcSubscribeWorker));
        Assert.True(client.IsConnected);
    }

    [Fact]
    public async Task ShouldTimeOutGivenLateReplyIsBeingWithdrawnWhenSubscribingToOtherPattern()
    {
        // Arrange
        var time = new ManualTimeProvider();
        var calls = new QueuedCalls();
        await using var transport = new TestQueuedTransport();
        var sent = new SentFrameReader(transport);
        await using var client = new FitzClient(calls.Configure(transport), time);
        await client.ConnectAsync();
        using var caller = new CancellationTokenSource();
        var abandoned = client.Notice.SubscribeAsync(Pattern, caller.Token);
        await sent.NextAsync(MessageTypes.NoticeSubscribe);
        await caller.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => abandoned.WaitAsync(Deadline));
        using var stop = new CancellationTokenSource();
        await calls.StartAsync(client, count: 1, queued: 1, stop.Token);

        // The call takes the slot that the late reply frees, so the withdrawal cannot be sent.
        transport.QueueResponse(MessageTypes.NoticeSubscribe, SubscribeReply(55));
        await sent.NextAsync(MessageTypes.RpcRequest);

        // Act
        var subscribing = client.Notice.SubscribeAsync(Other);
        await AdvanceUntilCompletedAsync(time, subscribing);
        var error = await Record.ExceptionAsync(() => subscribing.WaitAsync(TimeSpan.Zero));

        // Assert
        Assert.IsType<RequestTimeoutException>(error);
        Assert.True(FitzRequestOutcome.WasNotSent(error));
        Assert.True(client.IsConnected);
        await stop.CancelAsync();
    }

    [Fact]
    public async Task ShouldTimeOutGivenSubscriptionIsBeingWithdrawnWhenUnsubscribingAll()
    {
        // Arrange
        var time = new ManualTimeProvider();
        var calls = new QueuedCalls();
        await using var transport = new TestQueuedTransport();
        await using var client = new FitzClient(calls.Configure(transport), time);
        await client.ConnectAsync();
        transport.QueueResponse(MessageTypes.NoticeSubscribe, SubscribeReply(55));
        var handle = await client.Notice.SubscribeAsync(Pattern);
        using var stop = new CancellationTokenSource();
        await calls.StartAsync(client, count: 1 + QueuedCalls.QueueSize, queued: QueuedCalls.QueueSize, stop.Token);

        // The queue is full, so the withdrawal is refused at once and goes on in the background.
        await handle.DisposeAsync().AsTask().WaitAsync(Deadline);

        // Act
        var unsubscribing = client.Notice.UnsubscribeAllAsync();
        var subscribing = client.Notice.SubscribeAsync(Other);
        await AdvanceUntilCompletedAsync(time, Task.WhenAll(unsubscribing, subscribing));
        var error = await Record.ExceptionAsync(() => unsubscribing.WaitAsync(TimeSpan.Zero));
        var subscribeError = await Record.ExceptionAsync(() => subscribing.WaitAsync(TimeSpan.Zero));

        // Assert
        Assert.IsType<RequestTimeoutException>(error);
        Assert.True(FitzRequestOutcome.WasNotSent(error));
        Assert.NotNull(subscribeError);
        Assert.True(FitzRequestOutcome.WasNotSent(subscribeError));
        Assert.True(client.IsConnected);
        await stop.CancelAsync();
    }

    static ValueTask Ignore(RpcRequest request, IRpcResponseWriter writer, CancellationToken ct) => ValueTask.CompletedTask;

    static ClientConfig BusyConfig(TestQueuedTransport transport) => new(transport.Url)
    {
        TransportFactory = _ => transport,
        Timeout = RequestTimeout,
        MaxInFlightRequests = 4,
        MaxRequestQueueSize = 4,
        Reconnect = new ReconnectOptions(false),
    };

    // Three requests take every slot that is not kept for lease renewals, and three more fill the queue.
    static async Task FillAsync(FitzClient client, SentFrameReader sent)
    {
        for (var i = 0; i < 6; i++)
            Forget(client.Notice.PublishWithAckAsync(Other, "busy"u8.ToArray()));

        for (var i = 0; i < 3; i++)
            await sent.NextAsync(MessageTypes.NoticePublish);
    }

    // Five simulated minutes, ten times the request timeout.
    static async Task AdvanceUntilCompletedAsync(ManualTimeProvider time, Task task)
    {
        for (var i = 0; i < 60 && !task.IsCompleted; i++)
        {
            time.Advance(TimeSpan.FromSeconds(5));
            await Task.Delay(TimeSpan.FromMilliseconds(20));
        }

        Forget(task);
    }

    static void Forget(Task task) =>
        _ = task.ContinueWith(static done => _ = done.Exception, TaskScheduler.Default);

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
        writer.WriteU32(TestErrorEnvelope.Fields(FitzErrorCodes.NoticeSubscriptionLimit));
        writer.WriteString("refused");
        return writer.Build();
    }

    // RPC calls keep their slots for as long as they run, so unlike requests they never time out here.
    // One slot and one place in the queue are kept for lease renewals.
    sealed class QueuedCalls
    {
        internal const int QueueSize = 3;

        readonly TaskCompletionSource _queued = new(TaskCreationOptions.RunContinuationsAsynchronously);
        int _expected = int.MaxValue;

        internal ClientConfig Configure(TestQueuedTransport transport) => new(transport.Url)
        {
            TransportFactory = _ => transport,
            Timeout = RequestTimeout,
            MaxInFlightRequests = 2,
            MaxRequestQueueSize = QueueSize + 1,
            Reconnect = new ReconnectOptions(false),
            Observability = new FitzObservabilityOptions(Meter: new MeterRecorder { OnGauge = Observe }),
        };

        internal async Task StartAsync(FitzClient client, int count, int queued, CancellationToken ct)
        {
            Volatile.Write(ref _expected, queued);

            for (var i = 0; i < count; i++)
                Forget(RunAsync(client, ct));

            await _queued.Task.WaitAsync(Deadline, CancellationToken.None);
        }

        void Observe(string name, double value)
        {
            if (name == "fitz.request_gate.queued" && value >= Volatile.Read(ref _expected))
                _queued.TrySetResult();
        }

        static async Task RunAsync(FitzClient client, CancellationToken ct)
        {
            await foreach (var _ in client.Rpc.CallStreamingAsync(Worker, ReadOnlyMemory<byte>.Empty, TimeSpan.FromHours(20), ct))
            {
            }
        }
    }

    // Like the real transports, it writes one frame at a time, and checks whether a frame is still
    // wanted before it reports the write. The caller can give up between the two.
    sealed class LateWriteTransport(ushort heldType) : ITrackedTransport
    {
        readonly SemaphoreSlim _writing = new(1, 1);

        internal TestQueuedTransport Inner { get; } = new();

        internal TaskCompletionSource Admitted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal TaskCompletionSource Resume { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Uri Url => Inner.Url;

        public Task ConnectAsync(CancellationToken ct = default) => Inner.ConnectAsync(ct);

        public Task SendAsync(ReadOnlyMemory<byte> data, CancellationToken ct = default) => Inner.SendAsync(data, ct);

        public async Task SendAsync(
            ReadOnlyMemory<byte> data,
            IWriteObserver observer,
            CancellationToken session,
            CancellationToken admission
        )
        {
            await _writing.WaitAsync(admission);

            try
            {
                if (FrameCodec.DecodeStrict(data.ToArray()).MessageType == heldType)
                {
                    Admitted.TrySetResult();
                    await Resume.Task;
                }

                observer.WriteStarted();
                await Inner.SendAsync(data, CancellationToken.None);
            }
            finally
            {
                _writing.Release();
            }
        }

        public ValueTask<PooledFrame> ReceiveAsync(CancellationToken ct = default) => Inner.ReceiveAsync(ct);

        public Task CloseAsync(CancellationToken ct = default) => Inner.CloseAsync(ct);

        public ValueTask DisposeAsync()
        {
            _writing.Dispose();
            return Inner.DisposeAsync();
        }
    }
}
