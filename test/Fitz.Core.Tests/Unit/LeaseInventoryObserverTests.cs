using System.Collections.Concurrent;
using System.Globalization;
using Cntryl.Fitz.Domains.Lease;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class LeaseInventoryObserverTests
{
    [Fact]
    public async Task ShouldRejectOptionsGivenNonpositiveListTimeoutWhenObserving()
    {
        // Arrange
        var broker = new FakeLeaseBroker();
        await using var leaseClient = new LeaseClient(broker.RequestAsync, broker.RegisterNotificationHandler);

        // Act
        var options = new LeaseObserveOptions { ListTimeout = TimeSpan.Zero };


        // Assert
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            leaseClient.ObserveAsync("lease://acme/renderers/*", options));

        Assert.Empty(broker.Calls);
    }

    [Fact]
    public async Task ShouldReturnTypedTimeoutGivenSlowListPassWhenObserving()
    {
        // Arrange
        var time = new ManualTimeProvider();
        var listTimeout = TimeSpan.FromSeconds(7);
        await using var leaseClient = new LeaseClient(
            async (messageType, _, ct) =>
            {
                if (messageType == MessageTypes.LeaseSubscribe)
                {
                    using var response = new BinaryBufferWriter();
                    response.WriteU8(0);
                    response.WriteU64(1);
                    return response.Build();
                }

                if (messageType == MessageTypes.LeaseUnsubscribe)
                {
                    return new byte[] { 0 };
                }

                await Task.Delay(Timeout.InfiniteTimeSpan, ct);
                return ReadOnlyMemory<byte>.Empty;
            },
            registerNotificationHandler: (_, _) => new TestRegistration(),
            timeProvider: time);
        var options = new LeaseObserveOptions { ListTimeout = listTimeout };
        var observing = leaseClient.ObserveAsync("lease://acme/renderers/*", options);

        // Act
        await time.WaitForTimerAsync(listTimeout);
        time.Advance(listTimeout);
        var error = await Assert.ThrowsAsync<LeaseException>(() => observing.WaitAsync(TimeSpan.FromSeconds(5)));

        // Assert
        Assert.Equal("LIST_TIMEOUT", error.Code);
    }

    [Fact]
    public async Task ShouldStopAndCompleteUpdatesGivenNormalSubscriptionCompletionWhenClientCloses()
    {
        // Arrange
        var broker = new FakeLeaseBroker();
        broker.QueueListPage([MakeItem("lease://acme/renderers/a")]);
        await using var leaseClient = new LeaseClient(broker.RequestAsync, broker.RegisterNotificationHandler);
        var observer = await leaseClient.ObserveAsync("lease://acme/renderers/*");
        var updatesCompleted = Task.Run(async () =>
        {
            await foreach (var _ in observer.Updates)
            {
            }
        });

        await leaseClient.DisposeAsync();


        // Act
        await updatesCompleted.WaitAsync(TimeSpan.FromSeconds(1));

        // Assert
        Assert.False(observer.IsReady);
        var callsAtShutdown = broker.Calls.Count;
        await Task.Delay(100);
        Assert.Equal(callsAtShutdown, broker.Calls.Count);
        await observer.DisposeAsync();
    }

    [Fact]
    public async Task ShouldBoundConvergenceGivenContinuouslyDirtyInventoryWhenBootstrapping()
    {
        // Arrange
        var broker = new FakeLeaseBroker();

        for (var i = 0; i < 10; i++)
        {
            broker.QueueListPage(
                [MakeItem("lease://acme/renderers/a")],
                before: () =>
                {
                    broker.PushNotification(broker.LastSubscriptionId, "lease://acme/renderers/a");
                    return Task.CompletedTask;
                });
        }

        await using var leaseClient = new LeaseClient(broker.RequestAsync, broker.RegisterNotificationHandler);


        // Act
        var observer = await leaseClient.ObserveAsync("lease://acme/renderers/*")
            .WaitAsync(TimeSpan.FromSeconds(1));


        // Assert
        Assert.True(observer.IsReady);
        Assert.InRange(broker.Calls.Count(call => call == "LIST"), 3, 6);
        await observer.DisposeAsync();
    }

    [Fact]
    public async Task ShouldRejectCursorGivenNonProgressingLeaseListWhenBootstrapping()
    {
        // Arrange
        var broker = new FakeLeaseBroker();
        var cursor = new LeaseListCursor(7, 10);
        broker.QueueListPage([], cursor);
        broker.QueueListPage([], cursor);

        // Act
        await using var leaseClient = new LeaseClient(broker.RequestAsync, broker.RegisterNotificationHandler);


        // Assert
        var error = await Assert.ThrowsAsync<LeaseException>(() =>
            leaseClient.ObserveAsync("lease://acme/renderers/*"));

        Assert.Equal("LIST_NON_PROGRESSING_CURSOR", error.Code);
        Assert.Equal(2, broker.Calls.Count(call => call == "LIST"));
    }

    [Theory]
    [InlineData(0, 0.2, 256)]
    [InlineData(60, -0.1, 256)]
    [InlineData(60, 1.0, 256)]
    [InlineData(60, double.NaN, 256)]
    [InlineData(60, 0.2, 0)]
    public async Task ShouldRejectInvalidObserverResourceOptionsGivenActiveObserverWhenLifecycleChanges(
        int intervalSeconds,
        double jitterRatio,
        int updateBufferCapacity
    )
    {
        // Arrange
        var broker = new FakeLeaseBroker();
        await using var leaseClient = new LeaseClient(broker.RequestAsync, broker.RegisterNotificationHandler);
        var options = new LeaseObserveOptions
        {
            ReconciliationInterval = TimeSpan.FromSeconds(intervalSeconds),
            ReconciliationJitterRatio = jitterRatio,
            UpdateBufferCapacity = updateBufferCapacity,
        };

        // Act
        var act = () => leaseClient.ObserveAsync("lease://acme/renderers/*", options);

        // Assert
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(act);
        Assert.Empty(broker.Calls);
    }

    [Fact]
    public async Task ShouldApplyBufferedNotificationsGivenBootstrapListWhenSubscriptionStartsFirst()
    {
        // Arrange
        var broker = new FakeLeaseBroker();
        var listGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        broker.QueueListPage(new[] { MakeItem("lease://acme/renderers/a") }, before: () => listGate.Task);
        broker.QueueListPage(new[] { MakeItem("lease://acme/renderers/a"), MakeItem("lease://acme/renderers/b") });

        await using var leaseClient = new LeaseClient(broker.RequestAsync, broker.RegisterNotificationHandler);

        // Act
        var observeTask = leaseClient.ObserveAsync("lease://acme/renderers/*");

        await WaitUntilAsync(() => broker.Calls.Contains("SUBSCRIBE") && broker.Calls.Contains("LIST"));
        // The subscribe ack must have landed before the list request was ever issued.
        Assert.Equal("SUBSCRIBE", broker.Calls.First());

        // A notification arrives for a route that is not yet in the first list page.
        broker.PushNotification(broker.LastSubscriptionId, "lease://acme/renderers/b");

        listGate.SetResult();
        await using var observer = await observeTask;

        // Assert
        Assert.True(observer.IsReady);
        Assert.Equal(2, broker.Calls.Count(call => call == "LIST"));
        Assert.True(observer.View.ContainsKey("lease://acme/renderers/b"));
        Assert.True(observer.View.ContainsKey("lease://acme/renderers/a"));
    }

    [Fact]
    public async Task ShouldPreserveCompleteItemsGivenSteadyStateNotificationWhenObserverRelists()
    {
        // Arrange
        var broker = new FakeLeaseBroker();
        broker.QueueListPage(new[] { MakeItem("lease://acme/renderers/a") });
        broker.QueueListPage(new[]
        {
            MakeItem("lease://acme/renderers/a"),
            MakeItem("lease://acme/renderers/b", "worker-2", incarnation: 72, renewals: 3),
        });
        broker.QueueListPage(new[]
        {
            MakeItem("lease://acme/renderers/b", "worker-2", incarnation: 72, renewals: 3),
        });

        await using var leaseClient = new LeaseClient(broker.RequestAsync, broker.RegisterNotificationHandler);

        // Act
        await using var observer = await leaseClient.ObserveAsync("lease://acme/renderers/*");
        Assert.True(observer.IsReady);
        var listCallsAfterBootstrap = broker.Calls.Count(call => call == "LIST");

        broker.PushNotification(broker.LastSubscriptionId, "lease://acme/renderers/b");
        await WaitUntilAsync(() => observer.View.ContainsKey("lease://acme/renderers/b"));

        // Assert: LIST, not QUERY, preserves the fields QUERY cannot return.
        Assert.True(broker.Calls.Count(call => call == "LIST") > listCallsAfterBootstrap);
        Assert.DoesNotContain("QUERY", broker.Calls);
        Assert.Equal("worker-2", observer.View["lease://acme/renderers/b"].OwnerId);
        Assert.Equal(72UL, observer.View["lease://acme/renderers/b"].HolderIncarnation);
        Assert.Equal(3U, observer.View["lease://acme/renderers/b"].Renewals);

        // A notification for a route that is no longer held removes it from the view.
        broker.PushNotification(broker.LastSubscriptionId, "lease://acme/renderers/a");
        await WaitUntilAsync(() => !observer.View.ContainsKey("lease://acme/renderers/a"));

        Assert.False(observer.View.ContainsKey("lease://acme/renderers/a"));
    }

    [Fact]
    public async Task ShouldReconcileOnAPeriodicIntervalGivenActiveObserverWhenLifecycleChanges()
    {
        // Arrange
        var broker = new FakeLeaseBroker();
        broker.QueueListPage(new[] { MakeItem("lease://acme/renderers/a") });
        broker.QueueListPage(new[] { MakeItem("lease://acme/renderers/a"), MakeItem("lease://acme/renderers/b") });
        broker.DefaultListPage = new[] { MakeItem("lease://acme/renderers/a"), MakeItem("lease://acme/renderers/b") };

        await using var leaseClient = new LeaseClient(broker.RequestAsync, broker.RegisterNotificationHandler);
        var options = new LeaseObserveOptions
        {
            ReconciliationInterval = TimeSpan.FromMilliseconds(20),
            ReconciliationJitterRatio = 0,
        };

        // Act
        await using var observer = await leaseClient.ObserveAsync("lease://acme/renderers/*", options);
        var listCallsAfterBootstrap = broker.Calls.Count(call => call == "LIST");

        // Assert: periodic reconciliation eventually issues another full relist without any notification.
        await WaitUntilAsync(
            () => broker.Calls.Count(call => call == "LIST") > listCallsAfterBootstrap,
            TimeSpan.FromSeconds(2));
        Assert.True(observer.View.ContainsKey("lease://acme/renderers/b"));
    }

    [Fact]
    public async Task ShouldRebootstrapFromScratchGivenConnectionLossWhenConnectionReconnects()
    {
        // Arrange
        var broker = new FakeLeaseBroker();
        broker.QueueListPage(new[] { MakeItem("lease://acme/renderers/a") });
        broker.QueueListPage(new[] { MakeItem("lease://acme/renderers/a"), MakeItem("lease://acme/renderers/c") });

        await using var leaseClient = new LeaseClient(broker.RequestAsync, broker.RegisterNotificationHandler);

        // Act
        await using var observer = await leaseClient.ObserveAsync("lease://acme/renderers/*");
        var subscribeCallsBeforeReconnect = broker.Calls.Count(call => call == "SUBSCRIBE");
        var unsubscribeCallsBeforeReconnect = broker.Calls.Count(call => call == "UNSUBSCRIBE");
        var listCallsBeforeReconnect = broker.Calls.Count(call => call == "LIST");

        await leaseClient.SimulateReconnectAsync();
        await WaitUntilAsync(() => observer.IsReady && observer.View.ContainsKey("lease://acme/renderers/c"));

        // Assert: RestoreSubscriptionsAsync already re-subscribes the wire-level route, so the
        // observer's own bootstrap must not tear down and re-establish it a second time - exactly
        // one SUBSCRIBE (the restore) and zero UNSUBSCRIBE/extra SUBSCRIBE round trips from the
        // observer, plus exactly one fresh LIST pass.
        Assert.Equal(subscribeCallsBeforeReconnect + 1, broker.Calls.Count(call => call == "SUBSCRIBE"));
        Assert.Equal(unsubscribeCallsBeforeReconnect, broker.Calls.Count(call => call == "UNSUBSCRIBE"));
        Assert.Equal(listCallsBeforeReconnect + 1, broker.Calls.Count(call => call == "LIST"));
        Assert.True(observer.IsReady);
        Assert.True(observer.View.ContainsKey("lease://acme/renderers/c"));
    }

    [Fact]
    public async Task ShouldNotThrowOrLeakGivenReconnectBootstrapInFlightWhenDisposed()
    {
        // Arrange
        var broker = new FakeLeaseBroker();
        broker.QueueListPage(new[] { MakeItem("lease://acme/renderers/a") });
        var listGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        broker.QueueListPage(new[] { MakeItem("lease://acme/renderers/a") }, before: () => listGate.Task);

        await using var leaseClient = new LeaseClient(broker.RequestAsync, broker.RegisterNotificationHandler);

        var observer = await leaseClient.ObserveAsync("lease://acme/renderers/*");
        Assert.True(observer.IsReady);

        // Act: a reconnect-triggered bootstrap is blocked mid-LIST while DisposeAsync races it.
        var reconnectTask = leaseClient.SimulateReconnectAsync().AsTask();
        await WaitUntilAsync(() => broker.Calls.Count(call => call == "LIST") == 2);

        var disposeTask = observer.DisposeAsync().AsTask();
        await Task.Delay(50);

        listGate.SetResult();

        var both = Task.WhenAll(reconnectTask, disposeTask);
        await both.WaitAsync(TimeSpan.FromSeconds(5));

        // Assert: neither the reconnect callback nor DisposeAsync throws (no unhandled
        // ObjectDisposedException from a torn-down _refreshGate/_subscription).
        await reconnectTask;
        await disposeTask;

        // No live wire subscription remains after dispose completes.
        Assert.Contains("UNSUBSCRIBE", broker.Calls);

        // No orphaned consumer-loop task keeps running: a post-dispose notification must not
        // resurrect background processing.
        broker.PushNotification(broker.LastSubscriptionId, "lease://acme/renderers/z");
        await Task.Delay(50);
        Assert.False(observer.View.ContainsKey("lease://acme/renderers/z"));
    }

    [Fact]
    public async Task ShouldCoalesceReconnectGivenBootstrapListInFlightWhenSecondReconnectOccurs()
    {
        // Arrange
        var broker = new FakeLeaseBroker();
        broker.QueueListPage(new[] { MakeItem("lease://acme/renderers/a") });
        var listGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        broker.QueueListPage(new[] { MakeItem("lease://acme/renderers/stale") }, before: () => listGate.Task);
        broker.DefaultListPage = new[] { MakeItem("lease://acme/renderers/recovered") };
        await using var leaseClient = new LeaseClient(broker.RequestAsync, broker.RegisterNotificationHandler);
        await using var observer = await leaseClient.ObserveAsync("lease://acme/renderers/*");

        // Act
        var firstReconnect = leaseClient.SimulateReconnectAsync().AsTask();
        await WaitUntilAsync(() => broker.Calls.Count(call => call == "LIST") == 2);
        var secondReconnect = leaseClient.SimulateReconnectAsync().AsTask();
        listGate.SetResult();
        await Task.WhenAll(firstReconnect, secondReconnect);
        await WaitUntilAsync(() => observer.IsReady);

        // Assert
        Assert.True(observer.View.ContainsKey("lease://acme/renderers/recovered"));
        Assert.False(observer.View.ContainsKey("lease://acme/renderers/stale"));
    }

    [Fact]
    public async Task ShouldRetryATransientListFailureAfterReconnectGivenActiveObserverWhenLifecycleChanges()
    {
        // Arrange
        var broker = new FakeLeaseBroker();
        broker.QueueListPage(new[] { MakeItem("lease://acme/renderers/a") });
        broker.DefaultListPage = new[] { MakeItem("lease://acme/renderers/recovered") };
        await using var leaseClient = new LeaseClient(broker.RequestAsync, broker.RegisterNotificationHandler);
        await using var observer = await leaseClient.ObserveAsync("lease://acme/renderers/*");
        broker.QueueListFailure(new InvalidOperationException("transient LIST failure"));

        // Act
        await leaseClient.SimulateReconnectAsync();

        // Assert
        await WaitUntilAsync(
            () => observer.IsReady && observer.View.ContainsKey("lease://acme/renderers/recovered"),
            TimeSpan.FromSeconds(5));
        Assert.True(broker.Calls.Count(call => call == "LIST") >= 3);
        Assert.Equal(3, broker.Calls.Count(call => call == "SUBSCRIBE"));
    }

    [Fact]
    public async Task ShouldRecoverInventoryGivenBufferOverflowWhenResubscribeInitiallyFails()
    {
        // Arrange
        var broker = new FakeLeaseBroker();
        broker.QueueListPage(new[] { MakeItem("lease://acme/renderers/a") });
        await using var leaseClient = new LeaseClient(
            async (messageType, payload, ct) => new ReadOnlyMemory<byte>(
                await broker.RequestAsync(messageType, payload.ToArray(), ct)),
            (messageType, handler) => broker.RegisterNotificationHandler(
                messageType,
                payload => handler(payload)),
            subscriptionBufferCapacity: 1);

        await using var observer = await leaseClient.ObserveAsync("lease://acme/renderers/*");
        var readyBeforeOverflow = observer.IsReady;
        broker.QueueSubscribeFailure(new InvalidOperationException("transient subscribe failure"));

        // Hold a LIST open so the overflow arrives while a refresh is running. Its result is discarded.
        var listStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseList = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        broker.QueueListPage(new[] { MakeItem("lease://acme/renderers/a") }, before: () =>
        {
            listStarted.SetResult();
            return releaseList.Task;
        });

        // Hold the recovery response until the test can observe readiness.
        var recoveryListStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseRecoveryList = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        broker.QueueListPage(new[] { MakeItem("lease://acme/renderers/recovered") }, before: () =>
        {
            recoveryListStarted.SetResult();
            return releaseRecoveryList.Task;
        });

        // Act
        bool readyDuringRecovery;

        try
        {
            var subscriptionId = broker.LastSubscriptionId;
            broker.PushNotification(subscriptionId, "lease://acme/renderers/a");
            await listStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            using var overflowDeadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));

            // The observer keeps emptying its buffer, so push until one notification finds it full.
            while (observer.IsReady)
            {
                overflowDeadline.Token.ThrowIfCancellationRequested();
                broker.PushNotification(subscriptionId, "lease://acme/renderers/a");
            }

            releaseList.SetResult();
            await recoveryListStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            readyDuringRecovery = observer.IsReady;
        }
        finally
        {
            releaseList.TrySetResult();
            releaseRecoveryList.TrySetResult();
        }


        await WaitUntilAsync(
            () => observer.IsReady && observer.View.ContainsKey("lease://acme/renderers/recovered"),
            TimeSpan.FromSeconds(5));

        // Assert
        Assert.True(readyBeforeOverflow);
        Assert.False(readyDuringRecovery);
        Assert.Equal(3, broker.Calls.Count(call => call == "SUBSCRIBE"));
        Assert.True(broker.Calls.Count(call => call == "LIST") >= 2);
    }

    [Fact]
    public async Task ShouldStopBackgroundWorkAndUnsubscribeGivenActiveObserverWhenDisposed()
    {
        // Arrange
        var broker = new FakeLeaseBroker();
        broker.QueueListPage(new[] { MakeItem("lease://acme/renderers/a") });
        broker.DefaultListPage = new[] { MakeItem("lease://acme/renderers/a") };

        await using var leaseClient = new LeaseClient(broker.RequestAsync, broker.RegisterNotificationHandler);
        var options = new LeaseObserveOptions
        {
            ReconciliationInterval = TimeSpan.FromMilliseconds(15),
            ReconciliationJitterRatio = 0,
        };

        var observer = await leaseClient.ObserveAsync("lease://acme/renderers/*", options);
        var subscriptionId = broker.LastSubscriptionId;

        // Act
        await observer.DisposeAsync();
        var listCallsAtDisposal = broker.Calls.Count(call => call == "LIST");
        await Task.Delay(100);

        // Assert
        Assert.Contains("UNSUBSCRIBE", broker.Calls);
        Assert.Equal(listCallsAtDisposal, broker.Calls.Count(call => call == "LIST"));

        // A notification arriving after disposal must not resurrect background processing.
        broker.PushNotification(subscriptionId, "lease://acme/renderers/z");
        await Task.Delay(50);
        Assert.False(observer.View.ContainsKey("lease://acme/renderers/z"));
    }

    static LeaseListItem MakeItem(
        string route,
        string owner = "worker-1",
        ulong incarnation = 1,
        TimeSpan? expiresIn = null,
        uint renewals = 0
    ) =>
        new(route, owner, incarnation, new DateTimeOffset(2026, 8, 29, 0, 0, 0, TimeSpan.Zero), expiresIn ?? TimeSpan.FromSeconds(30), renewals);

    static async Task WaitUntilAsync(Func<bool> condition, TimeSpan? timeout = null)
    {
        var deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(2));

        while (!condition())
        {
            if (DateTime.UtcNow > deadline)
            {
                throw new TimeoutException("Condition was not met within the timeout.");
            }

            await Task.Delay(10);
        }
    }

    sealed class FakeLeaseBroker
    {
        readonly ConcurrentQueue<(IReadOnlyList<LeaseListItem> Items, LeaseListCursor? Next, Func<Task>? Before)> _listPages = new();
        readonly ConcurrentQueue<Exception> _listFailures = new();
        readonly ConcurrentQueue<Exception> _subscribeFailures = new();
        long _nextSubscriptionId;

        public ConcurrentQueue<string> Calls { get; } = new();

        public ulong LastSubscriptionId { get; private set; }

        public Action<byte[]>? NotifyHandler { get; private set; }

        public IReadOnlyList<LeaseListItem>? DefaultListPage { get; set; }

        public void QueueListPage(IReadOnlyList<LeaseListItem> items, LeaseListCursor? next = null, Func<Task>? before = null) => _listPages.Enqueue((items, next, before));

        public void QueueSubscribeFailure(Exception error) => _subscribeFailures.Enqueue(error);

        public void QueueListFailure(Exception error) => _listFailures.Enqueue(error);

        public async Task<byte[]> RequestAsync(ushort messageType, byte[] payload, CancellationToken ct)
        {
            if (messageType == MessageTypes.LeaseSubscribe)
            {
                Calls.Enqueue("SUBSCRIBE");

                if (_subscribeFailures.TryDequeue(out var subscribeFailure))
                {
                    throw subscribeFailure;
                }

                LastSubscriptionId = (ulong)Interlocked.Increment(ref _nextSubscriptionId);
                using var writer = new BinaryBufferWriter();
                writer.WriteU8(0);
                writer.WriteU64(LastSubscriptionId);
                return writer.Build();
            }

            if (messageType == MessageTypes.LeaseUnsubscribe)
            {
                Calls.Enqueue("UNSUBSCRIBE");
                using var writer = new BinaryBufferWriter();
                writer.WriteU8(0);
                return writer.Build();
            }

            if (messageType == MessageTypes.LeaseList)
            {
                Calls.Enqueue("LIST");

                if (_listFailures.TryDequeue(out var listFailure))
                {
                    throw listFailure;
                }

                if (!_listPages.TryDequeue(out var page))
                {
                    page = (DefaultListPage ?? Array.Empty<LeaseListItem>(), null, null);
                }

                if (page.Before is not null)
                {
                    await page.Before().ConfigureAwait(false);
                }

                using var writer = new BinaryBufferWriter();
                writer.WriteU8(0);
                writer.WriteU32((uint)page.Items.Count);

                foreach (var item in page.Items)
                {
                    writer.WriteString(item.Route);
                    writer.WriteString(item.OwnerId);
                    writer.WriteU64(item.HolderIncarnation);
                    writer.WriteString(item.AcquiredAt.ToString("O", CultureInfo.InvariantCulture));
                    writer.WriteU64((ulong)item.ExpiresIn.TotalSeconds);
                    writer.WriteU32(item.Renewals);
                }


                writer.WriteU8((byte)(page.Next is null ? 0 : 1));

                if (page.Next is not null)
                {
                    writer.WriteU64(page.Next.SnapshotId);
                    writer.WriteU32(page.Next.Offset);
                }


                return writer.Build();
            }

            throw new InvalidOperationException($"FakeLeaseBroker received an unexpected message type {messageType}");
        }

        public TestRegistration RegisterNotificationHandler(ushort messageType, Action<byte[]> handler)
        {
            Assert.Equal(MessageTypes.LeaseNotify, messageType);
            NotifyHandler = handler;
            return new TestRegistration();
        }

        public void PushNotification(ulong subscriptionId, string route)
        {
            using var writer = new BinaryBufferWriter();
            writer.WriteU64(subscriptionId);
            writer.WriteString(route);
            writer.WriteU32(0);
            NotifyHandler?.Invoke(writer.Build());
        }
    }
}
