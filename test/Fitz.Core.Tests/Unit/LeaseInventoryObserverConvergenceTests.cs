using System.Collections.Concurrent;
using System.Globalization;
using Cntryl.Fitz.Domains.Lease;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

/// <summary>
/// A ready observer reflects every change it was told about, without help from the periodic
/// reconciliation, which these tests keep out of reach.
/// </summary>
public sealed class LeaseInventoryObserverConvergenceTests
{
    const string Pattern = "lease://acme/renderers/*";
    const string Route = "lease://acme/renderers/a";
    const int ImmediatePasses = 3;
    static readonly TimeSpan Deadline = TimeSpan.FromSeconds(5);
    static readonly LeaseObserveOptions Options = new() { ReconciliationInterval = TimeSpan.FromDays(1) };

    [Fact]
    public async Task ShouldReportLeaseGivenNotificationDuringLastPassWhenBootstrapping()
    {
        // Arrange
        var time = new ManualTimeProvider();
        var broker = new InventoryBroker();
        broker.AfterSnapshot = list =>
        {
            if (list > ImmediatePasses)
                return;

            if (list == ImmediatePasses)
                broker.Held = [Route];

            broker.Notify(Route);
        };
        await using var leases = broker.CreateClient(time);

        // Act
        await using var observer = await leases.ObserveAsync(Pattern, Options);
        var updates = Collect(observer);
        await AdvanceUntilAsync(time, () => !updates.IsEmpty);

        // Assert
        var update = Assert.Single(updates);
        Assert.Equal(Route, update.Route);
        Assert.NotNull(update.Item);
        Assert.Equal([Route], observer.View.Keys);
    }

    [Fact]
    public async Task ShouldReportLeaseGivenNotificationDuringLastPassWhenRefreshing()
    {
        // Arrange
        const int bootstrapPasses = 1;
        const int lastPass = bootstrapPasses + ImmediatePasses;
        var time = new ManualTimeProvider();
        var broker = new InventoryBroker();
        broker.AfterSnapshot = list =>
        {
            if (list is <= bootstrapPasses or > lastPass)
                return;

            if (list == lastPass)
                broker.Held = [Route];

            broker.Notify(Route);
        };
        await using var leases = broker.CreateClient(time);
        await using var observer = await leases.ObserveAsync(Pattern, Options);
        var updates = Collect(observer);

        // Act
        broker.Notify(Route);
        await AdvanceUntilAsync(time, () => updates.Any(update => update.Item is not null));

        // Assert
        Assert.All(updates, update => Assert.Equal(Route, update.Route));
        Assert.Equal([Route], observer.View.Keys);
    }

    [Fact]
    public async Task ShouldRetryAndReportRouteGivenListFailsOnceWhenNotified()
    {
        // Arrange
        var time = new ManualTimeProvider();
        var broker = new InventoryBroker();
        await using var leases = broker.CreateClient(time);
        await using var observer = await leases.ObserveAsync(Pattern, Options);
        var updates = Collect(observer);
        broker.Held = [Route];
        broker.AfterSnapshot = list =>
        {
            if (list == 2)
                throw new InvalidOperationException("transient LIST failure");
        };

        // Act
        broker.Notify(Route);
        await AdvanceUntilAsync(time, () => !updates.IsEmpty);

        // Assert
        var update = Assert.Single(updates);
        Assert.Equal(Route, update.Route);
        Assert.NotNull(update.Item);
        Assert.True(observer.IsReady);
        Assert.Equal([Route], observer.View.Keys);
        Assert.Equal(3, broker.Lists);
        Assert.Equal(1, broker.Subscribes);
    }

    [Fact]
    public async Task ShouldNotBeReadyGivenDisconnectWhenNoListHasCompletedSince()
    {
        // Arrange
        var broker = new InventoryBroker();
        await using var leases = broker.CreateClient(new ManualTimeProvider());
        await using var observer = await leases.ObserveAsync(Pattern, Options);
        var readyBeforeDisconnect = observer.IsReady;

        // Act
        broker.Disconnect();
        var readyAfterDisconnect = observer.IsReady;
        broker.Held = [Route];
        await leases.SimulateReconnectAsync();
        await WaitUntilAsync(() => observer.IsReady);

        // Assert
        Assert.True(readyBeforeDisconnect);
        Assert.False(readyAfterDisconnect);
        Assert.Equal([Route], observer.View.Keys);
        Assert.Equal(2, broker.Lists);
    }

    static ConcurrentQueue<LeaseInventoryUpdate> Collect(ILeaseInventoryObserver observer)
    {
        var updates = new ConcurrentQueue<LeaseInventoryUpdate>();
        _ = Task.Run(async () =>
        {
            await foreach (var update in observer.Updates)
                updates.Enqueue(update);
        });
        return updates;
    }

    static async Task WaitUntilAsync(Func<bool> condition)
    {
        using var deadline = new CancellationTokenSource(Deadline);

        while (!condition())
            await Task.Delay(TimeSpan.FromMilliseconds(1), deadline.Token);
    }

    // Retry delays are randomized, so step the clock until the retry has run.
    static async Task AdvanceUntilAsync(ManualTimeProvider time, Func<bool> condition)
    {
        using var deadline = new CancellationTokenSource(Deadline);

        while (!condition())
        {
            time.Advance(TimeSpan.FromMilliseconds(50));
            await Task.Delay(TimeSpan.FromMilliseconds(1), deadline.Token);
        }
    }

    [Fact]
    public async Task ShouldRebuildGivenRouteBudgetOverflowDuringListWithoutResubscribing()
    {
        // Arrange
        const string added = "lease://acme/renderers/new";
        var broker = new InventoryBroker();
        var time = new ManualTimeProvider();
        await using var client = broker.CreateClient(time);
        await using var observer = await client.ObserveAsync(Pattern, Options with { MaxPendingRouteBytes = 64 + 2L * Route.Length });
        broker.AfterSnapshot = list =>
        {
            if (list == 2)
            {
                broker.Held = [Route, added];
                broker.Notify(added);
            }
        };

        // Act
        broker.Notify(Route);
        await AdvanceUntilAsync(time, () => observer.IsReady && observer.View.ContainsKey(added));

        // Assert
        Assert.Equal(2, observer.View.Count);
        Assert.Equal(1, broker.Subscribes);
        Assert.Equal(3, broker.Lists);
    }

    [Fact]
    public async Task ShouldBecomeReadyGivenChangeDuringEveryListAfterRouteBudgetOverflow()
    {
        // Arrange
        const string added = "lease://acme/renderers/new";
        var broker = new InventoryBroker();
        var time = new ManualTimeProvider();
        await using var client = broker.CreateClient(time);
        await using var observer = await client.ObserveAsync(Pattern, Options with { MaxPendingRouteBytes = 64 + 2L * Route.Length });
        broker.AfterSnapshot = list =>
        {
            broker.Held = [Route, added];
            broker.Notify(list == 2 ? added : Route);
        };

        // Act
        broker.Notify(Route);
        await AdvanceUntilAsync(time, () => observer.IsReady && observer.View.ContainsKey(added));

        // Assert
        Assert.Equal(2, observer.View.Count);
        Assert.Equal(1, broker.Subscribes);
    }

    [Fact]
    public async Task ShouldReportEveryDifferenceGivenRouteBudgetOverflowWhenRebuilt()
    {
        // Arrange
        const string added = "lease://acme/renderers/new";
        const string released = "lease://acme/renderers/old";
        const string unchanged = "lease://acme/renderers/same";
        var broker = new InventoryBroker { Held = [released, unchanged] };
        var time = new ManualTimeProvider();
        await using var client = broker.CreateClient(time);
        await using var observer = await client.ObserveAsync(Pattern, Options with { MaxPendingRouteBytes = 64 + 2L * Route.Length });
        var updates = Collect(observer);
        broker.AfterSnapshot = list =>
        {
            if (list == 2)
            {
                broker.Held = [Route, added, unchanged];
                broker.Notify(added);
                broker.Notify(released);
            }
        };

        // Act
        broker.Notify(Route);
        await AdvanceUntilAsync(time, () => updates.Count >= 3);

        // Assert
        Assert.Equal([Route, added, released], updates.Select(static update => update.Route).Order(StringComparer.Ordinal));
        Assert.Null(updates.Single(static update => update.Route == released).Item);
        Assert.All(updates.Where(static update => update.Route != released), static update => Assert.NotNull(update.Item));
    }

    [Fact]
    public async Task ShouldRejectBootstrapGivenInventoryOverSnapshotBudget()
    {
        // Arrange
        var broker = new InventoryBroker { Held = [Route] };
        await using var client = broker.CreateClient(new ManualTimeProvider());

        // Act
        var error = await Record.ExceptionAsync(async () =>
        {
            await using var observer = await client.ObserveAsync(Pattern, new LeaseObserveOptions { MaxSnapshotBytes = 1 });
        });

        // Assert
        Assert.Equal("INVENTORY_LIMIT_EXCEEDED", Assert.IsType<LeaseException>(error).Code);
    }

    sealed class InventoryBroker
    {
        const ulong SubscriptionId = 5;
        Action<ReadOnlyMemory<byte>>? _notify;
        Action? _disconnect;
        int _lists;
        int _subscribes;

        internal IReadOnlyList<string> Held { get; set; } = [];

        /// <summary>
        /// Runs after a LIST has read the inventory and before its answer is returned, with the
        /// number of LISTs so far. What it changes is missing from that answer.
        /// </summary>
        internal Action<int>? AfterSnapshot { get; set; }

        internal int Lists => Volatile.Read(ref _lists);

        internal int Subscribes => Volatile.Read(ref _subscribes);

        internal LeaseClient CreateClient(TimeProvider time) => new(
            RequestAsync,
            registerNotificationHandler: (_, handler) =>
            {
                _notify = handler;
                return new TestRegistration();
            },
            registerOnDisconnect: listener =>
            {
                _disconnect += listener;
                return new TestRegistration(() => _disconnect -= listener);
            },
            timeProvider: time);

        internal void Disconnect() => _disconnect?.Invoke();

        internal void Notify(string route) => _notify?.Invoke(ScriptedBroker.Bytes((ref BinaryBufferWriter writer) =>
        {
            writer.WriteU64(SubscriptionId);
            writer.WriteString(route);
            writer.WriteU32(0);
        }));

        ValueTask<ReadOnlyMemory<byte>> RequestAsync(ushort messageType, ReadOnlyMemory<byte> payload, CancellationToken ct)
        {
            switch (messageType)
            {
                case MessageTypes.LeaseSubscribe:
                    Interlocked.Increment(ref _subscribes);
                    return ValueTask.FromResult<ReadOnlyMemory<byte>>(ScriptedBroker.Bytes((ref BinaryBufferWriter writer) =>
                    {
                        writer.WriteU8(0);
                        writer.WriteU64(SubscriptionId);
                    }));
                case MessageTypes.LeaseList:
                    var answer = Inventory(Held);
                    var list = Interlocked.Increment(ref _lists);
                    AfterSnapshot?.Invoke(list);
                    return ValueTask.FromResult<ReadOnlyMemory<byte>>(answer);
                default:
                    return ValueTask.FromResult<ReadOnlyMemory<byte>>(new byte[] { 0 });
            }
        }

        static byte[] Inventory(IReadOnlyList<string> routes) => ScriptedBroker.Bytes((ref BinaryBufferWriter writer) =>
        {
            writer.WriteU8(0);
            writer.WriteU32((uint)routes.Count);

            foreach (var route in routes)
            {
                writer.WriteString(route);
                writer.WriteString("acq-1");
                writer.WriteU64(1);
                writer.WriteString(DateTimeOffset.UnixEpoch.ToString("O", CultureInfo.InvariantCulture));
                writer.WriteU64(30);
                writer.WriteU32(0);
            }

            writer.WriteU8(0);
        });
    }
}
