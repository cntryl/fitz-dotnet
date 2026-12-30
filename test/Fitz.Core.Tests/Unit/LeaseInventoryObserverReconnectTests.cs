using System.Collections.Concurrent;
using System.Globalization;
using Cntryl.Fitz.Domains.Lease;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

/// <summary>An observer rebuilds its view after a reconnect without holding the reconnect up.</summary>
public sealed class LeaseInventoryObserverReconnectTests
{
    const string Pattern = "lease://acme/renderers/*";
    const string Route = "lease://acme/renderers/a";
    const string KvRoute = "kv://acme/users/profile";
    static readonly TimeSpan Interval = TimeSpan.FromSeconds(17);
    static readonly TimeSpan Deadline = TimeSpan.FromSeconds(5);

    static readonly LeaseObserveOptions Options = new()
    {
        ReconciliationInterval = Interval,
        ReconciliationJitterRatio = 0,
    };

    [Fact]
    public async Task ShouldReconnectGivenReconciliationDueDuringOutageWhenConnectionReturns()
    {
        // Arrange
        var time = new ManualTimeProvider();
        await using var first = Broker();
        await using var second = Broker(Route);
        var sessions = new Sessions(first, second);
        await using var client = sessions.CreateClient(time);
        await client.ConnectAsync();
        await using var observer = await client.Lease.ObserveAsync(Pattern, Options);
        await time.WaitForTimerAsync(Interval);

        // Act
        first.Drop();
        await sessions.LastSessionStarting.WaitAsync(Deadline);
        await Task.Run(() => time.Advance(Interval));
        sessions.AdmitLastSession();
        await using var transaction = await client.Kv.BeginAsync(KvRoute).WaitAsync(Deadline);
        await WaitUntilAsync(() => observer.IsReady);

        // Assert
        Assert.Equal([Route], observer.View.Keys);
    }

    [Fact]
    public async Task ShouldReconnectGivenSessionLostDuringRebuildWhenConnectionReturns()
    {
        // Arrange
        var time = new ManualTimeProvider();
        await using var first = Broker();
        await using var second = Broker();
        await using var third = Broker(Route);
        second.Replies[MessageTypes.LeaseList] = () => null;
        var sessions = new Sessions(first, second, third);
        await using var client = sessions.CreateClient(time);
        await client.ConnectAsync();
        await using var observer = await client.Lease.ObserveAsync(Pattern, Options);

        // Act
        first.Drop();
        await WaitUntilAsync(() => second.Requests.Any(frame => frame.MessageType == MessageTypes.LeaseList));
        second.Drop();
        await sessions.LastSessionStarting.WaitAsync(Deadline);

        // The failed rebuild is retried after a delay. Let that delay pass while no session is ready.
        for (var step = 0; step < 20; step++)
        {
            time.Advance(TimeSpan.FromMilliseconds(100));
            await Task.Delay(TimeSpan.FromMilliseconds(5));
        }

        sessions.AdmitLastSession();
        await using var transaction = await client.Kv.BeginAsync(KvRoute).WaitAsync(Deadline);
        await WaitUntilAsync(() => observer.IsReady);

        // Assert
        Assert.Equal([Route], observer.View.Keys);
    }

    [Fact]
    public async Task ShouldServeOtherDomainsGivenObserverListHeldOpenWhenConnectionReturns()
    {
        // Arrange
        await using var first = Broker();
        await using var second = Broker();
        second.Replies[MessageTypes.LeaseList] = () => null;
        var sessions = new Sessions(first, second);
        await using var client = sessions.CreateClient(new ManualTimeProvider());
        await client.ConnectAsync();
        await using var observer = await client.Lease.ObserveAsync(Pattern, Options);

        // Act
        first.Drop();
        sessions.AdmitLastSession();
        await WaitUntilAsync(() => second.Requests.Any(frame => frame.MessageType == MessageTypes.LeaseList));
        await using var transaction = await client.Kv.BeginAsync(KvRoute).WaitAsync(Deadline);

        // Assert
        Assert.False(observer.IsReady);
        Assert.Contains(second.Requests, frame => frame.MessageType == MessageTypes.KvBegin);
    }

    [Fact]
    public async Task ShouldListOnlyOnEstablishedSessionGivenReconnectWhenRebuildingView()
    {
        // Arrange
        await using var first = Broker();
        await using var second = Broker();
        var sessions = new Sessions(first, second);
        await using var client = sessions.CreateClient(new ManualTimeProvider());
        await client.ConnectAsync();
        await using var observer = await client.Lease.ObserveAsync(Pattern, Options);
        var statesWhenListed = new ConcurrentQueue<ConnectionState>();
        second.Replies[MessageTypes.LeaseList] = () =>
        {
            statesWhenListed.Enqueue(client.State);
            return Inventory(Route);
        };

        // Act
        first.Drop();
        sessions.AdmitLastSession();
        await WaitUntilAsync(() => observer.IsReady && observer.View.ContainsKey(Route));

        // Assert
        Assert.Equal(ConnectionState.Authenticated, Assert.Single(statesWhenListed));
    }

    [Fact]
    public async Task ShouldStayNotReadyGivenReconnectWhenRebuildListIsPending()
    {
        // Arrange
        var rebuild = new TaskCompletionSource<ReadOnlyMemory<byte>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var lists = 0;
        await using var leases = new LeaseClient(
            (messageType, _, ct) => messageType switch
            {
                MessageTypes.LeaseSubscribe => ValueTask.FromResult<ReadOnlyMemory<byte>>(Subscribed()),
                MessageTypes.LeaseList when Interlocked.Increment(ref lists) > 1 =>
                    new ValueTask<ReadOnlyMemory<byte>>(rebuild.Task.WaitAsync(ct)),
                MessageTypes.LeaseList => ValueTask.FromResult<ReadOnlyMemory<byte>>(Inventory()),
                _ => ValueTask.FromResult<ReadOnlyMemory<byte>>(new byte[] { 0 }),
            },
            registerNotificationHandler: (_, _) => new TestRegistration());
        await using var observer = await leases.ObserveAsync(Pattern);

        // Act
        await leases.SimulateReconnectAsync().AsTask().WaitAsync(Deadline);
        var readyBeforeList = observer.IsReady;
        rebuild.SetResult(Inventory(Route));
        await WaitUntilAsync(() => observer.IsReady);

        // Assert
        Assert.False(readyBeforeList);
        Assert.Equal([Route], observer.View.Keys);
    }

    static ScriptedBroker Broker(params string[] heldRoutes)
    {
        var broker = new ScriptedBroker();
        broker.Replies[MessageTypes.KvBegin] = () => ScriptedBroker.Bytes((ref BinaryBufferWriter writer) =>
        {
            writer.WriteU8(0);
            writer.WriteU64(7);
        });
        broker.Replies[MessageTypes.LeaseSubscribe] = Subscribed;
        broker.Replies[MessageTypes.LeaseList] = () => Inventory(heldRoutes);
        return broker;
    }

    static byte[] Subscribed() => ScriptedBroker.Bytes((ref BinaryBufferWriter writer) =>
    {
        writer.WriteU8(0);
        writer.WriteU64(5);
    });

    static byte[] Inventory(params string[] heldRoutes) => ScriptedBroker.Bytes((ref BinaryBufferWriter writer) =>
    {
        writer.WriteU8(0);
        writer.WriteU32((uint)heldRoutes.Length);

        foreach (var route in heldRoutes)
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

    static async Task WaitUntilAsync(Func<bool> condition)
    {
        using var deadline = new CancellationTokenSource(Deadline);

        while (!condition())
            await Task.Delay(TimeSpan.FromMilliseconds(1), deadline.Token);
    }

    /// <summary>
    /// Serves one broker per connection attempt and holds the last handshake open until the test
    /// admits it, so the outage lasts exactly as long as the test needs.
    /// </summary>
    sealed class Sessions(params ScriptedBroker[] brokers)
    {
        readonly TaskCompletionSource _starting = new(TaskCreationOptions.RunContinuationsAsynchronously);
        readonly TaskCompletionSource _admitted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        int _transports;
        int _handshakes;

        internal Task LastSessionStarting => _starting.Task;

        internal void AdmitLastSession() => _admitted.TrySetResult();

        internal FitzClient CreateClient(TimeProvider time) => new(
            new ClientConfig(brokers[0].Url)
            {
                TransportFactory = _ => brokers[Interlocked.Increment(ref _transports) - 1],
                TokenProvider = async ct =>
                {
                    if (Interlocked.Increment(ref _handshakes) == brokers.Length)
                    {
                        _starting.TrySetResult();
                        await _admitted.Task.WaitAsync(ct);
                    }

                    return string.Empty;
                },
                Reconnect = new ReconnectOptions(Backoff: TimeSpan.Zero, MaxBackoff: TimeSpan.Zero),
                Retry = new RetryOptions(Enabled: false),
            },
            time);
    }
}
