using System.Collections.Concurrent;
using Cntryl.Fitz.Domains.Lease;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class LeaseInventoryObserverLimitsTests
{
    const string Pattern = "lease://acme/renderers/*";

    // The longest delay a .NET timer accepts, about 49.7 days.
    static readonly TimeSpan LongestTimer = TimeSpan.FromMilliseconds(uint.MaxValue - 1);

    [Fact]
    public async Task ShouldUnsubscribeOnceGivenUnboundedReconciliationIntervalWhenDisposed()
    {
        // Arrange
        var requests = new ConcurrentQueue<(ushort Type, byte[] Payload)>();
        var time = new ManualTimeProvider();
        await using var leases = CreateClient(requests, time);
        var observer = await leases.ObserveAsync(
            Pattern,
            new LeaseObserveOptions { ReconciliationInterval = TimeSpan.MaxValue, ReconciliationJitterRatio = 0 });
        var readyBeforeDisposal = observer.IsReady;

        // Act
        await time.WaitForTimerAsync(LongestTimer);
        await observer.DisposeAsync();

        // Assert
        Assert.True(readyBeforeDisposal);
        Assert.Single(requests, request => request.Type == MessageTypes.LeaseUnsubscribe);
    }

    [Fact]
    public async Task ShouldAskForLargestPageGivenManyLeasesWhenListingInventory()
    {
        // Arrange
        var requests = new ConcurrentQueue<(ushort Type, byte[] Payload)>();
        var interval = TimeSpan.FromSeconds(17);
        var time = new ManualTimeProvider();
        await using var leases = CreateClient(requests, time);

        // Act: one LIST builds the view and one comes from the reconciliation.
        await using var observer = await leases.ObserveAsync(
            Pattern,
            new LeaseObserveOptions { ReconciliationInterval = interval, ReconciliationJitterRatio = 0 });
        await time.WaitForTimerAsync(interval);
        time.Advance(interval);
        await time.WaitForTimerAsync(interval);

        // Assert
        var limits = requests
            .Where(request => request.Type == MessageTypes.LeaseList)
            .Select(request => PageLimit(request.Payload))
            .ToArray();
        Assert.Equal([500U, 500U], limits);
    }

    static LeaseClient CreateClient(ConcurrentQueue<(ushort Type, byte[] Payload)> requests, TimeProvider time) =>
        new(
            (messageType, payload, _) =>
            {
                requests.Enqueue((messageType, payload.ToArray()));
                return ValueTask.FromResult<ReadOnlyMemory<byte>>(messageType switch
                {
                    MessageTypes.LeaseSubscribe => Subscribed(),
                    MessageTypes.LeaseList => EmptyInventory(),
                    _ => ScriptedBroker.Bytes(static (ref BinaryBufferWriter writer) => writer.WriteU8(0)),
                });
            },
            registerNotificationHandler: (_, _) => new TestRegistration(),
            timeProvider: time);

    static uint PageLimit(byte[] listPayload)
    {
        var reader = new BinaryBufferReader(listPayload);
        _ = reader.ReadString();
        Assert.Equal((byte)0, reader.ReadU8());
        return reader.ReadU32();
    }

    static byte[] Subscribed() => ScriptedBroker.Bytes((ref BinaryBufferWriter writer) =>
    {
        writer.WriteU8(0);
        writer.WriteU64(5);
    });

    static byte[] EmptyInventory() => ScriptedBroker.Bytes((ref BinaryBufferWriter writer) =>
    {
        writer.WriteU8(0);
        writer.WriteU32(0);
        writer.WriteU8(0);
    });
}
