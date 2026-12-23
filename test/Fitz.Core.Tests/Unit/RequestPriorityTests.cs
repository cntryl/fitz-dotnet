using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class RequestPriorityTests
{
    static readonly TimeSpan Limit = TimeSpan.FromSeconds(5);

    [Theory]
    [InlineData(MessageTypes.LeaseRenew)]
    [InlineData(MessageTypes.LeaseRelease)]
    public async Task ShouldSendAtOnceGivenWaitingAcquiresFillTheGateWhenLeaseIsKeptOrReleased(ushort messageType)
    {
        // Arrange
        await using var transport = new HeldSendTransport(messageType);
        await using var connection = await ConnectAsync(transport, maxInFlight: 3);
        var acquires = Send(connection, MessageTypes.LeaseAcquire, count: 4);

        // Act
        var urgent = Send(connection, messageType, count: 1);

        // Assert
        await transport.Written.Task.WaitAsync(Limit);
        Assert.DoesNotContain(acquires.Concat(urgent), request => request.IsCompleted);
    }

    [Theory]
    [InlineData(MessageTypes.QueueComplete)]
    [InlineData(MessageTypes.QueueNack)]
    [InlineData(MessageTypes.QueueExtend)]
    [InlineData(MessageTypes.KvPut)]
    public async Task ShouldSendAtOnceGivenParkedReservesWhenShortRequestArrives(ushort messageType)
    {
        // Arrange
        await using var transport = new HeldSendTransport(messageType);
        await using var connection = await ConnectAsync(transport, maxInFlight: 4);
        var reserves = Send(connection, MessageTypes.QueueReserve, count: 5);

        // Act
        var settlement = Send(connection, messageType, count: 1);

        // Assert
        await transport.Written.Task.WaitAsync(Limit);
        Assert.DoesNotContain(reserves.Concat(settlement), request => request.IsCompleted);
    }

    [Theory]
    [InlineData(MessageTypes.QueueComplete)]
    [InlineData(MessageTypes.QueueNack)]
    [InlineData(MessageTypes.QueueExtend)]
    public async Task ShouldSendSettlementBeforeQueuedReserveGivenOneSharedSlotWhenItFrees(ushort messageType)
    {
        // Arrange
        await using var transport = new HeldSendTransport(messageType);
        await using var connection = await ConnectAsync(transport, maxInFlight: 2);
        var reserves = Send(connection, MessageTypes.QueueReserve, count: 2);
        var settlement = Send(connection, messageType, count: 1);

        // Act
        transport.QueueResponse(MessageTypes.QueueReserve, [0]);
        await reserves[0].WaitAsync(Limit);

        // Assert
        await transport.Written.Task.WaitAsync(Limit);
        Assert.False(reserves[1].IsCompleted);
        Assert.False(settlement[0].IsCompleted);
        Assert.Equal([MessageTypes.Connect, MessageTypes.QueueReserve, messageType], SentTypes(transport));
    }

    [Fact]
    public async Task ShouldServeOrdinaryRequestGivenManyQueuedSettlementsWhenOneSlotIsShared()
    {
        // Arrange
        const int settlements = 40;
        await using var transport = new HeldSendTransport(MessageTypes.KvGet);
        await using var connection = await ConnectAsync(transport, maxInFlight: 2);
        var parked = Send(connection, MessageTypes.QueueReserve, count: 1);
        var ordinary = Send(connection, MessageTypes.KvGet, count: 1);
        var completions = Send(connection, MessageTypes.QueueComplete, settlements);
        transport.QueueResponse(MessageTypes.KvGet, [0]);

        for (var i = 0; i < settlements; i++)
            transport.QueueResponse(MessageTypes.QueueComplete, [0]);

        // Act
        transport.QueueResponse(MessageTypes.QueueReserve, [0]);
        await Task.WhenAll([.. parked, .. ordinary, .. completions]).WaitAsync(Limit);

        // Assert
        var sent = SentTypes(transport);
        Assert.InRange(Array.IndexOf(sent, MessageTypes.KvGet), 0, sent.Length - settlements / 2);
    }

    [Theory]
    [InlineData(MessageTypes.RpcResponse)]
    [InlineData(MessageTypes.RpcCancel)]
    [InlineData(MessageTypes.NoticePublish)]
    public async Task ShouldSendAtOnceGivenFullGateWhenBrokerCountsNoSlot(ushort messageType)
    {
        // Arrange
        await using var transport = new TestQueuedTransport();
        await using var connection = await ConnectAsync(transport, maxInFlight: 1);
        var held = Send(connection, MessageTypes.KvGet, count: 1);

        // Act
        await connection.SendAsync(messageType, ReadOnlyMemory<byte>.Empty).AsTask().WaitAsync(Limit);

        // Assert
        Assert.False(held[0].IsCompleted);
        Assert.Equal([MessageTypes.Connect, MessageTypes.KvGet, messageType], SentTypes(transport));
    }

    static async Task<FitzConnection> ConnectAsync(TestQueuedTransport transport, int maxInFlight)
    {
        var connection = new FitzConnection(new ClientConfig(transport.Url) { MaxInFlightRequests = maxInFlight }, () => transport);
        await connection.ConnectAsync();
        return connection;
    }

    static Task[] Send(FitzConnection connection, ushort messageType, int count) =>
        [.. Enumerable.Range(0, count).Select(_ => connection.RequestAsync(messageType, ReadOnlyMemory<byte>.Empty).AsTask())];

    static ushort[] SentTypes(TestQueuedTransport transport) =>
        [.. transport.SentFrames.Select(frame => FrameCodec.DecodeStrict(frame).MessageType)];
}
