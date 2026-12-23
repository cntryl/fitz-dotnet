using System.Buffers.Binary;
using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Domains.Kv;
using Cntryl.Fitz.Domains.Queue;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

/// <summary>
/// No capability is known until HELLO arrives, so an operation that needs one has to wait for a
/// ready session before it can tell "not yet" from "not supported".
/// </summary>
public sealed class ReadySessionCapabilityTests
{
    const uint GetBatchCapability = 3;
    const string QueueRoute = "queue://prod/app/jobs";
    static readonly TimeSpan Deadline = TimeSpan.FromSeconds(10);
    static readonly QueueEnqueueOptions TwoHours = new(TimeToLive: TimeSpan.FromHours(2));

    [Fact]
    public async Task ShouldSendTtlGivenEnqueueStartedBeforeHelloWhenBrokerSupportsIt()
    {
        // Arrange
        await using var transport = new TestQueuedTransport { AutoHello = false };
        var sent = new SentFrameReader(transport);
        await using var connection = new FitzConnection(new ClientConfig(transport.Url), () => transport);
        await using var queue = new QueueClient(connection);
        var connecting = connection.ConnectAsync();
        await sent.NextAsync(MessageTypes.Connect);

        // Act
        var enqueue = queue.EnqueueAsync(QueueRoute, "job"u8.ToArray(), TwoHours);
        transport.QueueResponse(MessageTypes.QueueEnqueue, [0, 0, 0, 0, 0, 0, 0, 0, 1]);
        transport.QueueIncomingFrame(ConnectionNegotiationTests.HelloFrame());
        await connecting.WaitAsync(Deadline);
        var id = await enqueue.WaitAsync(Deadline);

        // Assert
        Assert.Equal(1UL, id);
        AssertTtl(await sent.NextAsync(MessageTypes.QueueEnqueue));
    }

    [Fact]
    public async Task ShouldSendTtlGivenEnqueueStartedDuringReconnectWhenBrokerSupportsIt()
    {
        // Arrange
        await using var first = new TestQueuedTransport();
        await using var second = new TestQueuedTransport { AutoHello = false };
        var sent = new SentFrameReader(second);
        var attempts = 0;
        var config = new ClientConfig(first.Url) { Reconnect = new ReconnectOptions(Backoff: TimeSpan.FromMilliseconds(1)) };
        await using var connection = new FitzConnection(config, () => ++attempts == 1 ? first : second);
        await using var queue = new QueueClient(connection);
        await connection.ConnectAsync();
        first.QueueClosed();
        await sent.NextAsync(MessageTypes.Connect);

        // Act
        var enqueue = queue.EnqueueAsync(QueueRoute, "job"u8.ToArray(), TwoHours);
        second.QueueResponse(MessageTypes.QueueEnqueue, [0, 0, 0, 0, 0, 0, 0, 0, 1]);
        second.QueueIncomingFrame(ConnectionNegotiationTests.HelloFrame());
        var id = await enqueue.WaitAsync(Deadline);

        // Assert
        Assert.Equal(1UL, id);
        AssertTtl(await sent.NextAsync(MessageTypes.QueueEnqueue));
    }

    [Fact]
    public async Task ShouldRejectTtlGivenConnectedBrokerWithoutSupportWhenEnqueueing()
    {
        // Arrange
        await using var transport = new TestQueuedTransport { AutoHello = false };
        var sent = new SentFrameReader(transport);
        await using var connection = new FitzConnection(new ClientConfig(transport.Url), () => transport);
        await using var queue = new QueueClient(connection);
        var connecting = connection.ConnectAsync();
        await sent.NextAsync(MessageTypes.Connect);
        transport.QueueIncomingFrame(HelloWithoutCapabilities());
        await connecting.WaitAsync(Deadline);

        // Act
        var error = await Record.ExceptionAsync(() =>
            queue.EnqueueAsync(QueueRoute, "job"u8.ToArray(), TwoHours).WaitAsync(Deadline));

        // Assert
        Assert.IsType<NotSupportedException>(error);
        Assert.Equal(0, sent.Count(MessageTypes.QueueEnqueue));
    }

    [Fact]
    public async Task ShouldReadOneBatchGivenGetBatchStartedBeforeHelloWhenBrokerSupportsIt()
    {
        // Arrange
        await using var transport = new TestQueuedTransport { AutoHello = false };
        var sent = new SentFrameReader(transport);
        await using var connection = new FitzConnection(new ClientConfig(transport.Url), () => transport);
        await using var kv = new KvClient(connection);
        var connecting = connection.ConnectAsync();
        await sent.NextAsync(MessageTypes.Connect);

        // Act
        var reading = kv.GetBatchAsync([new KvGetBatchRequest("kv://prod/app/data", "key"u8.ToArray())]);
        transport.QueueResponse(MessageTypes.KvGetBatch, [0, 0, 0, 0, 1, 0, 0, 0, 0, 0]);
        transport.QueueIncomingFrame(ConnectionNegotiationTests.HelloFrame(GetBatchCapability));
        await connecting.WaitAsync(Deadline);
        var results = await reading.WaitAsync(Deadline);

        // Assert
        Assert.Single(results);
        Assert.Equal(1, sent.Count(MessageTypes.KvGetBatch));
        Assert.Equal(0, sent.Count(MessageTypes.KvBegin));
    }

    static void AssertTtl(Frame enqueue)
    {
        Assert.Equal(ExtensionCodec.PresentFlag, enqueue.Flags);
        Assert.Equal(2u, BinaryPrimitives.ReadUInt32BigEndian(enqueue.Payload.Span[^4..]));
    }

    static byte[] HelloWithoutCapabilities()
    {
        var core = new byte[22];
        BinaryPrimitives.WriteUInt16BigEndian(core, 3);
        BinaryPrimitives.WriteUInt32BigEndian(core.AsSpan(6), 1024 * 1024);
        BinaryPrimitives.WriteUInt32BigEndian(core.AsSpan(10), 64);
        BinaryPrimitives.WriteUInt64BigEndian(core.AsSpan(14), 1);
        return FrameCodec.Encode(MessageTypes.Hello, ExtensionCodec.Encode(core, 1, [0, 0]), ExtensionCodec.PresentFlag);
    }
}
