using System.Buffers.Binary;
using System.Diagnostics;
using System.Text;
using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Domains.Queue;
using Cntryl.Fitz.Observability;
using Cntryl.Fitz.Protocol;
using Cntryl.Fitz.Runtime;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class Wire3Tests
{
    public static TheoryData<string, string> Vectors
    {
        get
        {
            var result = new TheoryData<string, string>();

            foreach (var line in File.ReadLines(Path.Combine(AppContext.BaseDirectory, "Fixtures", "wire3_vectors.txt")))
            {
                var parts = line.Split(' ', StringSplitOptions.RemoveEmptyEntries);
                result.Add(parts[0], parts[1]);
            }

            return result;
        }
    }

    [Theory]
    [MemberData(nameof(Vectors))]
    public void ShouldDecodeSharedVectorGivenWire3Frame(string name, string hex)
    {
        // Arrange
        var frame = FrameCodec.DecodeStrict(Convert.FromHexString(hex));
        // Act
        var decoded = ExtensionCodec.Decode(frame);
        // Assert
        Assert.False(decoded.Core.IsEmpty);

        if (name == "hello_wire3_queue_capabilities")
            Assert.Equal(6u, decoded.CapabilityMask);

        if (name == "unknown_extension_type104_corr1_core_hi")
            Assert.Equal("hi"u8.ToArray(), decoded.Core.ToArray());
    }

    [Theory]
    [InlineData("")]
    [InlineData("00000000")]
    [InlineData("00000009")]
    [InlineData("0000000001")]
    [InlineData("00000000000000000000")]
    [InlineData("000000000009ffffffff")]
    public void ShouldRejectMalformedEnvelopeGivenExtensionFlag(string hex)
    {
        // Arrange
        var frame = new Frame(104, 4, 1, Convert.FromHexString(hex));
        // Act
        Action decode = () => { _ = ExtensionCodec.Decode(frame); };
        // Assert
        Assert.Throws<ProtocolException>(decode);
    }

    [Fact]
    public void ShouldRejectDuplicateCapabilitiesGivenHelloSingleton()
    {
        // Arrange
        var frame = new Frame(2, 4, 0, Convert.FromHexString("0000000000010000000200000001000000020000"));
        // Act
        Action decode = () => { _ = ExtensionCodec.Decode(frame); };
        // Assert
        Assert.Throws<ProtocolException>(decode);
    }

    [Fact]
    public async Task ShouldEncodeTtlGivenNegotiatedQueueCapability()
    {
        // Arrange
        await using var transport = new TestQueuedTransport();
        await using var connection = new FitzConnection(new ClientConfig(new Uri("ws://queued/ws")), () => transport);
        await connection.ConnectAsync();
        await using var queue = new QueueClient(connection);
        transport.QueueResponse(MessageTypes.QueueEnqueue, [0, 0, 0, 0, 0, 0, 0, 0, 1]);
        // Act
        var id = await queue.EnqueueAsync("queue://acme/jobs/q", "job"u8.ToArray(), new QueueEnqueueOptions(TimeToLive: TimeSpan.FromHours(2)));
        // Assert
        Assert.Equal(1UL, id);
        var frame = FrameCodec.DecodeStrict(transport.SentFrames[1]);
        Assert.Equal(ExtensionCodec.PresentFlag, frame.Flags);
        Assert.Equal(2u, BinaryPrimitives.ReadUInt32BigEndian(frame.Payload.Span[^4..]));
        Assert.Equal("queue://acme/jobs/q", new BinaryBufferReader(ExtensionCodec.Decode(frame).Core).ReadString());
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-60)]
    [InlineData(90)]
    public async Task ShouldRejectTimeToLiveGivenNonPositiveOrFractionalHoursWhenEnqueueing(int minutes)
    {
        // Arrange
        await using var transport = new TestQueuedTransport();
        await using var connection = new FitzConnection(new ClientConfig(new Uri("ws://queued/ws")), () => transport);
        await connection.ConnectAsync();
        await using var queue = new QueueClient(connection);
        var options = new QueueEnqueueOptions(TimeToLive: TimeSpan.FromMinutes(minutes));

        // Act
        var error = await Record.ExceptionAsync(() => queue.EnqueueAsync("queue://acme/jobs/q", "job"u8.ToArray(), options));

        // Assert
        var argumentError = Assert.IsType<ArgumentOutOfRangeException>(error);
        Assert.Equal("options", argumentError.ParamName);
        Assert.Single(transport.SentFrames);
    }

    [Fact]
    public async Task ShouldCloseReservationGivenSuccessfulNack()
    {
        // Arrange
        ushort sentType = 0;
        ReadOnlyMemory<byte> sentPayload = default;
        var item = new QueueReservedItem("queue://acme/jobs/q", default, 1, 9, (type, payload, _) =>
        {
            sentType = type;
            sentPayload = payload.ToArray();
            return ValueTask.FromResult<ReadOnlyMemory<byte>>(new byte[] { 0 });
        }, context: new HandleContext(TimeProvider.System, SupportsCapability: _ => true));
        await using var reservation = item;
        // Act
        await item.NackAsync(TimeSpan.FromSeconds(60));
        // Assert
        Assert.Equal(MessageTypes.QueueNack, sentType);
        Assert.Equal(60UL, BinaryPrimitives.ReadUInt64BigEndian(sentPayload.Span[^8..]));
        await Assert.ThrowsAsync<QueueException>(() => item.CompleteAsync());
    }

    [Fact]
    public async Task ShouldRejectNackGivenCapabilityNotNegotiated()
    {
        // Arrange
        var sent = false;
        await using var item = new QueueReservedItem("queue://acme/jobs/q", default, 1, 9, (_, _, _) =>
        {
            sent = true;
            return ValueTask.FromResult<ReadOnlyMemory<byte>>(new byte[] { 0 });
        });
        // Act
        var error = await Record.ExceptionAsync(() => item.NackAsync());
        // Assert
        Assert.IsType<NotSupportedException>(error);
        Assert.False(sent);
    }

    [Fact]
    public async Task ShouldRejectOversizedRequestGivenWire3NegotiatedLimit()
    {
        // Arrange
        await using var transport = new TestQueuedTransport { AutoHello = false };
        var hello = ExtensionCodec.Decode(FrameCodec.DecodeStrict(ConnectionNegotiationTests.HelloFrame())).Core.ToArray();
        BinaryPrimitives.WriteUInt32BigEndian(hello.AsSpan(6), 128);
        transport.QueueIncomingFrame(FrameCodec.Encode(2, ExtensionCodec.Encode(hello, 1, ExtensionCodec.ClientCapabilities), 4));
        await using var connection = new FitzConnection(new ClientConfig(new Uri("ws://queued/ws")) { Timeout = TimeSpan.FromMilliseconds(100) }, () => transport);
        await connection.ConnectAsync();
        // Act
        var error = await Record.ExceptionAsync(() => connection.RequestAsync(MessageTypes.KvPut, new byte[128]).AsTask());
        // Assert
        Assert.IsType<ProtocolException>(error);
        Assert.Single(transport.SentFrames);
    }

    [Theory]
    [InlineData(0U)]
    [InlineData(6U)]
    [InlineData(7U)]
    [InlineData(33U)]
    public async Task ShouldExposeCapabilityIdsGivenNegotiatedSession(uint advertised)
    {
        // Arrange
        await using var transport = new TestQueuedTransport { AutoHello = false };
        transport.QueueIncomingFrame(ConnectionNegotiationTests.HelloFrame(advertised));
        await using var client = new FitzClient(new ClientConfig(transport.Url) { TransportFactory = _ => transport });
        // Act
        await client.ConnectAsync();
        // Assert
        uint[] expected = advertised == 7 ? [1, 2, 7] : [1, 2];
        Assert.Equal(expected, ((IFitzClient)client).CapabilityIds);
    }

    [Fact]
    public async Task ShouldClearCapabilityIdsGivenSessionWhenClosed()
    {
        // Arrange
        await using var transport = new TestQueuedTransport();
        await using var client = new FitzClient(new ClientConfig(new Uri("ws://queued/ws")) { TransportFactory = _ => transport });
        await client.ConnectAsync();
        // Act
        await client.CloseAsync();
        // Assert
        Assert.Empty(((IFitzClient)client).CapabilityIds);
    }

    [Fact]
    public async Task ShouldCloseSessionGivenRepeatedHello()
    {
        // Arrange
        await using var transport = new TestQueuedTransport();
        var disconnected = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var config = new ClientConfig(new Uri("ws://queued/ws"))
        {
            Reconnect = new ReconnectOptions(Enabled: false),
            Observability = new FitzObservabilityOptions(OnLifecycleEvent: evt =>
            {
                if (evt.Event == "connection_lost")
                    disconnected.TrySetResult(true);
            }),
        };
        await using var connection = new FitzConnection(config, () => transport);
        await connection.ConnectAsync();
        // Act
        transport.QueueIncomingFrame(ConnectionNegotiationTests.HelloFrame());
        await disconnected.Task.WaitAsync(TimeSpan.FromSeconds(2));
        // Assert
        Assert.NotEqual(ConnectionState.Authenticated, connection.State);
    }

    [Fact]
    public void ShouldRejectEveryTruncatedPrefixGivenWire3Hello()
    {
        // Arrange
        var line = File.ReadLines(Path.Combine(AppContext.BaseDirectory, "Fixtures", "wire3_vectors.txt"))
            .Single(line => line.StartsWith("hello_wire3_queue_capabilities ", StringComparison.Ordinal));
        var frame = FrameCodec.DecodeStrict(Convert.FromHexString(line.Split(' ')[1]));
        // Act
        for (var size = 0; size < frame.Payload.Length; size++)
        {
            var prefix = frame with { Payload = frame.Payload[..size] };
            // Assert
            Assert.Throws<ProtocolException>(() => ExtensionCodec.Decode(prefix));
        }
    }

    [Fact]
    public void ShouldSkipRepeatedUnknownFieldsGivenAnyFieldOrder()
    {
        // Arrange
        var frame = new Frame(104, 4, 0, Convert.FromHexString("000000026869100100000000100000000000100000000000"));
        // Act
        var decoded = ExtensionCodec.Decode(frame);
        // Assert
        Assert.Equal("hi"u8.ToArray(), decoded.Core.ToArray());
    }

    [Theory]
    [InlineData("kv_begin_wire3_trace_context_corr1", false)]
    [InlineData("enqueue_wire3_ttl2h_trace_context_corr1", true)]
    public void ShouldMatchBrokerVectorGivenTraceContextWhenRequestIsEncoded(string name, bool hasOtherExtension)
    {
        // Arrange
        const int traceFieldSize = 6 + 4 + 55 + 4;
        using var activity = new Activity("vector");
        activity.SetIdFormat(ActivityIdFormat.W3C).ActivityTraceFlags = ActivityTraceFlags.Recorded;
        activity.Start();
        var vector = Vector(name);
        var frame = FrameCodec.DecodeStrict(vector);
        var untraced = frame.Payload[..^traceFieldSize];
        // An activity cannot be given a span ID, so its own traceparent stands in for the vector's.
        var expected = vector.ToArray();
        Encoding.ASCII.GetBytes(activity.Id!).CopyTo(expected, expected.Length - 4 - 55);
        // Act
        var encoded = TraceContextWire.TryEncodeFrame(
            frame.MessageType,
            hasOtherExtension ? untraced.Span : untraced.Span[4..],
            hasOtherExtension ? ExtensionCodec.PresentFlag : (byte)0,
            frame.CorrelationId,
            activity,
            int.MaxValue);
        // Assert
        Assert.Equal(Convert.ToHexString(expected), Convert.ToHexString(encoded!));
    }

    [Fact]
    public void ShouldReadPublisherContextGivenBrokerNoticeVector()
    {
        // Arrange
        var frame = FrameCodec.DecodeStrict(Vector("notice_notify_wire3_trace_context_sub7"));
        // Act
        var context = TraceContextWire.Decode(ExtensionCodec.Decode(frame).TraceContext.Span);
        // Assert
        Assert.Equal("4bf92f3577b34da6a3ce929d0e0e4736", context.TraceId.ToHexString());
        Assert.Equal("00f067aa0ba902b7", context.SpanId.ToHexString());
        Assert.Equal(ActivityTraceFlags.Recorded, context.TraceFlags);
        Assert.True(context.IsRemote);
    }

    static byte[] Vector(string name) => Convert.FromHexString(
        File.ReadLines(Path.Combine(AppContext.BaseDirectory, "Fixtures", "wire3_vectors.txt"))
            .Single(line => line.StartsWith(name + " ", StringComparison.Ordinal))
            .Split(' ')[1]);
}
