using Cntryl.Fitz.Domains.Rpc;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class RpcResponseBufferTests
{
    const int FrameCount = 1000;

    [Fact]
    public async Task ShouldDeliverEveryFrameGivenLargerBufferWhenCallerFallsBehind()
    {
        // Arrange
        var options = new AsyncHandlerOptions(SubscriptionBufferCapacity: 1024);

        // Act
        var (received, error) = await ReadAfterEveryFrameArrivedAsync(options);

        // Assert
        Assert.Null(error);
        Assert.Equal(FrameCount, received);
    }

    [Fact]
    public async Task ShouldReportBackpressureGivenDefaultBufferWhenCallerFallsBehind()
    {
        // Arrange
        var options = new AsyncHandlerOptions();

        // Act
        var (received, error) = await ReadAfterEveryFrameArrivedAsync(options);

        // Assert
        Assert.IsType<SubscriptionBackpressureException>(error);
        Assert.InRange(received, options.SubscriptionBufferCapacity, options.SubscriptionBufferCapacity + 1);
    }

    // Makes one call and reads its frames only once the client processed the last of them.
    static async Task<(int Received, Exception? Error)> ReadAfterEveryFrameArrivedAsync(AsyncHandlerOptions options)
    {
        await using var transport = new TestQueuedTransport();
        await using var client = new FitzClient(new ClientConfig(transport.Url)
        {
            TransportFactory = _ => transport,
            AsyncHandlers = options,
        });
        await client.ConnectAsync();
        transport.AfterSend = _ => Respond(transport);
        var call = client.Rpc.CallStreamingAsync("rpc://prod/app/work", "work"u8.ToArray());
        await using var frames = call.GetAsyncEnumerator();
        var next = frames.MoveNextAsync().AsTask();
        _ = await call.Cancellation.WaitAsync(RpcWorkerHarness.Patience);
        var received = 0;
        var error = await Record.ExceptionAsync(async () =>
        {
            while (await next)
            {
                received++;
                next = frames.MoveNextAsync().AsTask();
            }
        });
        return (received, error);
    }

    static void Respond(TestQueuedTransport transport)
    {
        var request = FrameCodec.DecodeStrict(transport.SentFrames[^1]);

        if (request.MessageType != MessageTypes.RpcRequest)
            return;

        var correlation = request.Payload[..RpcWire.CorrelationIdLength].ToArray();

        for (var sequence = 0; sequence < FrameCount; sequence++)
        {
            using var writer = new BinaryBufferWriter();
            writer.WriteBytes(correlation);
            writer.WriteU64((ulong)sequence);
            writer.WriteU8(sequence == FrameCount - 1 ? RpcWire.ResponseFlagStreamEnd : (byte)0);
            writer.WriteLengthPrefixed("frame"u8);
            transport.QueueResponse(MessageTypes.RpcResponse, writer.WrittenSpan);
        }
    }
}
