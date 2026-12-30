using System.Text;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class RpcResponseAfterConnectionLossTests
{
    [Fact]
    public async Task ShouldYieldEveryFrameGivenFinalFrameReceivedWhenConnectionClosesBeforeFirstRead()
    {
        // Arrange
        using var harness = new RpcCallHarness();
        harness.OnRequest = () =>
        {
            harness.Respond(0, "one"u8);
            harness.Respond(1, "two"u8, isEnd: true);
            return harness.CloseConnectionAsync();
        };
        var call = harness.Call();
        var bodies = new List<string>();

        // Act
        await foreach (var frame in call)
            bodies.Add(Encoding.UTF8.GetString(frame.Body.Span));

        // Assert
        Assert.Equal(["one", "two"], bodies);
        Assert.Equal(RpcCancellationOutcome.NotRequested, await call.Cancellation);
    }

    [Fact]
    public async Task ShouldYieldRemainingFramesGivenFinalFrameReceivedWhenConnectionClosesWhileReading()
    {
        // Arrange
        using var harness = new RpcCallHarness();
        harness.OnRequest = () =>
        {
            harness.Respond(0, "one"u8);
            harness.Respond(1, "two"u8, isEnd: true);
            return Task.CompletedTask;
        };
        await using var frames = harness.Call().GetAsyncEnumerator();
        Assert.True(await frames.MoveNextAsync());

        // Act
        await harness.CloseConnectionAsync();
        var hasSecond = await frames.MoveNextAsync();
        var second = Encoding.UTF8.GetString(frames.Current.Body.Span);
        var hasThird = await frames.MoveNextAsync();

        // Assert
        Assert.True(hasSecond);
        Assert.Equal("two", second);
        Assert.False(hasThird);
    }

    [Fact]
    public async Task ShouldThrowGivenMissingFinalFrameWhenConnectionCloses()
    {
        // Arrange
        using var harness = new RpcCallHarness();
        harness.OnRequest = () =>
        {
            harness.Respond(0, "one"u8);
            return harness.CloseConnectionAsync();
        };
        var call = harness.Call();
        var received = 0;

        // Act
        var error = await Record.ExceptionAsync(async () =>
        {
            await foreach (var _ in call)
                received++;
        });

        // Assert
        Assert.IsType<ConnectionException>(error);
        Assert.Equal(1, received);
        Assert.Equal(RpcCancellationOutcome.ConnectionClosed, await call.Cancellation);
    }

    [Fact]
    public async Task ShouldCompleteEveryCallGivenFinalFrameReceivedWhenBrokerClosesRightAfterIt()
    {
        // Arrange
        var failures = new List<string>();

        // Act
        for (var i = 0; i < 200; i++)
        {
            await using var transport = new TestQueuedTransport();
            transport.AfterSend = _ => AnswerThenClose(transport);
            await using var client = new FitzClient(new ClientConfig(transport.Url)
            {
                TransportFactory = _ => transport,
                Reconnect = new ReconnectOptions(false),
            });
            await client.ConnectAsync();
            var (frames, error) = await ReadAsync(client.Rpc.CallStreamingAsync("rpc://prod/app/work", "work"u8.ToArray()));

            if (frames != 1 || error is not null)
                failures.Add($"{frames} frames, {error?.GetType().Name}: {error?.Message}");
        }

        // Assert
        Assert.Empty(failures);
    }

    [Fact]
    public async Task ShouldEndNormallyGivenFinalFrameYieldedWhenConnectionClosesAtTheSameTime()
    {
        // Arrange
        var failures = new List<string>();

        // Act
        for (var i = 0; i < 2_000; i++)
        {
            using var harness = new RpcCallHarness();
            using var start = new Barrier(2);
            var racing = Task.CompletedTask;
            harness.OnRequest = () =>
            {
                racing = Task.WhenAll(
                    Task.Run(() =>
                    {
                        start.SignalAndWait();
                        harness.Respond(0, "done"u8, isEnd: true);
                    }),
                    Task.Run(() =>
                    {
                        start.SignalAndWait();
                        return harness.CloseConnectionAsync();
                    }));
                return Task.CompletedTask;
            };
            var (frames, error) = await ReadAsync(harness.Call());
            await racing;

            if ((frames == 1) != (error is null) || error is not (null or ConnectionException))
                failures.Add($"{frames} frames, {error?.GetType().Name}: {error?.Message}");
        }

        // Assert
        Assert.Empty(failures);
    }

    [Fact]
    public async Task ShouldSettleCancellationGivenPausedConsumerWhenConnectionCloses()
    {
        // Arrange
        using var harness = new RpcCallHarness();
        harness.OnRequest = () =>
        {
            harness.Respond(0, "one"u8);
            harness.Respond(1, "two"u8);
            return Task.CompletedTask;
        };
        var call = harness.Call();
        await using var frames = call.GetAsyncEnumerator();
        Assert.True(await frames.MoveNextAsync());

        // Act
        await harness.CloseConnectionAsync();
        var outcome = await call.Cancellation.WaitAsync(TimeSpan.FromSeconds(5));
        var hasSecond = await frames.MoveNextAsync();
        var second = Encoding.UTF8.GetString(frames.Current.Body.Span);
        var error = await Record.ExceptionAsync(async () => await frames.MoveNextAsync());

        // Assert
        Assert.Equal(RpcCancellationOutcome.ConnectionClosed, outcome);
        Assert.True(hasSecond);
        Assert.Equal("two", second);
        Assert.IsType<ConnectionException>(error);
    }

    static void AnswerThenClose(TestQueuedTransport transport)
    {
        var request = FrameCodec.DecodeStrict(transport.SentFrames[^1]);

        if (request.MessageType != MessageTypes.RpcRequest)
            return;

        using var response = new BinaryBufferWriter();
        response.WriteBytes(request.Payload.Span[..16]);
        response.WriteU64(0);
        response.WriteU8(1);
        response.WriteLengthPrefixed("done"u8);
        transport.QueueIncomingFrame(FrameCodec.Encode(MessageTypes.RpcResponse, response.WrittenSpan));
        transport.QueueClosed();
    }

    static async Task<(int Frames, Exception? Error)> ReadAsync(RpcCall call)
    {
        var frames = 0;

        try
        {
            await foreach (var _ in call)
                frames++;

            return (frames, null);
        }
        catch (FitzException error)
        {
            return (frames, error);
        }
    }
}
