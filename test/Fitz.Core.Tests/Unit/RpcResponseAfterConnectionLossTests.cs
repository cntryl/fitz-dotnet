using System.Text;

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
}
