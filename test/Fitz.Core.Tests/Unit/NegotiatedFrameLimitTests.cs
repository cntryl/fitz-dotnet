using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class NegotiatedFrameLimitTests
{
    [Theory]
    [InlineData(4u * 1024 * 1024)]
    [InlineData(uint.MaxValue)]
    public async Task ShouldApplyClientLimitGivenLargerBrokerLimitWhenConnected(uint brokerLimit)
    {
        // Arrange
        const int clientLimit = 1024;
        await using var transport = new TestQueuedTransport { AutoHello = false };
        transport.QueueIncomingFrame(HandshakeFrames.Hello(brokerLimit));
        await using var connection = new FitzConnection(Config(clientLimit), () => transport);

        // Act
        var connectFailure = await Record.ExceptionAsync(() => connection.ConnectAsync());
        var largest = await SendFrameAsync(connection, clientLimit);
        var tooLarge = await SendFrameAsync(connection, clientLimit + 1);

        // Assert
        Assert.Null(connectFailure);
        Assert.Null(largest);
        Assert.IsType<ProtocolException>(tooLarge);
        Assert.Equal(ConnectionState.Authenticated, connection.State);
    }

    [Fact]
    public async Task ShouldApplyBrokerLimitGivenSmallerBrokerLimitWhenConnected()
    {
        // Arrange
        const int brokerLimit = 512;
        await using var transport = new TestQueuedTransport { AutoHello = false };
        transport.QueueIncomingFrame(HandshakeFrames.Hello(brokerLimit));
        await using var connection = new FitzConnection(Config(clientLimit: 1024), () => transport);

        // Act
        await connection.ConnectAsync();
        var largest = await SendFrameAsync(connection, brokerLimit);
        var tooLarge = await SendFrameAsync(connection, brokerLimit + 1);

        // Assert
        Assert.Null(largest);
        Assert.IsType<ProtocolException>(tooLarge);
        Assert.Equal(ConnectionState.Authenticated, connection.State);
    }

    [Fact]
    public async Task ShouldRejectBeforeAllocatingGivenLargeFrameAboveNegotiatedLimitWhenSending()
    {
        // Arrange
        const int brokerLimit = 512;
        var payload = new byte[256 * 1024];
        await using var transport = new TestQueuedTransport { AutoHello = false };
        transport.QueueIncomingFrame(HandshakeFrames.Hello(brokerLimit));
        await using var connection = new FitzConnection(Config(FrameCodec.MaxTransportFrameSize), () => transport);
        await connection.ConnectAsync();

        // Act
        var before = GC.GetAllocatedBytesForCurrentThread();
        var send = connection.SendAsync(MessageTypes.NoticePublish, payload);
        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;

        // Assert
        Assert.True(send.IsCompleted, "Frame validation should complete before awaiting a transport write.");
        var error = await Assert.ThrowsAsync<ProtocolException>(() => send.AsTask());
        Assert.True(FitzRequestOutcome.WasNotSent(error));
        Assert.True(allocated < payload.Length, $"Encoding the rejected frame allocated {allocated} bytes.");
    }

    static ClientConfig Config(int clientLimit) => new(new Uri("ws://queued/ws"))
    {
        MaxFrameSize = clientLimit,
        Timeout = TimeSpan.FromSeconds(5),
        Reconnect = new ReconnectOptions(Enabled: false),
    };

    static async Task<Exception?> SendFrameAsync(FitzConnection connection, int frameLength) =>
        await Record.ExceptionAsync(() => connection.SendAsync(
            MessageTypes.NoticePublish,
            new byte[frameLength - FrameCodec.MaxHeaderSize]).AsTask());
}
