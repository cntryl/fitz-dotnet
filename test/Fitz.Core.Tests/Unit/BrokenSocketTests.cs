using System.Net.Sockets;
using System.Net.WebSockets;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

/// <summary>A socket that breaks during a send is a connection failure, whatever the socket throws.</summary>
public sealed class BrokenSocketTests
{
    static readonly TimeSpan Deadline = TimeSpan.FromSeconds(10);

    public static TheoryData<Exception> SocketErrors =>
    [
        new IOException("Broken pipe"),
        new SocketException((int)SocketError.ConnectionReset),
        new WebSocketException(WebSocketError.ConnectionClosedPrematurely),
        new TimeoutException("The write timed out."),
        new ObjectDisposedException("socket"),
    ];

    [Theory]
    [MemberData(nameof(SocketErrors))]
    public async Task ShouldThrowConnectionExceptionGivenBrokenSocketWhenCallingRpc(Exception broken)
    {
        // Arrange
        await using var transport = new BreakingTransport(broken);
        await using var client = new FitzClient(Config(transport));
        await client.ConnectAsync();

        // Act
        var error = await Record.ExceptionAsync(() => CallAsync(client).WaitAsync(Deadline));

        // Assert
        var failure = Assert.IsType<ConnectionException>(error);
        Assert.Same(broken, failure.InnerException);
        Assert.False(FitzRequestOutcome.WasNotSent(failure));
    }

    [Theory]
    [MemberData(nameof(SocketErrors))]
    public async Task ShouldThrowConnectionExceptionGivenBrokenSocketWhenPublishingOneWay(Exception broken)
    {
        // Arrange
        await using var transport = new BreakingTransport(broken);
        await using var client = new FitzClient(Config(transport));
        await client.ConnectAsync();

        // Act
        var error = await Record.ExceptionAsync(
            () => client.Notice.PublishAsync("notice://prod/app/news", "news"u8.ToArray()).WaitAsync(Deadline));

        // Assert
        var failure = Assert.IsType<ConnectionException>(error);
        Assert.Same(broken, failure.InnerException);
    }

    static async Task CallAsync(FitzClient client)
    {
        await foreach (var _ in client.Rpc.CallStreamingAsync("rpc://prod/app/work", "work"u8.ToArray()))
        {
        }
    }

    static ClientConfig Config(ITransport transport) =>
        new(transport.Url) { TransportFactory = _ => transport, Reconnect = new ReconnectOptions(false) };

    // Accepts the handshake, then fails every other write.
    sealed class BreakingTransport(Exception error) : ITransport
    {
        readonly TestQueuedTransport _inner = new();

        public Uri Url => _inner.Url;

        public Task ConnectAsync(CancellationToken ct = default) => _inner.ConnectAsync(ct);

        public Task SendAsync(ReadOnlyMemory<byte> data, CancellationToken ct = default) =>
            FrameCodec.DecodeStrict(data.ToArray()).MessageType == MessageTypes.Connect
                ? _inner.SendAsync(data, ct)
                : Task.FromException(error);

        public ValueTask<PooledFrame> ReceiveAsync(CancellationToken ct = default) => _inner.ReceiveAsync(ct);

        public Task CloseAsync(CancellationToken ct = default) => _inner.CloseAsync(ct);

        public ValueTask DisposeAsync() => _inner.DisposeAsync();
    }
}
