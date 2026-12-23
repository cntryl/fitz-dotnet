using Cntryl.Fitz.Connection;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class ConnectHandshakeFailureTests
{
    static readonly Uri Url = new("ws://queued/ws");

    [Fact]
    public async Task ShouldConnectAgainGivenCloseBeforeHelloWhenFirstConnectFails()
    {
        // Arrange
        await using var closing = new TestQueuedTransport { AutoHello = false };
        closing.QueueClosed();
        await using var healthy = new TestQueuedTransport();
        var attempts = 0;
        await using var connection = new FitzConnection(
            new ClientConfig(Url),
            () => Interlocked.Increment(ref attempts) == 1 ? closing : healthy);

        // Act
        var failure = await Record.ExceptionAsync(() => connection.ConnectAsync());
        var retryFailure = await Record.ExceptionAsync(() => connection.ConnectAsync());

        // Assert
        Assert.IsType<ConnectionException>(failure);
        Assert.Null(retryFailure);
        Assert.Equal(ConnectionState.Authenticated, connection.State);
    }

    [Fact]
    public async Task ShouldConnectGivenFirstTransportClosesBeforeHelloWhenWaitingForReady()
    {
        // Arrange
        await using var closing = new TestQueuedTransport { AutoHello = false };
        closing.QueueClosed();
        await using var healthy = new TestQueuedTransport();
        var attempts = 0;
        await using var client = new FitzClient(new ClientConfig(Url)
        {
            TransportFactory = _ => Interlocked.Increment(ref attempts) == 1 ? closing : healthy,
        });

        // Act
        var failure = await Record.ExceptionAsync(() => client.ConnectWhenReadyAsync(new ConnectWhenReadyOptions(
            Timeout: TimeSpan.FromSeconds(10),
            Backoff: TimeSpan.FromMilliseconds(1),
            MaxBackoff: TimeSpan.FromMilliseconds(1))));

        // Assert
        Assert.Null(failure);
        Assert.True(client.IsConnected);
        Assert.Equal(2, attempts);
    }

    [Fact]
    public async Task ShouldReportConnectionFailureGivenPeerClosedWhenConnectWriteFails()
    {
        // Arrange
        var closed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var transport = new HoldableTransport
        {
            OnSend = async () =>
            {
                await closed.Task;
                throw new IOException("write failed");
            },
            OnClose = () =>
            {
                closed.TrySetResult();
                return Task.CompletedTask;
            },
        };
        transport.Inner.QueueClosed();
        await using var connection = new FitzConnection(new ClientConfig(Url), () => transport);

        // Act
        var failure = await Record.ExceptionAsync(() => connection.ConnectAsync());

        // Assert
        Assert.IsType<ConnectionException>(failure);
        Assert.Equal(ConnectionState.Disconnected, connection.State);
    }

    [Fact]
    public async Task ShouldFetchTokenBeforeDialingGivenTokenProviderWhenConnecting()
    {
        // Arrange
        var steps = new List<string>();
        await using var transport = new HoldableTransport
        {
            OnConnect = () =>
            {
                steps.Add("dial");
                return Task.CompletedTask;
            },
        };
        await using var connection = new FitzConnection(
            new ClientConfig(Url)
            {
                TokenProvider = _ =>
                {
                    steps.Add("token");
                    return ValueTask.FromResult("jwt");
                },
            },
            () => transport);

        // Act
        await connection.ConnectAsync();

        // Assert
        Assert.Equal(["token", "dial"], steps);
    }

    [Fact]
    public async Task ShouldSurfaceProviderFailureWithoutDialingGivenTokenProviderThrowsWhenConnecting()
    {
        // Arrange
        var providerFailure = new InvalidOperationException("token endpoint unavailable");
        var dials = 0;
        await using var transport = new HoldableTransport
        {
            OnConnect = () =>
            {
                dials++;
                return Task.CompletedTask;
            },
        };
        await using var connection = new FitzConnection(
            new ClientConfig(Url) { TokenProvider = _ => ValueTask.FromException<string>(providerFailure) },
            () => transport);

        // Act
        var failure = await Record.ExceptionAsync(() => connection.ConnectAsync());

        // Assert
        Assert.Same(providerFailure, failure);
        Assert.Equal(ConnectionState.Disconnected, connection.State);
        Assert.Equal(0, dials);
    }
}
