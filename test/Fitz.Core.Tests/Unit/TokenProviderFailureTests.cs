namespace Cntryl.Fitz.Core.Tests.Unit;

/// <summary>Only the broker can reject a token. A provider that fails has not produced one yet.</summary>
public sealed class TokenProviderFailureTests
{
    static readonly TimeSpan Deadline = TimeSpan.FromSeconds(10);

    public static TheoryData<Exception> ProviderErrors =>
    [
        new AuthenticationException("The identity service is down."),
        // As from another client the provider uses.
        new ProtocolException("Wire version mismatch (50)", 50),
    ];

    [Theory]
    [MemberData(nameof(ProviderErrors))]
    public async Task ShouldReconnectGivenProviderFailsOnceWhenConnectionIsLost(Exception providerError)
    {
        // Arrange
        var lifecycle = new LifecycleProbe();
        await using var first = new TestQueuedTransport();
        await using var second = new TestQueuedTransport();
        await using var third = new TestQueuedTransport();
        var transports = new Queue<TestQueuedTransport>([first, second, third]);
        var tokens = 0;
        await using var client = new FitzClient(new ClientConfig(first.Url)
        {
            TransportFactory = _ => transports.Dequeue(),
            TokenProvider = _ => Interlocked.Increment(ref tokens) == 2
                ? ValueTask.FromException<string>(providerError)
                : ValueTask.FromResult("token"),
            Reconnect = new ReconnectOptions(Backoff: TimeSpan.Zero, MaxBackoff: TimeSpan.Zero),
            Observability = lifecycle.Observability,
        });
        await client.ConnectAsync();
        var failed = lifecycle.WaitForAsync("reconnect_failed");
        var recovered = lifecycle.WaitForAsync("reconnect_succeeded");

        // Act
        first.QueueClosed();
        await failed;
        await recovered;

        // Assert
        Assert.True(client.IsConnected);
        Assert.Equal(3, tokens);
    }

    [Fact]
    public async Task ShouldConnectAgainGivenProviderThrewAuthenticationExceptionWhenConnecting()
    {
        // Arrange
        var failure = new AuthenticationException("The identity service is down.");
        var tokens = 0;
        await using var client = new FitzClient(new ClientConfig(new Uri("ws://queued/ws"))
        {
            TransportFactory = _ => new TestQueuedTransport(),
            TokenProvider = _ => Interlocked.Increment(ref tokens) == 1
                ? ValueTask.FromException<string>(failure)
                : ValueTask.FromResult("token"),
        });
        var error = await Record.ExceptionAsync(() => client.ConnectAsync().WaitAsync(Deadline));

        // Act
        await client.ConnectAsync().WaitAsync(Deadline);

        // Assert
        Assert.Same(failure, error);
        Assert.True(client.IsConnected);
    }
}
