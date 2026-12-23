using System.Net.Sockets;
using System.Net.WebSockets;
using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Protocol;
using Fitz.WorkloadIdentity;

namespace Cntryl.Fitz.Core.Tests.Unit;

/// <summary>Callers and metrics must see which failures are temporary and which requests never left.</summary>
public sealed class TransportFailureClassificationTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void ShouldAllowRetryGivenBrokenSocketWhenErrorIsClassified(bool webSocket)
    {
        // Arrange
        var error = BrokenSocket(webSocket);

        // Act
        var retryable = Retryability.IsRetryable(error);

        // Assert
        Assert.True(retryable);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ShouldReportTransportErrorGivenBrokenSocketWhenOneWaySendFails(bool webSocket)
    {
        // Arrange
        var meter = new MeterRecorder();
        await using var transport = new HeldSendTransport(MessageTypes.NoticePublish) { Write = HeldSendTransport.Signal() };
        transport.Write.SetException(BrokenSocket(webSocket));
        await using var connection = new FitzConnection(
            new ClientConfig(transport.Url)
            {
                Reconnect = new ReconnectOptions(Enabled: false),
                Observability = new FitzObservabilityOptions(Meter: meter),
            },
            () => transport);
        await connection.ConnectAsync();

        // Act
        var error = await Record.ExceptionAsync(
            () => connection.SendAsync(MessageTypes.NoticePublish, ReadOnlyMemory<byte>.Empty).AsTask());

        // Assert
        Assert.NotNull(error);
        Assert.Equal("transport_error", Assert.Single(meter.Attribute("fitz.request.count", "outcome")));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ShouldReportUnsentGivenPayloadOverFrameLimitWhenSending(bool oneWay)
    {
        // Arrange
        var payload = new byte[1024 * 1024];
        await using var transport = new TestQueuedTransport();
        await using var connection = new FitzConnection(new ClientConfig(transport.Url), () => transport);
        await connection.ConnectAsync();

        // Act
        var error = await Record.ExceptionAsync(() => oneWay
            ? connection.SendAsync(MessageTypes.NoticePublish, payload).AsTask()
            : connection.RequestAsync(MessageTypes.KvPut, payload).AsTask());

        // Assert
        Assert.IsType<ProtocolException>(error);
        Assert.True(FitzRequestOutcome.WasNotSent(error));
        Assert.Equal(ConnectionState.Authenticated, connection.State);
    }

    [Fact]
    public async Task ShouldExitWithOneGivenConnectTimeoutWhenWorkloadExampleRuns()
    {
        // Arrange
        await using var transport = new UnreachableTransport();
        var config = new ClientConfig(transport.Url) { TransportFactory = _ => transport };

        // Act
        var exitCode = await WorkloadClient.RunAsync(config);

        // Assert
        Assert.Equal(1, exitCode);
    }

    static Exception BrokenSocket(bool webSocket) => webSocket
        ? new WebSocketException("The remote party closed the WebSocket connection.")
        : new SocketException((int)SocketError.ConnectionRefused);

    sealed class UnreachableTransport : TestQueuedTransport
    {
        public override Task ConnectAsync(CancellationToken ct = default) =>
            Task.FromException(new TimeoutException("The connect timed out."));
    }
}
