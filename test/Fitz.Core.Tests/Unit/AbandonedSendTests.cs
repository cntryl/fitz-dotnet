using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class AbandonedSendTests
{
    static readonly TimeSpan Limit = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task ShouldKeepSessionGivenMoreUnsentCancellationsThanBudgetWhenRequestsWaitToSend()
    {
        // Arrange
        Exception? reset = null;
        using var mux = new Multiplexer(onSessionReset: error => reset = error, maxCorrelationTombstones: 2);
        mux.SetConnected();
        var unrelated = mux.RequestAsync(
            MessageTypes.KvGet, [], (_, _) => Task.CompletedTask,
            Timeout.InfiniteTimeSpan, correlationId: 100);

        // Act
        for (ulong correlation = 1; correlation <= 3; correlation++)
        {
            using var cancellation = new CancellationTokenSource();
            var request = mux.RequestAsync(
                MessageTypes.KvPut, [], (_, ct) => Task.Delay(Timeout.InfiniteTimeSpan, ct),
                Timeout.InfiniteTimeSpan, correlationId: correlation, ct: cancellation.Token);
            await cancellation.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => request);
        }

        // Assert
        Assert.Null(reset);
        mux.DispatchCorrelated(100, new byte[] { 7 });
        Assert.Equal([7], await unrelated.WaitAsync(Limit));
    }

    [Fact]
    public async Task ShouldReturnToCallerGivenStalledWriteWhenRequestIsCanceled()
    {
        // Arrange
        using var mux = new Multiplexer();
        mux.SetConnected();
        using var cancellation = new CancellationTokenSource();
        var write = HeldSendTransport.Signal();
        var request = mux.RequestAsync(
            MessageTypes.KvPut, [], (_, _) => write.Task,
            Timeout.InfiniteTimeSpan, correlationId: 1, ct: cancellation.Token);

        // Act
        await cancellation.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => request.WaitAsync(Limit));
        var lateReply = Record.Exception(() => mux.DispatchCorrelated(1, new byte[] { 0 }));
        write.SetResult();

        // Assert
        Assert.Null(lateReply);
    }

    [Fact]
    public async Task ShouldServeOtherRequestsGivenCancellationDuringStalledWriteWhenWriteCompletes()
    {
        // Arrange
        await using var transport = new HeldSendTransport(MessageTypes.KvPut) { Write = HeldSendTransport.Signal() };
        await using var connection = new FitzConnection(new ClientConfig(transport.Url), () => transport);
        await connection.ConnectAsync();
        using var cancellation = new CancellationTokenSource();
        var canceled = connection.RequestAsync(MessageTypes.KvPut, ReadOnlyMemory<byte>.Empty, cancellation.Token).AsTask();
        await transport.Reached.Task.WaitAsync(Limit);

        // Act
        await cancellation.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => canceled.WaitAsync(Limit));
        transport.Write!.SetResult();
        await transport.Written.Task.WaitAsync(Limit);
        transport.QueueResponse(MessageTypes.KvGet, [7]);
        var reply = await connection.RequestAsync(MessageTypes.KvGet, ReadOnlyMemory<byte>.Empty).AsTask().WaitAsync(Limit);

        // Assert
        Assert.Equal([7], reply.ToArray());
        Assert.Equal(ConnectionState.Authenticated, connection.State);
    }

    [Fact]
    public async Task ShouldEndSessionGivenCanceledRequestWhenItsStartedWriteFails()
    {
        // Arrange
        await using var transport = new HeldSendTransport(MessageTypes.KvPut) { Write = HeldSendTransport.Signal() };
        await using var connection = new FitzConnection(
            new ClientConfig(transport.Url) { Reconnect = new ReconnectOptions(Enabled: false) },
            () => transport);
        await connection.ConnectAsync();
        var lost = HeldSendTransport.Signal();
        using var listener = connection.OnDisconnect(() => lost.TrySetResult());
        using var cancellation = new CancellationTokenSource();
        var canceled = connection.RequestAsync(MessageTypes.KvPut, ReadOnlyMemory<byte>.Empty, cancellation.Token).AsTask();
        await transport.Reached.Task.WaitAsync(Limit);
        await cancellation.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => canceled.WaitAsync(Limit));

        // Act
        transport.Write!.SetException(new IOException("The peer reset the connection."));

        // Assert
        await lost.Task.WaitAsync(Limit);
    }

    [Fact]
    public async Task ShouldEndSessionGivenCanceledOneWaySendWhenItsStartedWriteFails()
    {
        // Arrange
        await using var transport = new HeldSendTransport(MessageTypes.NoticePublish) { Write = HeldSendTransport.Signal() };
        await using var connection = new FitzConnection(
            new ClientConfig(transport.Url) { Reconnect = new ReconnectOptions(Enabled: false) },
            () => transport);
        await connection.ConnectAsync();
        var lost = HeldSendTransport.Signal();
        using var listener = connection.OnDisconnect(() => lost.TrySetResult());
        using var cancellation = new CancellationTokenSource();
        var canceled = connection.SendAsync(MessageTypes.NoticePublish, ReadOnlyMemory<byte>.Empty, cancellation.Token).AsTask();
        await transport.Reached.Task.WaitAsync(Limit);
        await cancellation.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => canceled.WaitAsync(Limit));

        // Act
        transport.Write!.SetException(new IOException("The peer reset the connection."));

        // Assert
        await lost.Task.WaitAsync(Limit);
    }
}
