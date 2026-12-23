using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class RequestWriteAttemptTests
{
    static readonly TimeSpan Limit = TimeSpan.FromSeconds(5);

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ShouldReportWriteAttemptGivenRequestWaitingToSendWhenItsWriteStarts(bool canceled)
    {
        // Arrange
        await using var transport = new HeldSendTransport(MessageTypes.NoticeUnsubscribeAll) { Turn = HeldSendTransport.Signal() };
        await using var connection = new FitzConnection(new ClientConfig(transport.Url), () => transport);
        await connection.ConnectAsync();
        using var cancellation = new CancellationTokenSource();
        var attempts = 0;
        transport.QueueResponse(MessageTypes.NoticeUnsubscribeAll, [0]);
        var request = connection.RequestOnSessionAsync(
            MessageTypes.NoticeUnsubscribeAll, ReadOnlyMemory<byte>.Empty, connection.ConnectionClosedToken, cancellation.Token,
            onWriteAttempt: () => Interlocked.Increment(ref attempts)).AsTask();
        await transport.Reached.Task.WaitAsync(Limit);
        var attemptsWhileWaiting = Volatile.Read(ref attempts);

        // Act
        if (canceled)
            await cancellation.CancelAsync();
        else
            transport.Turn!.SetResult();

        var error = await Record.ExceptionAsync(() => request.WaitAsync(Limit));

        // Assert
        Assert.Equal(0, attemptsWhileWaiting);
        Assert.Equal(canceled ? 0 : 1, Volatile.Read(ref attempts));
        Assert.Equal(canceled, error is OperationCanceledException);
    }
}
