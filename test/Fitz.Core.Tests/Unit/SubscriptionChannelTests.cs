using Cntryl.Fitz.Runtime;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class SubscriptionChannelTests
{
    [Fact]
    public async Task ShouldReportCloseReasonGivenItemPostedWhenChannelIsClosing()
    {
        // Arrange
        var wrong = 0;

        // Act
        for (var i = 0; i < 20_000; i++)
        {
            using var channel = new SubscriptionChannel<int>(capacity: 8);
            using var start = new Barrier(2);
            var closing = Task.Run(() =>
            {
                start.SignalAndWait();
                channel.Complete(new ConnectionException("closed"));
            });
            start.SignalAndWait();
            channel.PostNotification(1);
            await closing;

            if (await ReadToEndAsync(channel) is not ConnectionException)
                wrong++;
        }

        // Assert
        Assert.Equal(0, wrong);
    }

    [Fact]
    public async Task ShouldReportBackpressureGivenFullBufferWhenPosting()
    {
        // Arrange
        using var channel = new SubscriptionChannel<int>(capacity: 1);
        channel.PostNotification(1);

        // Act
        channel.PostNotification(2);
        channel.Complete();

        // Assert
        Assert.IsType<SubscriptionBackpressureException>(await ReadToEndAsync(channel));
    }

    static async Task<Exception?> ReadToEndAsync(SubscriptionChannel<int> channel)
    {
        try
        {
            while ((await channel.ReadAsync()).HasItem)
            {
            }

            return null;
        }
        catch (FitzException error)
        {
            return error;
        }
    }
}
