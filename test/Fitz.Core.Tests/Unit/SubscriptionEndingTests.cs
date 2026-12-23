using System.Text;
using System.Threading.Channels;
using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Protocol;
using Cntryl.Fitz.Runtime;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class SubscriptionEndingTests
{
    static readonly TimeSpan Deadline = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task ShouldCompleteGivenThrowingCancellationCallbackWhenDisposed()
    {
        // Arrange
        using var registration = new SubscriptionRegistration<int>(Channel.CreateUnbounded<int>());
        await using var callback = registration.CancellationToken.Register(
            static () => throw new InvalidOperationException("callback failed"));

        // Act
        var error = Record.Exception(registration.Dispose);

        // Assert
        Assert.Null(error);
        await registration.Completion.WaitAsync(Deadline);
        Assert.True(registration.Channel.Reader.Completion.IsCompletedSuccessfully);
    }

    [Fact]
    public async Task ShouldFaultAndCleanUpGivenThrowingCancellationCallbackWhenDeliveryFails()
    {
        // Arrange
        var cleanups = 0;
        using var registration = new SubscriptionRegistration<int>(Channel.CreateUnbounded<int>(), overflowCleanup: _ =>
        {
            cleanups++;
            return ValueTask.CompletedTask;
        });
        await using var callback = registration.CancellationToken.Register(
            static () => throw new InvalidOperationException("callback failed"));

        // Act
        await registration.FailAsync(new FitzException("delivery failed"));

        // Assert
        var error = await Assert.ThrowsAsync<FitzException>(() => registration.Completion.WaitAsync(Deadline));
        Assert.Equal("delivery failed", error.Message);
        Assert.Equal(1, cleanups);
    }

    [Fact]
    public void ShouldCancelHandlersGivenPumpReleasedSourceFirstWhenDisposed()
    {
        // Arrange
        var channel = new CompletionSignalingChannel();
        using var registration = new SubscriptionRegistration<int>(channel);
        channel.Completing = registration.DisposeCancellationSource;
        var token = registration.CancellationToken;
        var canceled = false;
        using var callback = token.Register(() => canceled = true);

        // Act
        registration.Dispose();

        // Assert
        Assert.True(token.IsCancellationRequested);
        Assert.True(canceled);
    }

    [Fact]
    public async Task ShouldEndWithoutErrorGivenQueuedNotificationWhenConnectionCloses()
    {
        // Arrange
        const ushort notificationType = 609;
        const string pattern = "stream://r/a/x";
        await using var transport = new TestQueuedTransport();
        await using var connection = new FitzConnection(new ClientConfig(transport.Url)
        {
            AsyncHandlers = new AsyncHandlerOptions(MaxConcurrency: 1),
        }, () => transport);
        await using var table = new SubscriptionTable<string>(
            this,
            "stream",
            notificationType,
            registerNotificationHandler: null,
            (handler, onRejected) => connection.TryDispatchAsyncHandler("stream", handler, onRejected),
            bufferCapacity: 8,
            (_, _, _) => Task.FromResult(1UL),
            (_, _, _, _) => Task.CompletedTask,
            static payload => new DecodedNotification<string>(1, pattern, Encoding.UTF8.GetString(payload.Span))
        );
        using var binding = table.AttachTo(connection);
        await connection.ConnectAsync();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var queued = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var running = await table.SubscribeAsync(pattern, async (_, _) =>
        {
            started.TrySetResult();
            await release.Task;
        }, preDispatch: null, CancellationToken.None);
        transport.QueueIncomingFrame(FrameCodec.Encode(notificationType, "first"u8));
        await started.Task.WaitAsync(Deadline);

        // Handles receive in the order they subscribed, so this hook runs after the message
        // is queued for the handle above.
        var waiting = await table.SubscribeAsync(
            pattern,
            static (_, _) => ValueTask.CompletedTask,
            _ => queued.TrySetResult(),
            CancellationToken.None);
        transport.QueueIncomingFrame(FrameCodec.Encode(notificationType, "second"u8));
        await queued.Task.WaitAsync(Deadline);

        // Act
        var closing = connection.CloseAsync();
        release.SetResult();
        await closing.WaitAsync(Deadline);

        // Assert
        await running.Completion.WaitAsync(Deadline);
        await waiting.Completion.WaitAsync(Deadline);
    }

    // Runs a hook when the registration completes the channel, before anything else sees it.
    sealed class CompletionSignalingChannel : Channel<int>
    {
        internal CompletionSignalingChannel()
        {
            var inner = Channel.CreateUnbounded<int>();
            Reader = inner.Reader;
            Writer = new SignalingWriter(this, inner.Writer);
        }

        internal Action? Completing { get; set; }

        sealed class SignalingWriter(CompletionSignalingChannel owner, ChannelWriter<int> inner) : ChannelWriter<int>
        {
            public override bool TryComplete(Exception? error = null)
            {
                owner.Completing?.Invoke();
                return inner.TryComplete(error);
            }

            public override bool TryWrite(int item) => inner.TryWrite(item);

            public override ValueTask<bool> WaitToWriteAsync(CancellationToken cancellationToken = default) =>
                inner.WaitToWriteAsync(cancellationToken);
        }
    }
}
