using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Domains.Rpc;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class RpcWorkerDisposalTests
{
    static readonly TimeSpan CleanupBudget = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task ShouldNotRestoreWorkerGivenDisposalDuringOutageWhenReconnected()
    {
        // Arrange
        var time = new ManualTimeProvider();
        await using var first = AcceptingBroker();
        await using var second = AcceptingBroker();
        var reopening = Signal();
        var reopen = Signal();
        await using var delayed = new DelayedTransport(second, reopening, reopen.Task);
        var sessions = 0;
        var config = new ClientConfig(first.Url)
        {
            Reconnect = new ReconnectOptions(true, Backoff: TimeSpan.Zero, MaxBackoff: TimeSpan.Zero),
        };
        await using var connection = new FitzConnection(config, () => ++sessions == 1 ? first : delayed, time);
        using var rpc = new RpcClient(connection);
        await connection.ConnectAsync();
        var worker = await RegisterAsync(rpc);
        first.Drop();
        await reopening.Task.WaitAsync(RpcWorkerHarness.Patience);
        var disposal = worker.DisposeAsync().AsTask();
        await time.WaitForTimerAsync(CleanupBudget);
        time.Advance(CleanupBudget);
        await disposal.WaitAsync(RpcWorkerHarness.Patience);

        // Act
        reopen.SetResult();
        _ = await connection.WaitUntilReadyAsync(Timeout.InfiniteTimeSpan).WaitAsync(RpcWorkerHarness.Patience);
        var restored = second.Requests.Count(static request => request.MessageType == MessageTypes.RpcSubscribeWorker);
        await using var replacement = await RegisterAsync(rpc).WaitAsync(RpcWorkerHarness.Patience);

        // Assert
        Assert.Equal(0, restored);
        Assert.Equal(RpcWorkerHarness.Route, replacement.Pattern);
    }

    [Fact]
    public async Task ShouldRetryWithdrawalGivenFailedUnregisterWhenDisposing()
    {
        // Arrange
        var broker = new RpcRegistrationBroker();
        using var rpc = broker.CreateClient();
        var worker = await RegisterAsync(rpc);
        broker.RejectNext(MessageTypes.RpcUnsubscribeWorker, FitzErrorCodes.RpcBackendError);

        // Act
        await worker.DisposeAsync();
        await using var replacement = await RegisterAsync(rpc).WaitAsync(RpcWorkerHarness.Patience);

        // Assert
        Assert.Equal(
            new[]
            {
                MessageTypes.RpcSubscribeWorker,
                MessageTypes.RpcUnsubscribeWorker,
                MessageTypes.RpcUnsubscribeWorker,
                MessageTypes.RpcSubscribeWorker,
            },
            broker.Sent);
    }

    [Fact]
    public async Task ShouldUnregisterGivenDisposalDuringRestoreWhenRegisterIsAccepted()
    {
        // Arrange
        var broker = new RpcRegistrationBroker();
        using var rpc = broker.CreateClient();
        var worker = await RegisterAsync(rpc);
        await broker.NextAsync(MessageTypes.RpcSubscribeWorker);
        var restore = broker.HoldNext(MessageTypes.RpcSubscribeWorker);
        var restoring = broker.ReconnectAsync();
        await broker.NextAsync(MessageTypes.RpcSubscribeWorker);
        await worker.DisposeAsync();

        // Act
        restore.SetResult();
        await restoring.WaitAsync(RpcWorkerHarness.Patience);

        // Assert
        Assert.Equal(
            new[]
            {
                MessageTypes.RpcSubscribeWorker,
                MessageTypes.RpcSubscribeWorker,
                MessageTypes.RpcUnsubscribeWorker,
                MessageTypes.RpcUnsubscribeWorker,
            },
            broker.Sent);
    }

    [Fact]
    public async Task ShouldStayRetryableGivenFailedUnregisterWhenUnregisteringAgain()
    {
        // Arrange
        var broker = new RpcRegistrationBroker();
        using var rpc = broker.CreateClient();
        await using var worker = await RegisterAsync(rpc);
        broker.RejectNext(MessageTypes.RpcUnsubscribeWorker, FitzErrorCodes.RpcBackendError);
        await Assert.ThrowsAsync<RpcException>(() => worker.UnregisterAsync().AsTask());
        await broker.ReconnectAsync();

        // Act
        await worker.UnregisterAsync();
        await broker.ReconnectAsync();

        // Assert
        Assert.Equal(
            new[]
            {
                MessageTypes.RpcSubscribeWorker,
                MessageTypes.RpcUnsubscribeWorker,
                MessageTypes.RpcSubscribeWorker,
                MessageTypes.RpcUnsubscribeWorker,
            },
            broker.Sent);
    }

    static Task<RpcWorkerRegistration> RegisterAsync(RpcClient rpc) =>
        rpc.RegisterWorkerAsync(RpcWorkerHarness.Route, static (_, _, _) => ValueTask.CompletedTask);

    static ScriptedBroker AcceptingBroker()
    {
        var broker = new ScriptedBroker();
        broker.Replies[MessageTypes.RpcSubscribeWorker] = static () => [0, 0, 0, 0, 0];
        broker.Replies[MessageTypes.RpcUnsubscribeWorker] = static () => [0, 0, 0, 0, 0];
        return broker;
    }

    static TaskCompletionSource Signal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    // Signals the connect attempt, then keeps the connection closed until released.
    sealed class DelayedTransport(ScriptedBroker inner, TaskCompletionSource connecting, Task open) : ITransport
    {
        public Uri Url => inner.Url;

        public async Task ConnectAsync(CancellationToken ct = default)
        {
            connecting.TrySetResult();
            await open.WaitAsync(ct);
            await inner.ConnectAsync(ct);
        }

        public Task SendAsync(ReadOnlyMemory<byte> data, CancellationToken ct = default) => inner.SendAsync(data, ct);

        public ValueTask<PooledFrame> ReceiveAsync(CancellationToken ct = default) => inner.ReceiveAsync(ct);

        public Task CloseAsync(CancellationToken ct = default) => inner.CloseAsync(ct);

        public ValueTask DisposeAsync() => inner.DisposeAsync();
    }
}
