using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Domains.Rpc;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class RpcWorkerWithdrawalTests
{
    static readonly TimeSpan WithdrawalBudget = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task ShouldUnregisterGivenCancellationWhenRegisterWasSent()
    {
        // Arrange
        var broker = new RpcRegistrationBroker();
        using var rpc = broker.CreateClient();
        broker.HoldNext(MessageTypes.RpcSubscribeWorker);
        using var cancellation = new CancellationTokenSource();
        var registering = rpc.RegisterWorkerAsync(RpcWorkerHarness.Route, Ignore, ct: cancellation.Token);
        await broker.NextAsync(MessageTypes.RpcSubscribeWorker);

        // Act
        await cancellation.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => registering);
        var pattern = await broker.NextAsync(MessageTypes.RpcUnsubscribeWorker);

        // Assert
        Assert.Equal(RpcWorkerHarness.Route, pattern);
    }

    [Fact]
    public async Task ShouldFinishWithdrawalFirstGivenAbandonedRegisterWhenRegisteringAgain()
    {
        // Arrange
        var broker = new RpcRegistrationBroker();
        using var rpc = broker.CreateClient();
        broker.HoldNext(MessageTypes.RpcSubscribeWorker);
        var withdrawal = broker.HoldNext(MessageTypes.RpcUnsubscribeWorker);
        using var cancellation = new CancellationTokenSource();
        var abandoned = rpc.RegisterWorkerAsync(RpcWorkerHarness.Route, Ignore, ct: cancellation.Token);
        await cancellation.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => abandoned);

        // Act
        var registering = rpc.RegisterWorkerAsync(RpcWorkerHarness.Route, Ignore);
        withdrawal.SetResult();
        await using var worker = await registering.WaitAsync(RpcWorkerHarness.Patience);

        // Assert
        Assert.Equal(
            new[] { MessageTypes.RpcSubscribeWorker, MessageTypes.RpcUnsubscribeWorker, MessageTypes.RpcSubscribeWorker },
            broker.Sent);
    }

    [Fact]
    public async Task ShouldNotUnregisterGivenBrokerRejectionWhenRegistering()
    {
        // Arrange
        var broker = new RpcRegistrationBroker();
        using var rpc = broker.CreateClient();
        broker.RejectNext(MessageTypes.RpcSubscribeWorker, FitzErrorCodes.RpcSubscriptionLimit);

        // Act
        await Assert.ThrowsAsync<RpcException>(() => rpc.RegisterWorkerAsync(RpcWorkerHarness.Route, Ignore));
        await using var worker = await rpc.RegisterWorkerAsync(RpcWorkerHarness.Route, Ignore).WaitAsync(RpcWorkerHarness.Patience);

        // Assert
        Assert.Equal(new[] { MessageTypes.RpcSubscribeWorker, MessageTypes.RpcSubscribeWorker }, broker.Sent);
    }

    [Fact]
    public async Task ShouldResetSessionGivenSilentBrokerWhenWithdrawalBudgetElapses()
    {
        // Arrange
        var time = new ManualTimeProvider();
        await using var broker = new ScriptedBroker();
        var registerSent = Signal();
        var unregisterSent = Signal();
        var disconnected = Signal();
        broker.Replies[MessageTypes.RpcSubscribeWorker] = () => Silence(registerSent);
        broker.Replies[MessageTypes.RpcUnsubscribeWorker] = () => Silence(unregisterSent);
        var config = new ClientConfig(broker.Url) { Reconnect = new ReconnectOptions(false) };
        await using var connection = new FitzConnection(config, () => broker, time);
        using var listener = connection.OnDisconnect(() => disconnected.TrySetResult());
        using var rpc = new RpcClient(connection);
        await connection.ConnectAsync();
        using var cancellation = new CancellationTokenSource();
        var registering = rpc.RegisterWorkerAsync(RpcWorkerHarness.Route, Ignore, ct: cancellation.Token);
        await registerSent.Task.WaitAsync(RpcWorkerHarness.Patience);
        await cancellation.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => registering);
        await unregisterSent.Task.WaitAsync(RpcWorkerHarness.Patience);
        var resetEarly = disconnected.Task.IsCompleted;

        // Act
        time.Advance(WithdrawalBudget);
        var error = await Record.ExceptionAsync(() => disconnected.Task.WaitAsync(RpcWorkerHarness.Patience));

        // Assert
        Assert.False(resetEarly);
        Assert.Null(error);
    }

    [Fact]
    public async Task ShouldReplyRouteNotRegisteredGivenNoMatchingWorkerWhenRequestArrives()
    {
        // Arrange
        using var harness = new RpcWorkerHarness();
        await using var worker = await harness.Client.RegisterWorkerAsync(
            RpcWorkerHarness.Route, static (_, _, _) => ValueTask.CompletedTask);

        // Act
        harness.Deliver(1, route: "rpc://prod/app/other");
        var frames = await harness.FramesUntilCleanupAsync();

        // Assert
        Assert.Equal(2, frames.Count);
        Assert.Equal(FitzErrorCodes.RpcRouteNotRegistered, frames[0].Error?.DomainCode);
        Assert.Equal((byte)0, frames[0].Error?.ErrorEffect);
    }

    static ValueTask Ignore(RpcRequest request, IRpcResponseWriter writer, CancellationToken ct) => ValueTask.CompletedTask;

    static byte[]? Silence(TaskCompletionSource sent)
    {
        sent.TrySetResult();
        return null;
    }

    static TaskCompletionSource Signal() => new(TaskCreationOptions.RunContinuationsAsynchronously);
}
