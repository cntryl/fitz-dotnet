using System.Collections.Concurrent;
using System.Threading.Channels;
using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Domains.Rpc;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class RpcWorkerWithdrawalTests
{
    static readonly TimeSpan WithdrawalBudget = TimeSpan.FromSeconds(5);
    static readonly byte[] Accepted = [0, 0, 0, 0, 0];

    [Fact]
    public async Task ShouldUnregisterGivenCancellationWhenRegisterWasSent()
    {
        // Arrange
        var broker = new RegistrationBroker();
        using var rpc = broker.CreateClient();
        broker.HoldRegister();
        using var cancellation = new CancellationTokenSource();
        var registering = RegisterAsync(rpc, cancellation.Token);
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
        var broker = new RegistrationBroker();
        using var rpc = broker.CreateClient();
        broker.HoldRegister();
        var withdrawal = broker.HoldUnregister();
        using var cancellation = new CancellationTokenSource();
        var abandoned = RegisterAsync(rpc, cancellation.Token);
        await cancellation.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => abandoned);

        // Act
        var registering = RegisterAsync(rpc);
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
        var broker = new RegistrationBroker();
        using var rpc = broker.CreateClient();
        broker.RejectRegister(FitzErrorCodes.RpcSubscriptionLimit);

        // Act
        await Assert.ThrowsAsync<RpcException>(() => RegisterAsync(rpc));
        await using var worker = await RegisterAsync(rpc).WaitAsync(RpcWorkerHarness.Patience);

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
        var registering = RegisterAsync(rpc, cancellation.Token);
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

    static Task<RpcWorkerRegistration> RegisterAsync(RpcClient rpc, CancellationToken ct = default) =>
        rpc.RegisterWorkerAsync(RpcWorkerHarness.Route, static (_, _, _) => ValueTask.CompletedTask, ct: ct);

    static byte[]? Silence(TaskCompletionSource sent)
    {
        sent.TrySetResult();
        return null;
    }

    static TaskCompletionSource Signal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Answers worker registration requests, and holds or rejects the next one on demand.</summary>
    sealed class RegistrationBroker
    {
        readonly ConcurrentQueue<ushort> _sent = new();
        readonly Channel<string> _registers = Channel.CreateUnbounded<string>();
        readonly Channel<string> _unregisters = Channel.CreateUnbounded<string>();
        TaskCompletionSource? _registerHold;
        TaskCompletionSource? _unregisterHold;
        byte[]? _registerReply;

        internal ushort[] Sent => [.. _sent];

        internal RpcClient CreateClient() => new(
            request: RequestAsync,
            send: static (_, _, _) => ValueTask.CompletedTask,
            registerNotificationHandler: static (_, _) => new TestRegistration());

        internal void HoldRegister() => _registerHold = Signal();

        internal TaskCompletionSource HoldUnregister() => _unregisterHold = Signal();

        internal void RejectRegister(uint code)
        {
            using var writer = new BinaryBufferWriter();
            writer.WriteU8(1);
            TestErrorEnvelope.Write(writer, code);
            writer.WriteString("rejected");
            _registerReply = writer.Build();
        }

        /// <summary>Waits for a request of <paramref name="type"/> and returns the pattern it named.</summary>
        internal Task<string> NextAsync(ushort type) =>
            Arrivals(type).Reader.ReadAsync().AsTask().WaitAsync(RpcWorkerHarness.Patience);

        Channel<string> Arrivals(ushort type) => type == MessageTypes.RpcSubscribeWorker ? _registers : _unregisters;

        async ValueTask<ReadOnlyMemory<byte>> RequestAsync(ushort type, ReadOnlyMemory<byte> payload, CancellationToken ct)
        {
            var isRegister = type == MessageTypes.RpcSubscribeWorker;
            var hold = isRegister ? Interlocked.Exchange(ref _registerHold, null) : _unregisterHold;
            var reply = (isRegister ? Interlocked.Exchange(ref _registerReply, null) : null) ?? Accepted;
            _sent.Enqueue(type);
            Arrivals(type).Writer.TryWrite(new BinaryBufferReader(payload).ReadString());

            if (hold is not null)
                await hold.Task.WaitAsync(ct);

            return reply;
        }
    }
}
