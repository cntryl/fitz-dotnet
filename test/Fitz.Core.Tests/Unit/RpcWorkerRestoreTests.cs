using System.Collections.Concurrent;
using Cntryl.Fitz.Domains.Rpc;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class RpcWorkerRestoreTests
{
    const int WorkerCount = 32;
    const int MaxInFlight = 16;

    [Fact]
    public async Task ShouldRestoreSeveralWorkersAtOnceGivenHeldRepliesWhenReconnected()
    {
        // Arrange
        var broker = new RestoreBroker();
        using var rpc = await broker.CreateClientAsync(WorkerCount);
        var limitReached = Signal();
        var release = Signal();
        var gate = new Lock();
        var inFlight = 0;
        var peak = 0;
        var restored = new ConcurrentBag<string>();
        broker.OnRegister = async (pattern, ct) =>
        {
            restored.Add(pattern);
            lock (gate)
            {
                peak = Math.Max(peak, ++inFlight);

                if (inFlight == MaxInFlight)
                    limitReached.TrySetResult();
            }

            await release.Task.WaitAsync(ct);
            lock (gate)
                inFlight--;
        };

        // Act
        var restoring = broker.ReconnectAsync();
        var error = await Record.ExceptionAsync(() => limitReached.Task.WaitAsync(RpcWorkerHarness.Patience));
        release.SetResult();
        await restoring.WaitAsync(RpcWorkerHarness.Patience);

        // Assert
        Assert.Null(error);
        Assert.Equal(MaxInFlight, peak);
        Assert.Equal(WorkerCount, restored.Distinct(StringComparer.Ordinal).Count());
    }

    [Fact]
    public async Task ShouldRollBackUnconfirmedWorkersGivenRejectedWorkerWhenRestoring()
    {
        // Arrange
        const int count = 4;
        var broker = new RestoreBroker();
        using var rpc = await broker.CreateClientAsync(count);
        var allSent = Signal();
        var sent = 0;
        broker.OnRegister = async (pattern, ct) =>
        {
            if (Interlocked.Increment(ref sent) == count)
                allSent.TrySetResult();

            await allSent.Task.WaitAsync(ct);

            if (pattern == RestoreBroker.Pattern(0))
                throw new RpcException("Too many registrations", "SUBSCRIPTION_LIMIT") { ErrorEffect = 0 };

            // The broker has the others too, but its replies are lost.
            await Task.Delay(Timeout.InfiniteTimeSpan, ct);
        };

        // Act
        var error = await Record.ExceptionAsync(() => broker.ReconnectAsync().WaitAsync(RpcWorkerHarness.Patience));

        // Assert
        Assert.IsType<RpcException>(error);
        Assert.Equal(
            Enumerable.Range(1, count - 1).Select(RestoreBroker.Pattern),
            broker.Unregistered.Order(StringComparer.Ordinal));
    }

    static TaskCompletionSource Signal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Accepts registrations, and lets a test answer the ones sent by a restore.</summary>
    sealed class RestoreBroker
    {
        static readonly byte[] Accepted = [0, 0, 0, 0, 0];
        Func<CancellationToken, ValueTask>? _reconnected;

        internal Func<string, CancellationToken, Task>? OnRegister { get; set; }

        internal ConcurrentQueue<string> Unregistered { get; } = new();

        internal static string Pattern(int index) => $"rpc://prod/app/worker{index}";

        internal async Task<RpcClient> CreateClientAsync(int workers)
        {
            var client = new RpcClient(
                request: RequestAsync,
                send: static (_, _, _) => ValueTask.CompletedTask,
                registerNotificationHandler: static (_, _) => new TestRegistration(),
                onReconnect: listener =>
                {
                    _reconnected = listener;
                    return new TestRegistration();
                });

            for (var index = 0; index < workers; index++)
                _ = await client.RegisterWorkerAsync(Pattern(index), static (_, _, _) => ValueTask.CompletedTask);

            return client;
        }

        internal Task ReconnectAsync() => _reconnected!(CancellationToken.None).AsTask();

        async ValueTask<ReadOnlyMemory<byte>> RequestAsync(ushort type, ReadOnlyMemory<byte> payload, CancellationToken ct)
        {
            var pattern = new BinaryBufferReader(payload).ReadString();

            if (type == MessageTypes.RpcUnsubscribeWorker)
                Unregistered.Enqueue(pattern);
            else if (OnRegister is { } onRegister)
                await onRegister(pattern, ct);

            return Accepted;
        }
    }
}
