using Cntryl.Fitz.Domains.Lease;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

/// <summary>How a managed lease ends when its caller cancels, or when its term is already over.</summary>
public sealed class ManagedLeaseCancellationTests
{
    const string Route = "lease://prod/app/lock";
    static readonly TimeSpan Ttl = TimeSpan.FromSeconds(30);
    static readonly TimeSpan RenewalInterval = TimeSpan.FromSeconds(10);
    static readonly TimeSpan Deadline = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task ShouldReleaseOnceGivenCallerCancelsWhenRenewalIsInFlight()
    {
        // Arrange
        var time = new ManualTimeProvider();
        var broker = new HeldRenewalBroker();
        await using var leases = broker.CreateClient(time);
        using var cancellation = new CancellationTokenSource();
        var callbackCancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var pending = leases.WithLeaseAsync(Route, Ttl, (_, ct) => WaitForCancellationAsync(callbackCancelled, ct), ct: cancellation.Token);
        await time.WaitForTimerAsync(RenewalInterval);
        time.Advance(RenewalInterval);
        await broker.Renewing.WaitAsync(Deadline);

        // Act
        await cancellation.CancelAsync();
        await callbackCancelled.Task.WaitAsync(Deadline);
        broker.AnswerRenewal(Renewed());
        var failure = await Record.ExceptionAsync(() => pending.WaitAsync(Deadline));

        // Assert
        Assert.IsAssignableFrom<OperationCanceledException>(failure);
        Assert.Equal(1, broker.Releases);
    }

    [Fact]
    public async Task ShouldNotReleaseGivenCallerCancelsWhenRenewalInFlightIsRejected()
    {
        // Arrange
        var time = new ManualTimeProvider();
        var broker = new HeldRenewalBroker();
        await using var leases = broker.CreateClient(time);
        using var cancellation = new CancellationTokenSource();
        var callbackCancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var pending = leases.WithLeaseAsync(Route, Ttl, (_, ct) => WaitForCancellationAsync(callbackCancelled, ct), ct: cancellation.Token);
        await time.WaitForTimerAsync(RenewalInterval);
        time.Advance(RenewalInterval);
        await broker.Renewing.WaitAsync(Deadline);

        // Act
        await cancellation.CancelAsync();
        await callbackCancelled.Task.WaitAsync(Deadline);
        broker.AnswerRenewal(NotHeld());
        var failure = await Record.ExceptionAsync(() => pending.WaitAsync(Deadline));

        // Assert
        Assert.IsAssignableFrom<OperationCanceledException>(failure);
        Assert.Equal(0, broker.Releases);
    }

    [Fact]
    public async Task ShouldReleaseOnceGivenCallerCancelsWhenGrantIsBeingConfirmed()
    {
        // Arrange
        var time = new ManualTimeProvider();
        var grant = new TaskCompletionSource<ReadOnlyMemory<byte>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var broker = new HeldRenewalBroker(grant.Task);
        await using var leases = broker.CreateClient(time);
        using var cancellation = new CancellationTokenSource();
        var callbackRan = false;
        var pending = leases.WithLeaseAsync(
            Route,
            Ttl,
            (_, _) =>
            {
                callbackRan = true;
                return ValueTask.CompletedTask;
            },
            ct: cancellation.Token);
        time.Advance(RenewalInterval);
        grant.SetResult(Acquired());
        await broker.Renewing.WaitAsync(Deadline);

        // Act
        await cancellation.CancelAsync();
        broker.AnswerRenewal(Renewed());
        var failure = await Record.ExceptionAsync(() => pending.WaitAsync(Deadline));

        // Assert
        Assert.IsAssignableFrom<OperationCanceledException>(failure);
        Assert.False(callbackRan);
        Assert.Equal(1, broker.Releases);
    }

    [Fact]
    public async Task ShouldCancelCallbackWithoutRenewingGivenProcessSuspendedWhenTermHasEnded()
    {
        // Arrange
        var timers = new ManualTimeProvider();
        var clock = new SuspendableClock(timers);
        var broker = new HeldRenewalBroker();
        broker.AnswerRenewal(NotHeld());
        await using var leases = broker.CreateClient(clock);
        var callbackCancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var pending = leases.WithLeaseAsync(Route, Ttl, (_, ct) => WaitForCancellationAsync(callbackCancelled, ct));
        await timers.WaitForTimerAsync(RenewalInterval);

        // Act
        clock.Suspend(Ttl);
        timers.Advance(RenewalInterval);
        await callbackCancelled.Task.WaitAsync(Deadline);
        var failure = await Record.ExceptionAsync(() => pending.WaitAsync(Deadline));

        // Assert
        Assert.Equal("LEASE_LOST", Assert.IsType<LeaseException>(failure).Code);
        Assert.Equal(0, broker.Renewals);
        Assert.Equal(0, broker.Releases);
    }

    static async ValueTask WaitForCancellationAsync(TaskCompletionSource cancelled, CancellationToken ct)
    {
        try
        {
            await Task.Delay(Timeout.InfiniteTimeSpan, ct);
        }
        finally
        {
            cancelled.SetResult();
        }
    }

    static byte[] Acquired() => ScriptedBroker.Bytes((ref BinaryBufferWriter writer) =>
    {
        writer.WriteU8(0);
        writer.WriteU8(0);
        writer.WriteU64(77);
    });

    static byte[] Renewed() => ScriptedBroker.Bytes((ref BinaryBufferWriter writer) =>
    {
        writer.WriteU8(0);
        writer.WriteU64(77);
    });

    static byte[] NotHeld() => ScriptedBroker.Bytes((ref BinaryBufferWriter writer) =>
    {
        writer.WriteU8(1);
        writer.WriteU32(TestErrorEnvelope.Fields(5054));
        writer.WriteString("invalid token");
    });

    /// <summary>Holds the renewal open until the test answers it. Like a real request, it can be cancelled.</summary>
    sealed class HeldRenewalBroker(Task<ReadOnlyMemory<byte>>? grant = null)
    {
        readonly TaskCompletionSource _renewing = new(TaskCreationOptions.RunContinuationsAsynchronously);
        readonly TaskCompletionSource<ReadOnlyMemory<byte>> _renewal = new(TaskCreationOptions.RunContinuationsAsynchronously);
        int _renewals;
        int _releases;

        internal Task Renewing => _renewing.Task;

        internal int Renewals => Volatile.Read(ref _renewals);

        internal int Releases => Volatile.Read(ref _releases);

        internal void AnswerRenewal(byte[] answer) => _renewal.SetResult(answer);

        internal LeaseClient CreateClient(TimeProvider time) => new(RequestAsync, timeProvider: time);

        async ValueTask<ReadOnlyMemory<byte>> RequestAsync(ushort messageType, ReadOnlyMemory<byte> payload, CancellationToken ct)
        {
            switch (messageType)
            {
                case MessageTypes.LeaseAcquire:
                    return grant is null ? Acquired() : await grant.WaitAsync(ct);
                case MessageTypes.LeaseRenew:
                    Interlocked.Increment(ref _renewals);
                    _renewing.TrySetResult();
                    return await _renewal.Task.WaitAsync(ct);
                case MessageTypes.LeaseRelease:
                    Interlocked.Increment(ref _releases);
                    return new byte[] { 0 };
                default:
                    throw new InvalidOperationException($"Unexpected message type {messageType}");
            }
        }
    }

    /// <summary>A clock that can jump ahead without firing timers, as it does for a suspended process.</summary>
    sealed class SuspendableClock(ManualTimeProvider timers) : TimeProvider
    {
        long _suspendedTicks;

        public override long TimestampFrequency => timers.TimestampFrequency;

        public override long GetTimestamp() => timers.GetTimestamp() + Volatile.Read(ref _suspendedTicks);

        public override DateTimeOffset GetUtcNow() => timers.GetUtcNow() + TimeSpan.FromTicks(Volatile.Read(ref _suspendedTicks));

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period) =>
            timers.CreateTimer(callback, state, dueTime, period);

        internal void Suspend(TimeSpan duration) => Interlocked.Add(ref _suspendedTicks, duration.Ticks);
    }
}
