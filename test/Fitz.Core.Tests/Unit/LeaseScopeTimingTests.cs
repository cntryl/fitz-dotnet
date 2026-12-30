using Cntryl.Fitz.Domains.Lease;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class LeaseScopeTimingTests
{
    const string Route = "lease://prod/app/lock";
    static readonly TimeSpan Ttl = TimeSpan.FromSeconds(30);
    static readonly TimeSpan RenewalInterval = TimeSpan.FromSeconds(10);
    static readonly TimeSpan RenewalBudget = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task ShouldConfirmOwnershipBeforeCallbackGivenDelayedAcquireAcknowledgement()
    {
        // Arrange
        var time = new ManualTimeProvider();
        var grant = new TaskCompletionSource<ReadOnlyMemory<byte>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var renewal = new TaskCompletionSource<ReadOnlyMemory<byte>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var renewing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var broker = new FakeLeaseBroker(_ =>
            {
                renewing.SetResult();
                return new ValueTask<ReadOnlyMemory<byte>>(renewal.Task);
            }, acquire: _ => new ValueTask<ReadOnlyMemory<byte>>(grant.Task));
        await using var leases = broker.CreateClient(time);
        var callback = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var pending = leases.WithLeaseAsync(Route, Ttl, _ =>
        {
            callback.SetResult();
            return ValueTask.FromResult(42);
        });

        // Act
        time.Advance(TimeSpan.FromSeconds(28));
        grant.SetResult(Acquired(77));
        var attemptedRenewal = await Task.WhenAny(callback.Task, renewing.Task).WaitAsync(TimeSpan.FromSeconds(5));
        var callbackRanWithoutRenewing = attemptedRenewal == callback.Task;
        renewal.SetResult(Renewed());
        var result = await pending.WaitAsync(TimeSpan.FromSeconds(5));

        // Assert
        Assert.False(callbackRanWithoutRenewing);
        Assert.Equal(42, result);
        Assert.Equal(1, broker.Renewals);
    }

    [Fact]
    public async Task ShouldRetryConfirmationGivenDelayedGrantAndQueueRejectionWhenSlackRemains()
    {
        // Arrange
        var time = new ManualTimeProvider();
        var grant = new TaskCompletionSource<ReadOnlyMemory<byte>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var broker = new FakeLeaseBroker(attempt => attempt == 1
            ? ValueTask.FromException<ReadOnlyMemory<byte>>(new RequestQueueFullException())
            : ValueTask.FromResult<ReadOnlyMemory<byte>>(Renewed()), acquire: _ => new ValueTask<ReadOnlyMemory<byte>>(grant.Task));
        await using var leases = broker.CreateClient(time);
        var pending = leases.WithLeaseAsync(Route, Ttl, _ => ValueTask.FromResult(broker.Renewals));

        // Act
        time.Advance(TimeSpan.FromSeconds(12));
        grant.SetResult(Acquired(77));
        await time.WaitForTimerAsync(RenewalInterval);
        time.Advance(RenewalInterval);
        var attemptsAtCallback = await pending.WaitAsync(TimeSpan.FromSeconds(5));

        // Assert
        Assert.Equal(2, attemptsAtCallback);
    }

    [Fact]
    public async Task ShouldSkipCallbackGivenStaleGrantCannotBeRenewed()
    {
        // Arrange
        var time = new ManualTimeProvider();
        var grant = new TaskCompletionSource<ReadOnlyMemory<byte>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var broker = new FakeLeaseBroker(_ => ValueTask.FromResult<ReadOnlyMemory<byte>>(DefiniteRejection()),
            acquire: _ => new ValueTask<ReadOnlyMemory<byte>>(grant.Task));
        await using var leases = broker.CreateClient(time);
        var invoked = false;
        var pending = leases.WithLeaseAsync(Route, Ttl, _ =>
        {
            invoked = true;
            return ValueTask.FromResult(42);
        });

        // Act
        time.Advance(Ttl);
        grant.SetResult(Acquired(77));
        var failure = await Record.ExceptionAsync(() => pending.WaitAsync(TimeSpan.FromSeconds(5)));

        // Assert
        Assert.Equal("LEASE_LOST", Assert.IsType<LeaseException>(failure).Code);
        Assert.False(invoked);
    }

    [Fact]
    public async Task ShouldScheduleFirstRenewalFromAcquireRequestGivenGrantArrivesBeforeItIsDue()
    {
        // Arrange
        var time = new ManualTimeProvider();
        var grant = new TaskCompletionSource<ReadOnlyMemory<byte>>(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var broker = new FakeLeaseBroker(_ => ValueTask.FromResult<ReadOnlyMemory<byte>>(Renewed()),
            acquire: _ => new ValueTask<ReadOnlyMemory<byte>>(grant.Task));
        await using var leases = broker.CreateClient(time);
        var pending = leases.WithLeaseAsync(Route, Ttl, _ => new ValueTask<int>(release.Task));
        var grantDelay = TimeSpan.FromSeconds(4);
        time.Advance(grantDelay);
        grant.SetResult(Acquired(77));

        // Act
        await time.WaitForTimerAsync(RenewalInterval - grantDelay);
        time.Advance(RenewalInterval - grantDelay);
        await broker.WaitForRenewalsAsync(1);
        release.SetResult(42);
        await pending.WaitAsync(TimeSpan.FromSeconds(5));

        // Assert
        Assert.Equal(1, broker.Renewals);
    }

    [Fact]
    public async Task ShouldRenewGivenSynchronousWorkWhenCallbackHasNotYielded()
    {
        // Arrange
        var time = new ManualTimeProvider();
        var broker = new FakeLeaseBroker(_ => ValueTask.FromResult<ReadOnlyMemory<byte>>(Renewed()));
        await using var leases = broker.CreateClient(time);
        using var release = new ManualResetEventSlim();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var pending = Task.Run(() => leases.WithLeaseAsync(Route, Ttl, (_, ct) =>
        {
            entered.SetResult();
            release.Wait(ct);
            return ValueTask.FromResult(42);
        }));

        // Act
        try
        {
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            time.Advance(RenewalInterval);
            await broker.WaitForRenewalsAsync(1);
        }
        finally
        {
            release.Set();
            await pending.WaitAsync(TimeSpan.FromSeconds(5));
        }

        // Assert
        Assert.Equal(1, broker.Renewals);
    }

    [Fact]
    public async Task ShouldRenewOncePerIntervalGivenManualClockWhenCallbackOutlivesInterval()
    {
        // Arrange
        var time = new ManualTimeProvider();
        var broker = new FakeLeaseBroker(_ => ValueTask.FromResult<ReadOnlyMemory<byte>>(Renewed()));
        await using var leases = broker.CreateClient(time);
        var release = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var pending = leases.WithLeaseAsync(Route, Ttl, (_, _) => new ValueTask<int>(release.Task));

        // Act
        await time.WaitForTimerAsync(RenewalInterval);
        var renewalsBeforeInterval = broker.Renewals;
        time.Advance(RenewalInterval);
        await broker.WaitForRenewalsAsync(1);
        await time.WaitForTimerAsync(RenewalInterval);
        time.Advance(RenewalInterval);
        await broker.WaitForRenewalsAsync(2);
        release.SetResult(42);
        var result = await pending.WaitAsync(TimeSpan.FromSeconds(5));

        // Assert
        Assert.Equal(0, renewalsBeforeInterval);
        Assert.Equal(42, result);
        Assert.Equal(2, broker.Renewals);
        Assert.Equal(1, broker.Releases);
    }

    [Fact]
    public async Task ShouldKeepCallbackRunningGivenDefiniteRejectionWithSlackWhenRenewing()
    {
        // Arrange
        var time = new ManualTimeProvider();
        var broker = new FakeLeaseBroker(attempt => ValueTask.FromResult<ReadOnlyMemory<byte>>(
            attempt == 1 ? DefiniteRejection() : Renewed()));
        await using var leases = broker.CreateClient(time);
        var release = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var callbackToken = CancellationToken.None;
        var pending = leases.WithLeaseAsync(Route, Ttl, (_, ct) =>
        {
            callbackToken = ct;
            return new ValueTask<int>(release.Task);
        });

        // Act
        await time.WaitForTimerAsync(RenewalInterval);
        time.Advance(RenewalInterval);
        await broker.WaitForRenewalsAsync(1);
        await time.WaitForTimerAsync(RenewalInterval);
        time.Advance(RenewalInterval);
        await broker.WaitForRenewalsAsync(2);
        release.SetResult(7);
        var result = await pending.WaitAsync(TimeSpan.FromSeconds(5));

        // Assert
        Assert.Equal(7, result);
        Assert.False(callbackToken.IsCancellationRequested);
        Assert.Equal(1, broker.Releases);
    }

    [Fact]
    public async Task ShouldRetryGivenRenewalRejectedBeforeSendWhenTheLeaseHasSlack()
    {
        // Arrange
        var time = new ManualTimeProvider();
        var broker = new FakeLeaseBroker(attempt => attempt == 1
            ? ValueTask.FromException<ReadOnlyMemory<byte>>(new RequestQueueFullException())
            : ValueTask.FromResult<ReadOnlyMemory<byte>>(Renewed()));
        await using var leases = broker.CreateClient(time);
        var release = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var pending = leases.WithLeaseAsync(Route, Ttl, (_, _) => new ValueTask<int>(release.Task));

        // Act
        await time.WaitForTimerAsync(RenewalInterval);
        time.Advance(RenewalInterval);
        await broker.WaitForRenewalsAsync(1);
        await time.WaitForTimerAsync(RenewalInterval);
        time.Advance(RenewalInterval);
        await broker.WaitForRenewalsAsync(2);
        release.SetResult(42);
        var result = await pending.WaitAsync(TimeSpan.FromSeconds(5));

        // Assert
        Assert.Equal(42, result);
        Assert.Equal(1, broker.Releases);
    }

    [Fact]
    public async Task ShouldLoseLeaseAndCancelCallbackGivenRejectionWithoutSlackWhenRenewing()
    {
        // Arrange
        var time = new ManualTimeProvider();
        var broker = new FakeLeaseBroker(_ => ValueTask.FromResult<ReadOnlyMemory<byte>>(DefiniteRejection()));
        await using var leases = broker.CreateClient(time);
        var pending = leases.WithLeaseAsync(Route, Ttl, async (_, ct) =>
        {
            await Task.Delay(Timeout.InfiniteTimeSpan, ct);
            return 0;
        });

        // Act
        await time.WaitForTimerAsync(RenewalInterval);
        time.Advance(RenewalInterval);
        await broker.WaitForRenewalsAsync(1);
        await time.WaitForTimerAsync(RenewalInterval);
        time.Advance(RenewalInterval);
        var error = await Assert.ThrowsAsync<LeaseException>(() => pending.WaitAsync(TimeSpan.FromSeconds(5)));

        // Assert
        Assert.Equal("LEASE_LOST", error.Code);
        Assert.Equal(2, broker.Renewals);
        Assert.Equal(0, broker.Releases);
    }

    [Fact]
    public async Task ShouldLoseLeaseGivenRenewalOutlastsBudgetWhenBrokerStalls()
    {
        // Arrange
        var time = new ManualTimeProvider();
        var stalled = new TaskCompletionSource<ReadOnlyMemory<byte>>();
        var broker = new FakeLeaseBroker(_ => new ValueTask<ReadOnlyMemory<byte>>(stalled.Task), honorCancellation: true);
        await using var leases = broker.CreateClient(time);
        var callbackCancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var pending = leases.WithLeaseAsync(Route, Ttl, async (_, ct) =>
        {
            try
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                // Observe cancellation in the work itself. A separate registration could be
                // disposed as the work unwinds while the token is still invoking callbacks.
                callbackCancelled.SetResult();
                throw;
            }

            return 0;
        });

        // Act
        await time.WaitForTimerAsync(RenewalInterval);
        time.Advance(RenewalInterval);
        await broker.WaitForRenewalsAsync(1);
        await time.WaitForTimerAsync(RenewalBudget);
        time.Advance(RenewalBudget);
        var error = await Assert.ThrowsAsync<LeaseException>(() => pending.WaitAsync(TimeSpan.FromSeconds(5)));

        // Assert
        Assert.Equal("LEASE_LOST", error.Code);
        Assert.IsAssignableFrom<OperationCanceledException>(error.InnerException);
        Assert.True(callbackCancelled.Task.IsCompleted);
    }

    static byte[] Acquired(ulong token)
    {
        using var writer = new BinaryBufferWriter();
        writer.WriteU8(0);
        writer.WriteU8(0);
        writer.WriteU64(token);
        return writer.Build();
    }

    static byte[] Renewed()
    {
        using var writer = new BinaryBufferWriter();
        writer.WriteU8(0);
        writer.WriteU64(77);
        return writer.Build();
    }

    // Error class 5 with effect 0: the broker did not apply the renewal and it may be retried.
    static byte[] DefiniteRejection()
    {
        using var writer = new BinaryBufferWriter();
        writer.WriteU8(1);
        writer.WriteU32(TestErrorEnvelope.Fields(5005));
        writer.WriteString("renewal rejected");
        return writer.Build();
    }

    sealed class FakeLeaseBroker(
        Func<int, ValueTask<ReadOnlyMemory<byte>>> renew,
        bool honorCancellation = false,
        Func<CancellationToken, ValueTask<ReadOnlyMemory<byte>>>? acquire = null)
    {
        int _renewals;
        int _releases;

        internal int Renewals => Volatile.Read(ref _renewals);

        internal int Releases => Volatile.Read(ref _releases);

        internal LeaseClient CreateClient(TimeProvider time) => new(RequestAsync, timeProvider: time);

        internal async Task WaitForRenewalsAsync(int count)
        {
            using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));

            while (Renewals < count)
                await Task.Delay(TimeSpan.FromMilliseconds(1), deadline.Token);
        }

        async ValueTask<ReadOnlyMemory<byte>> RequestAsync(ushort messageType, ReadOnlyMemory<byte> payload, CancellationToken ct)
        {
            switch (messageType)
            {
                case MessageTypes.LeaseAcquire:
                    return acquire is null ? Acquired(77) : await acquire(ct);
                case MessageTypes.LeaseRenew:
                    var attempt = Interlocked.Increment(ref _renewals);
                    return honorCancellation
                        ? await renew(attempt).AsTask().WaitAsync(ct)
                        : await renew(attempt);
                case MessageTypes.LeaseRelease:
                    Interlocked.Increment(ref _releases);
                    return new byte[] { 0 };
                default:
                    throw new InvalidOperationException($"Unexpected message type {messageType}");
            }
        }
    }
}
