using System.Collections.Concurrent;
using Cntryl.Fitz.Domains.Lease;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class LeaseAcquisitionOwnershipTests
{
    const string Route = "lease://prod/app/lock";
    static readonly TimeSpan Ttl = TimeSpan.FromSeconds(30);
    static readonly TimeSpan Deadline = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task ShouldRejectSecondCallerGivenSameClientHoldsLeaseWhenNotWaiting()
    {
        // Arrange
        var broker = new OwnerScopedBroker(new ManualTimeProvider());
        await using var leases = broker.Connect(session: 1);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var first = leases.WithLeaseAsync(Route, Ttl, async (_, _) =>
        {
            entered.SetResult();
            await release.Task;
        });
        await entered.Task.WaitAsync(Deadline);
        var secondRan = false;

        // Act
        var failure = await Record.ExceptionAsync(() => leases.WithLeaseAsync(Route, Ttl, (_, _) =>
        {
            secondRan = true;
            return ValueTask.CompletedTask;
        }));
        release.SetResult();
        await first.WaitAsync(Deadline);

        // Assert
        Assert.False(secondRan);
        Assert.Equal(FitzErrorCodes.LeaseHeld, Assert.IsType<LeaseException>(failure).DomainCode);
    }

    [Fact]
    public async Task ShouldRunSecondCallerAfterReleaseGivenSameClientHoldsLeaseWhenWaiting()
    {
        // Arrange
        var broker = new OwnerScopedBroker(new ManualTimeProvider());
        await using var leases = broker.Connect(session: 1);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var first = leases.WithLeaseAsync(Route, Ttl, async (_, _) =>
        {
            entered.SetResult();
            await release.Task;
        });
        await entered.Task.WaitAsync(Deadline);

        // Act
        var second = leases.WithLeaseAsync(
            Route,
            Ttl,
            (_, _) =>
            {
                secondEntered.SetResult();
                return ValueTask.CompletedTask;
            },
            new LeaseExecutionOptions { WaitForAvailability = true });
        await Task.WhenAny(broker.Queued, secondEntered.Task).WaitAsync(Deadline);
        var overlapped = secondEntered.Task.IsCompleted;
        release.SetResult();
        await Task.WhenAll(first, second).WaitAsync(Deadline);

        // Assert
        Assert.False(overlapped);
        Assert.True(secondEntered.Task.IsCompletedSuccessfully);
    }

    [Fact]
    public async Task ShouldRepeatOwnerOfAcquisitionGivenTwoLeasesWhenRenewingAndReleasing()
    {
        // Arrange
        const string firstRoute = "lease://prod/app/first";
        const string secondRoute = "lease://prod/app/second";
        var broker = new OwnerScopedBroker(new ManualTimeProvider());
        await using var leases = broker.Connect(session: 1);

        // Act
        await using var first = await leases.AcquireAsync(firstRoute, Ttl);
        await using var second = await leases.AcquireAsync(secondRoute, Ttl);
        await first.ExtendAsync(Ttl);
        await second.ExtendAsync(Ttl);
        await second.ReleaseAsync();
        await first.ReleaseAsync();

        // Assert
        var firstOwner = Assert.Single(broker.OwnersOf(firstRoute));
        var secondOwner = Assert.Single(broker.OwnersOf(secondRoute));
        Assert.Equal(6, broker.Requests.Count);
        Assert.NotEqual(firstOwner, secondOwner);
        Assert.InRange(firstOwner.Length, 1, 32);
    }

    [Fact]
    public async Task ShouldNotOverlapAcrossSessionsGivenAbandonedLeaseWhenClientAcquiresItAgain()
    {
        // Arrange
        var ttl = TimeSpan.FromSeconds(6);
        var time = new ManualTimeProvider();
        var broker = new OwnerScopedBroker(time);
        await using var one = broker.Connect(session: 1);
        await using var two = broker.Connect(session: 2);
        using var cancellation = new CancellationTokenSource();
        var firstRunning = false;
        var overlapped = false;
        _ = await one.AcquireAsync(Route, ttl);
        time.Advance(TimeSpan.FromSeconds(5));

        // Act
        var first = one.WithLeaseAsync(
            Route,
            ttl,
            async (_, ct) =>
            {
                Volatile.Write(ref firstRunning, true);

                try
                {
                    await Task.Delay(Timeout.InfiniteTimeSpan, ct);
                }
                finally
                {
                    Volatile.Write(ref firstRunning, false);
                }
            },
            ct: cancellation.Token);
        time.Advance(TimeSpan.FromSeconds(1));
        await two.WithLeaseAsync(Route, ttl, (_, _) =>
        {
            overlapped = Volatile.Read(ref firstRunning);
            return ValueTask.CompletedTask;
        });
        await cancellation.CancelAsync();
        var failure = await Record.ExceptionAsync(() => first.WaitAsync(Deadline));

        // Assert
        Assert.False(overlapped);
        Assert.Equal(FitzErrorCodes.LeaseHeld, Assert.IsType<LeaseException>(failure).DomainCode);
    }

    /// <summary>
    /// Applies the broker's ownership rule: an owner is a session together with the owner id it sent.
    /// </summary>
    sealed class OwnerScopedBroker(TimeProvider time)
    {
        const uint NotHeld = 5054;

        readonly Lock _gate = new();
        readonly Dictionary<string, Holder> _holders = [with(StringComparer.Ordinal)];
        readonly Queue<Waiter> _waiters = new();
        readonly TaskCompletionSource _queued = new(TaskCreationOptions.RunContinuationsAsynchronously);
        ulong _lastToken;

        internal ConcurrentQueue<(string Route, string OwnerId)> Requests { get; } = new();

        /// <summary>Completes once an acquisition is waiting for a held lease.</summary>
        internal Task Queued => _queued.Task;

        internal string[] OwnersOf(string route) =>
            [.. Requests.Where(request => request.Route == route).Select(request => request.OwnerId).Distinct()];

        internal LeaseClient Connect(int session) =>
            new((messageType, payload, _) => RequestAsync(session, messageType, payload), timeProvider: time);

        async ValueTask<ReadOnlyMemory<byte>> RequestAsync(int session, ushort messageType, ReadOnlyMemory<byte> payload)
        {
            var reader = new BinaryBufferReader(payload);
            var route = reader.ReadString();
            var ownerId = reader.ReadString();
            Requests.Enqueue((route, ownerId));
            var owner = $"session:{session}:{ownerId}";

            return messageType switch
            {
                MessageTypes.LeaseAcquire => await AcquireAsync(route, owner, TimeSpan.FromSeconds((long)reader.ReadU64()), reader.ReadU32()),
                MessageTypes.LeaseRenew => Renew(route, owner, reader.ReadU64(), TimeSpan.FromSeconds((long)reader.ReadU64())),
                MessageTypes.LeaseRelease => Release(route, owner, reader.ReadU64()),
                _ => throw new InvalidOperationException($"Unexpected message type {messageType}"),
            };
        }

        Task<byte[]> AcquireAsync(string route, string owner, TimeSpan ttl, uint waitSeconds)
        {
            lock (_gate)
            {
                if (Current(route) is not { } holder)
                    return Task.FromResult(Granted(responseType: 0, Grant(route, owner, ttl)));

                if (holder.Owner == owner)
                    return Task.FromResult(Granted(responseType: 1, holder.Token));

                if (waitSeconds == 0)
                    return Task.FromResult(Rejected(FitzErrorCodes.LeaseHeld));

                var waiter = new Waiter(route, owner, ttl);
                _waiters.Enqueue(waiter);
                _queued.TrySetResult();
                return waiter.Answer.Task;
            }
        }

        byte[] Renew(string route, string owner, ulong token, TimeSpan ttl)
        {
            lock (_gate)
            {
                if (Current(route) is not { } holder || holder.Owner != owner || holder.Token != token)
                    return Rejected(NotHeld);

                _holders[route] = holder with { ExpiresAt = time.GetUtcNow() + ttl };
                return ScriptedBroker.Bytes((ref BinaryBufferWriter writer) =>
                {
                    writer.WriteU8(0);
                    writer.WriteU64(token);
                });
            }
        }

        byte[] Release(string route, string owner, ulong token)
        {
            lock (_gate)
            {
                if (Current(route) is { } holder && (holder.Owner != owner || holder.Token != token))
                    return Rejected(NotHeld);

                _holders.Remove(route);

                if (_waiters.TryDequeue(out var waiter))
                    waiter.Answer.SetResult(Granted(responseType: 0, Grant(waiter.Route, waiter.Owner, waiter.Ttl)));

                return [0];
            }
        }

        // Callers hold _gate.
        Holder? Current(string route) =>
            _holders.TryGetValue(route, out var holder) && holder.ExpiresAt > time.GetUtcNow() ? holder : null;

        // Callers hold _gate.
        ulong Grant(string route, string owner, TimeSpan ttl)
        {
            _holders[route] = new Holder(owner, ++_lastToken, time.GetUtcNow() + ttl);
            return _lastToken;
        }

        static byte[] Granted(byte responseType, ulong token) => ScriptedBroker.Bytes((ref BinaryBufferWriter writer) =>
        {
            writer.WriteU8(0);
            writer.WriteU8(responseType);
            writer.WriteU64(token);
        });

        static byte[] Rejected(uint code) => ScriptedBroker.Bytes((ref BinaryBufferWriter writer) =>
        {
            writer.WriteU8(1);
            writer.WriteU32(TestErrorEnvelope.Fields(code));
            writer.WriteString("rejected");
        });

        sealed record Holder(string Owner, ulong Token, DateTimeOffset ExpiresAt);

        sealed record Waiter(string Route, string Owner, TimeSpan Ttl)
        {
            internal TaskCompletionSource<byte[]> Answer { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        }
    }
}
