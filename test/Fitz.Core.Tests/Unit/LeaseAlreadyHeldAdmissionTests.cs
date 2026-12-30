using System.Collections.Concurrent;
using Cntryl.Fitz.Domains.Lease;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

/// <summary>
/// The broker does not extend a lease it reports as already held, so the client cannot assume a
/// full term is left.
/// </summary>
public sealed class LeaseAlreadyHeldAdmissionTests
{
    const string Route = "lease://prod/app/lock";
    const byte Acquired = 0;
    const byte AlreadyHeld = 1;
    const ulong Token = 77;
    static readonly TimeSpan Ttl = TimeSpan.FromSeconds(30);

    [Fact]
    public async Task ShouldRenewBeforeCallbackGivenLeaseAlreadyHeldWhenManagedLeaseRuns()
    {
        // Arrange
        var requests = new ConcurrentQueue<ushort>();
        await using var leases = CreateClient(requests, AlreadyHeld, RenewedResponse);

        // Act
        var sentBeforeCallback = await leases.WithLeaseAsync(
            Route,
            Ttl,
            (_, _) => ValueTask.FromResult(requests.ToArray()));

        // Assert
        Assert.Equal([MessageTypes.LeaseAcquire, MessageTypes.LeaseRenew], sentBeforeCallback);
        Assert.Equal([MessageTypes.LeaseAcquire, MessageTypes.LeaseRenew, MessageTypes.LeaseRelease], requests.ToArray());
    }

    [Fact]
    public async Task ShouldNotRunCallbackGivenLeaseAlreadyHeldWhenRenewalIsRejected()
    {
        // Arrange
        var requests = new ConcurrentQueue<ushort>();
        await using var leases = CreateClient(requests, AlreadyHeld, RejectedResponse);
        var callbackRan = false;

        // Act
        var failure = await Record.ExceptionAsync(() => leases.WithLeaseAsync(Route, Ttl, (_, _) =>
        {
            callbackRan = true;
            return ValueTask.CompletedTask;
        }));

        // Assert
        Assert.False(callbackRan);
        Assert.Equal("LEASE_LOST", Assert.IsType<LeaseException>(failure).Code);
        Assert.Equal([MessageTypes.LeaseAcquire, MessageTypes.LeaseRenew], requests.ToArray());
    }

    [Fact]
    public async Task ShouldSendNoExtraRequestGivenLeaseNewlyAcquiredWhenManagedLeaseRuns()
    {
        // Arrange
        var requests = new ConcurrentQueue<ushort>();
        await using var leases = CreateClient(requests, Acquired, RenewedResponse);

        // Act
        await leases.WithLeaseAsync(Route, Ttl, (_, _) => ValueTask.CompletedTask);

        // Assert
        Assert.Equal([MessageTypes.LeaseAcquire, MessageTypes.LeaseRelease], requests.ToArray());
    }

    static LeaseClient CreateClient(ConcurrentQueue<ushort> requests, byte acquireResponseType, Func<byte[]> renew) =>
        new(
            (messageType, _, _) =>
            {
                requests.Enqueue(messageType);
                return ValueTask.FromResult<ReadOnlyMemory<byte>>(messageType switch
                {
                    MessageTypes.LeaseAcquire => AcquiredResponse(acquireResponseType),
                    MessageTypes.LeaseRenew => renew(),
                    _ => ScriptedBroker.Bytes(static (ref BinaryBufferWriter writer) => writer.WriteU8(0)),
                });
            },
            timeProvider: new ManualTimeProvider());

    static byte[] AcquiredResponse(byte responseType) => ScriptedBroker.Bytes((ref BinaryBufferWriter writer) =>
    {
        writer.WriteU8(0);
        writer.WriteU8(responseType);
        writer.WriteU64(Token);
    });

    static byte[] RenewedResponse() => ScriptedBroker.Bytes((ref BinaryBufferWriter writer) =>
    {
        writer.WriteU8(0);
        writer.WriteU64(Token);
    });

    static byte[] RejectedResponse() => ScriptedBroker.Bytes((ref BinaryBufferWriter writer) =>
    {
        writer.WriteU8(1);
        writer.WriteU32(TestErrorEnvelope.Fields(5054));
        writer.WriteString("invalid token");
    });
}
