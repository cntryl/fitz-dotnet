using System.Buffers;
using System.Runtime.InteropServices;
using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Domains.Kv;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

/// <summary>
/// Guards the behavioural contracts that the receive-path allocation work depends on: pooled
/// buffers must still be cleared over the region they held, and batching notification fan-out into
/// one queue entry per frame must not change delivery or isolation.
/// </summary>
public sealed class HotPathRegressionTests
{
    [Fact]
    public async Task ShouldKeepValueGivenPooledRepliesWhenReadingAnotherKey()
    {
        // Arrange
        await using var broker = new ScriptedBroker();
        await using var client = new FitzClient(new ClientConfig(broker.Url) { TransportFactory = _ => broker });
        broker.Replies[MessageTypes.KvBegin] = () => ScriptedBroker.Bytes((ref BinaryBufferWriter writer) =>
        {
            writer.WriteU8(0);
            writer.WriteU64(1);
        });
        var value = new byte[100_000];
        value.AsSpan().Fill(42);
        broker.Replies[MessageTypes.KvGet] = () => ScriptedBroker.Bytes((ref BinaryBufferWriter writer) =>
        {
            writer.WriteU8(0);
            writer.WriteU8(1);
            writer.WriteLengthPrefixed(value);
        });
        await client.ConnectAsync();
        await using var transaction = await client.Kv.BeginAsync("kv://prod/app/data", KvMode.ReadOnly);

        // Act
        var first = await transaction.GetAsync("first"u8.ToArray());
        value.AsSpan().Clear();
        var second = await transaction.GetAsync("second"u8.ToArray());

        // Assert
        Assert.Equal(-1, Assert.IsType<KvFound>(first.Value).Value.Span.IndexOfAnyExcept((byte)42));
        Assert.Equal(-1, Assert.IsType<KvFound>(second.Value).Value.Span.IndexOfAnyExcept((byte)0));
    }

    [Fact]
    public async Task ShouldCopyValueGivenReusableDelegateBufferWhenGettingValue()
    {
        // Arrange
        byte[] reply = [0, 1, 0, 0, 0, 1, 42];
        await using var transaction = new KvTransaction(
            (_, _, _) => ValueTask.FromResult<ReadOnlyMemory<byte>>(reply), "kv://prod/app/data", 1);

        // Act
        var result = await transaction.GetAsync("key"u8.ToArray());
        reply[^1] = 0;

        // Assert
        Assert.Equal([42], Assert.IsType<KvFound>(result.Value).Value.ToArray());
    }

    [Fact]
    public void ShouldCopySmallItemGivenLargePageWhenReadingTwoValues()
    {
        // Arrange
        var page = new byte[100_000];
        var reader = new BinaryBufferReader(page);

        // Act
        var small = reader.ReadPageItem(1, 2);
        var large = reader.ReadPageItem(99_999, 2);

        // Assert
        Assert.True(MemoryMarshal.TryGetArray(small, out var smallSegment));
        Assert.NotSame(page, smallSegment.Array);
        Assert.True(MemoryMarshal.TryGetArray(large, out var largeSegment));
        Assert.Same(page, largeSegment.Array);
        Assert.True(reader.IsEof);
    }

    [Fact]
    public async Task ShouldLeavePermitAvailableGivenCanceledCallerWhenGateIsFree()
    {
        // Arrange
        using var gate = new SemaphoreSlim(1, 1);
        using var caller = new CancellationTokenSource();
        await caller.CancelAsync();

        // Act
        var enter = () => gate.TryEnterAsync(CancellationToken.None, caller.Token).AsTask();

        // Assert
        await Assert.ThrowsAnyAsync<OperationCanceledException>(enter);
        Assert.Equal(1, gate.CurrentCount);
    }

    [Fact]
    public void ShouldClearWrittenRegionGivenPooledFrameWhenDisposed()
    {
        // Arrange
        var buffer = ArrayPool<byte>.Shared.Rent(256);
        buffer.AsSpan().Fill(0xAB);
        var frame = PooledFrame.FromRentedBuffer(buffer, 64);

        // Act
        frame.Dispose();

        // Assert
        Assert.True(
            buffer.AsSpan(0, 64).IndexOfAnyExcept((byte)0) < 0,
            "PooledFrame must zero the bytes it exposed before returning the buffer to the pool.");
    }

    [Fact]
    public void ShouldClearWrittenRegionGivenBufferWriterWhenDisposed()
    {
        // Arrange
        var writer = new BinaryBufferWriter();
        writer.WriteU64(0xDEADBEEFCAFEF00D);
        writer.WriteString("kv://realm/app/users");
        var written = writer.WrittenCount;
        var rented = writer.WrittenMemory;
        Assert.True(MemoryMarshal.TryGetArray(rented, out var segment));
        var backing = segment.Array!;

        // Act
        writer.Dispose();

        // Assert
        Assert.True(
            backing.AsSpan(0, written).IndexOfAnyExcept((byte)0) < 0,
            "BinaryBufferWriter must zero the bytes it wrote before returning the buffer to the pool.");
    }

    [Fact]
    public async Task ShouldDeliverToEverySubscriberGivenManyHandlersWhenOneNotificationDispatched()
    {
        // Arrange
        const int subscribers = 32;
        using var mux = new Multiplexer();
        mux.SetConnected();
        var countdown = new CountdownEvent(subscribers);
        var registrations = new List<IDisposable>();

        for (var i = 0; i < subscribers; i++)
        {
            registrations.Add(mux.RegisterNotificationHandler(
                MessageTypes.NoticeNotify,
                _ => countdown.Signal()));
        }

        // Act

        mux.DispatchNotification(MessageTypes.NoticeNotify, new byte[] { 0x1, 0x2 });

        // Assert
        Assert.True(await Task.Run(() => countdown.Wait(TimeSpan.FromSeconds(10))));

        foreach (var registration in registrations)
        {
            registration.Dispose();
        }


        countdown.Dispose();
    }

    [Fact]
    public async Task ShouldInvokeRemainingSubscribersGivenThrowingHandlerWhenNotificationDispatched()
    {
        // Arrange
        var reported = new TaskCompletionSource<Exception>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var mux = new Multiplexer(onDispatchError: (ex, _) => reported.TrySetResult(ex));
        mux.SetConnected();
        var afterThrowing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        using var throwing = mux.RegisterNotificationHandler(
            MessageTypes.NoticeNotify,
            _ => throw new InvalidOperationException("handler failed"));
        using var healthy = mux.RegisterNotificationHandler(
            MessageTypes.NoticeNotify,
            _ => afterThrowing.TrySetResult());

        // Act
        mux.DispatchNotification(MessageTypes.NoticeNotify, new byte[] { 0x7 });

        // Assert
        await afterThrowing.Task.WaitAsync(TimeSpan.FromSeconds(10));
        var failure = await reported.Task.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal("handler failed", failure.Message);
    }

    [Fact]
    public async Task ShouldStopDeliveryGivenUnregisteredHandlerWhenLaterNotificationDispatched()
    {
        // Arrange
        using var mux = new Multiplexer();
        mux.SetConnected();
        var removedCalls = 0;
        var kept = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var removed = mux.RegisterNotificationHandler(
            MessageTypes.NoticeNotify,
            _ => Interlocked.Increment(ref removedCalls));
        using var survivor = mux.RegisterNotificationHandler(
            MessageTypes.NoticeNotify,
            _ => kept.TrySetResult());

        // Act
        removed.Dispose();
        mux.DispatchNotification(MessageTypes.NoticeNotify, new byte[] { 0x3 });

        // Assert
        await kept.Task.WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal(0, Volatile.Read(ref removedCalls));
    }

    [Fact]
    public async Task ShouldServeSecondRequestGivenSameMessageTypeWhenFirstCompleted()
    {
        // Arrange
        using var mux = new Multiplexer();
        mux.SetConnected();

        // Act
        var first = mux.RequestAsync(
            MessageTypes.KvGet,
            [0x1],
            (_, _) => Task.CompletedTask,
            TimeSpan.FromSeconds(5),
            correlationId: 1);
        mux.DispatchCorrelated(1, new byte[] { 0xA });
        var firstResponse = await first.WaitAsync(TimeSpan.FromSeconds(10));

        var second = mux.RequestAsync(
            MessageTypes.KvGet,
            [0x2],
            (_, _) => Task.CompletedTask,
            TimeSpan.FromSeconds(5),
            correlationId: 1);
        mux.DispatchCorrelated(1, new byte[] { 0xB });
        var secondResponse = await second.WaitAsync(TimeSpan.FromSeconds(10));

        // Assert
        Assert.Equal([0xA], firstResponse);
        Assert.Equal([0xB], secondResponse);
    }
}
