using Cntryl.Fitz.Connection;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class TcpBatchingTests
{
    static readonly TimeSpan Limit = TimeSpan.FromSeconds(10);
    static readonly Uri Url = new("tcp://localhost:4191");

    [Fact]
    public async Task ShouldReadOnceGivenThreeFramesWhenReceivingABurst()
    {
        // Arrange
        var stream = new CountingStream();
        stream.Write("\0\0\0\u0001a\0\0\0\0\0\0\0\u0002bc"u8);
        stream.Position = 0;
        await using var transport = new TcpTransport(stream, Url, Limit, 1024);

        // Act
        using var first = await transport.ReceiveAsync();
        using var empty = await transport.ReceiveAsync();
        using var last = await transport.ReceiveAsync();

        // Assert
        Assert.Equal(1, stream.Reads);
        Assert.Equal("a"u8.ToArray(), first.Memory.ToArray());
        Assert.False(empty.IsClosed);
        Assert.Equal(0, empty.Length);
        Assert.Equal("bc"u8.ToArray(), last.Memory.ToArray());
    }

    [Fact]
    public async Task ShouldPreserveBoundariesGivenSplitPrefixWhenReadingLargeFrame()
    {
        // Arrange
        var stream = new CountingStream { ReadLimit = 7 };
        stream.Write("\0\0\0\u0001a\0\0"u8);
        stream.Write([0x80, 0]);
        var payload = new byte[32 * 1024];
        payload.AsSpan().Fill(42);
        stream.Write(payload);
        stream.Write("\0\0\0\u0001b"u8);
        stream.Position = 0;
        await using var transport = new TcpTransport(stream, Url, Limit, payload.Length);

        // Act
        using var first = await transport.ReceiveAsync();
        using var middle = await transport.ReceiveAsync();
        using var last = await transport.ReceiveAsync();

        // Assert
        Assert.Equal("a"u8.ToArray(), first.Memory.ToArray());
        Assert.Equal(payload, middle.Memory.ToArray());
        Assert.Equal("b"u8.ToArray(), last.Memory.ToArray());
    }

    [Fact]
    public async Task ShouldValidateEveryPrefixGivenBufferedFramesWhenSecondExceedsLimit()
    {
        // Arrange
        var stream = new CountingStream();
        stream.Write("\0\0\0\u0001a\0\0\0\u0002bc"u8);
        stream.Position = 0;
        await using var transport = new TcpTransport(stream, Url, Limit, 1);

        // Act
        using var first = await transport.ReceiveAsync();
        var second = transport.ReceiveAsync().AsTask();

        // Assert
        Assert.Equal("a"u8.ToArray(), first.Memory.ToArray());
        await Assert.ThrowsAsync<ProtocolException>(() => second);
        Assert.Equal(1, stream.Reads);
    }

    [Fact]
    public async Task ShouldCompleteFirstSendGivenQueuedFrameWhenNextPayloadCopyBlocks()
    {
        // Arrange
        var stream = new CountingStream();
        await using var transport = new TcpTransport(stream, Url, Limit, 1024);
        var copying = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var release = new ManualResetEventSlim();
        using var payload = new InterruptiblePayload(() =>
        {
            copying.SetResult();
            release.Wait(Limit);
        }, trigger: 1);
        var first = transport.SendAsync("a"u8.ToArray());
        var second = transport.SendAsync(payload.Bytes);

        // Act
        stream.Release.SetResult();
        Exception? firstError;

        try
        {
            await copying.Task.WaitAsync(Limit);
            firstError = await Record.ExceptionAsync(() => first.WaitAsync(TimeSpan.FromSeconds(1)));
        }
        finally
        {
            release.Set();
        }

        await Task.WhenAll(first, second).WaitAsync(Limit);

        // Assert
        Assert.Null(firstError);
        Assert.Equal(2, stream.Writes);
        Assert.Equal("\0\0\0\u0001a\0\0\0\u0001\u0001"u8.ToArray(), stream.ToArray());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ShouldCoalesceLiveFramesGivenStalledWriteWhenQueuedCallerCancels(bool cancelAfterCopy)
    {
        // Arrange
        var stream = new CountingStream();
        await using var transport = new TcpTransport(stream, Url, Limit, 1024);
        var tracked = (ITrackedTransport)transport;
        using var canceled = new CancellationTokenSource();
        using var started = new CancellationTokenSource();
        var skipped = new RecordingWriteObserver();
        var written = new RecordingWriteObserver(() =>
        {
            started.Cancel();

            // The batch has already copied all its frames when the first observer runs.
            if (cancelAfterCopy)
                canceled.Cancel();
        });
        var first = transport.SendAsync("a"u8.ToArray());
        var second = tracked.SendAsync("b"u8.ToArray(), written, CancellationToken.None, started.Token);
        var third = tracked.SendAsync("c"u8.ToArray(), skipped, CancellationToken.None, canceled.Token);
        var fourth = transport.SendAsync("d"u8.ToArray());

        // Act
        if (!cancelAfterCopy)
            await canceled.CancelAsync();

        stream.Release.SetResult();
        var error = await Record.ExceptionAsync(() => third.WaitAsync(Limit));
        await Task.WhenAll(first, second, fourth).WaitAsync(Limit);

        // Assert
        Assert.IsAssignableFrom<OperationCanceledException>(error);
        Assert.Equal(0, skipped.Starts);
        Assert.Equal(1, written.Starts);
        Assert.Equal(2, stream.Writes);
        Assert.Equal("\0\0\0\u0001a\0\0\0\u0001b\0\0\0\u0001d"u8.ToArray(), stream.ToArray());
    }

    [Fact]
    public async Task ShouldKeepSessionsSeparateGivenStalledWriteWhenQueuedTokensDiffer()
    {
        // Arrange
        var stream = new CountingStream();
        await using var transport = new TcpTransport(stream, Url, Limit, 1024);
        using var session = new CancellationTokenSource();
        var first = transport.SendAsync("a"u8.ToArray());
        var second = transport.SendAsync("b"u8.ToArray(), session.Token);
        var third = transport.SendAsync("c"u8.ToArray());

        // Act
        stream.Release.SetResult();
        await Task.WhenAll(first, second, third).WaitAsync(Limit);

        // Assert
        Assert.Equal(3, stream.Writes);
        Assert.Equal("\0\0\0\u0001a\0\0\0\u0001b\0\0\0\u0001c"u8.ToArray(), stream.ToArray());
    }

    [Fact]
    public async Task ShouldAbortConnectionGivenSessionCancellationWhenJoinedWriteStalls()
    {
        // Arrange
        var stream = new CountingStream { StallWrite = 2 };
        await using var transport = new TcpTransport(stream, Url, Limit, 1024);
        using var session = new CancellationTokenSource();
        var first = transport.SendAsync("a"u8.ToArray());
        var second = transport.SendAsync("b"u8.ToArray(), session.Token);
        var third = transport.SendAsync("c"u8.ToArray(), session.Token);
        stream.Release.SetResult();
        await stream.Stalled.Task.WaitAsync(Limit);

        // Act
        await session.CancelAsync();
        var secondError = await Record.ExceptionAsync(() => second);
        var thirdError = await Record.ExceptionAsync(() => third);
        var next = await Record.ExceptionAsync(() => transport.SendAsync("d"u8.ToArray()).WaitAsync(Limit));

        // Assert
        await first.WaitAsync(Limit);
        Assert.IsType<TransportSendCanceledException>(secondError);
        Assert.IsType<TransportSendCanceledException>(thirdError);
        Assert.True(FitzRequestOutcome.WasNotSent(Assert.IsType<ConnectionException>(next)));
        Assert.Equal(2, stream.Writes);
    }

    sealed class CountingStream : MemoryStream
    {
        internal int StallWrite { get; init; }
        internal TaskCompletionSource Stalled { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal int ReadLimit { get; init; } = int.MaxValue;
        internal int Reads { get; private set; }
        internal int Writes { get; private set; }

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            Reads++;
            return base.ReadAsync(buffer[..Math.Min(buffer.Length, ReadLimit)], cancellationToken);
        }

        public override async ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
        {
            Writes++;

            if (Writes == 1)
                await Release.Task.WaitAsync(cancellationToken);

            if (Writes == StallWrite)
            {
                Stalled.SetResult();
                await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
            }

            Write(buffer.Span);
        }
    }
}
