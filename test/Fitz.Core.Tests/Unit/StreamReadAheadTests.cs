using Cntryl.Fitz.Domains.Stream;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class StreamReadAheadTests
{
    const string GlobalSelector = "stream://**";
    static readonly TimeSpan Deadline = TimeSpan.FromSeconds(10);

    [Theory]
    [InlineData(StreamReadMode.Replay)]
    [InlineData(StreamReadMode.Follow)]
    public async Task ShouldRequestNextPageGivenConsumerStillHoldsFirstBatch(StreamReadMode mode)
    {
        // Arrange
        var broker = new PagedBroker((page, _) => page == 1
            ? Task.FromResult(StreamReplaySessionTests.Page(lastOffset: 40, more: true))
            : new TaskCompletionSource<byte[]>().Task);
        await using var stream = broker.CreateClient();
        await using var batches = stream.ReadAsync(GlobalSelector, 0, mode).GetAsyncEnumerator();

        // Act
        var moved = await batches.MoveNextAsync().AsTask().WaitAsync(Deadline);

        // Assert
        Assert.True(moved);
        Assert.Equal(41UL, batches.Current.NextOffset);
        Assert.Equal(new ulong[] { 0, 41 }, broker.Offsets);
    }

    [Fact]
    public async Task ShouldStayOnePageAheadGivenEveryPageIsAnsweredAtOnce()
    {
        // Arrange
        var broker = new PagedBroker((page, _) =>
            Task.FromResult(StreamReplaySessionTests.Page(lastOffset: (ulong)page * 10, more: page < 4)));
        await using var stream = broker.CreateClient();
        await using var batches = stream.ReadAsync(GlobalSelector, 0, StreamReadMode.Replay).GetAsyncEnumerator();
        var sentWhileHolding = new List<int>();
        var nextOffsets = new List<ulong>();

        // Act
        while (await batches.MoveNextAsync())
        {
            sentWhileHolding.Add(broker.Offsets.Count);
            nextOffsets.Add(batches.Current.NextOffset);
        }

        // Assert
        Assert.Equal(new[] { 2, 3, 4, 4 }, sentWhileHolding);
        Assert.Equal(new ulong[] { 11, 21, 31, 41 }, nextOffsets);
    }

    [Theory]
    [InlineData(StreamReadMode.Replay)]
    [InlineData(StreamReadMode.Follow)]
    public async Task ShouldCancelPageReadAheadGivenConsumerStopsEarly(StreamReadMode mode)
    {
        // Arrange
        var canceled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var broker = new PagedBroker((page, ct) =>
        {
            if (page == 1)
                return Task.FromResult(StreamReplaySessionTests.Page(lastOffset: 40, more: true));

            // Never answers, so a consumer that stops must not wait for this read.
            _ = ct.Register(() => canceled.TrySetResult());
            return new TaskCompletionSource<byte[]>().Task;
        });
        await using var stream = broker.CreateClient();
        var batches = stream.ReadAsync(GlobalSelector, 0, mode).GetAsyncEnumerator();
        Assert.True(await batches.MoveNextAsync().AsTask().WaitAsync(Deadline));

        // Act
        await batches.DisposeAsync().AsTask().WaitAsync(Deadline);
        await canceled.Task.WaitAsync(Deadline);

        // Assert
        Assert.Equal(2, broker.Offsets.Count);
    }

    [Fact]
    public async Task ShouldYieldPageBeforeFailureGivenPageReadAheadFails()
    {
        // Arrange
        var broker = new PagedBroker((page, _) => page == 1
            ? Task.FromResult(StreamReplaySessionTests.Page(lastOffset: 40, more: true))
            : Task.FromException<byte[]>(new IOException("page 2 failed")));
        await using var stream = broker.CreateClient();
        await using var batches = stream.ReadAsync(GlobalSelector, 0, StreamReadMode.Replay).GetAsyncEnumerator();

        // Act
        var moved = await batches.MoveNextAsync();
        var sentWhileHolding = broker.Offsets.Count;
        var error = await Record.ExceptionAsync(() => batches.MoveNextAsync().AsTask());

        // Assert
        Assert.True(moved);
        Assert.Equal(2, sentWhileHolding);
        Assert.Equal("page 2 failed", Assert.IsType<IOException>(error).Message);
    }

    // Answers READ by page number and records the offset each READ asked for.
    sealed class PagedBroker(Func<int, CancellationToken, Task<byte[]>> answer)
    {
        internal List<ulong> Offsets { get; } = [];

        internal StreamClient CreateClient() => new(RequestAsync, (_, _) => new TestRegistration());

        Task<byte[]> RequestAsync(ushort type, byte[] payload, CancellationToken ct)
        {
            if (type == MessageTypes.StreamSubscribe)
                return Task.FromResult<byte[]>([0, 1, 0, 0, 0, 0, 0, 0, 0, 7]);

            if (type == MessageTypes.StreamUnsubscribe)
                return Task.FromResult<byte[]>([0]);

            var request = new BinaryBufferReader(payload);
            request.ReadString();
            Offsets.Add(request.ReadU64());
            return answer(Offsets.Count, ct);
        }
    }
}
