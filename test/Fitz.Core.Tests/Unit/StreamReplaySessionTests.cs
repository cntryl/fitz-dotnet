using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Domains.Stream;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

/// <summary>
/// A replay cursor is only valid on the broker process that issued it, so a replay that outlives
/// its session has to continue with a new snapshot.
/// </summary>
public sealed class StreamReplaySessionTests
{
    const string GlobalSelector = "stream://**";
    const ulong Watermark = 99;
    static readonly TimeSpan Deadline = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task ShouldContinueWithNewSnapshotGivenReconnectBetweenReplayPages()
    {
        // Arrange
        await using var first = new TestQueuedTransport();
        await using var second = new TestQueuedTransport();
        first.QueueResponse(MessageTypes.StreamRead, Page(lastOffset: 40, more: true, fingerprint: 67));
        second.QueueResponse(MessageTypes.StreamRead, Page(lastOffset: 50, more: true, fingerprint: 68));
        second.QueueResponse(MessageTypes.StreamRead, Page(lastOffset: 60, more: false, fingerprint: 69));
        await using var connection = Connect(first, second);
        await using var stream = new StreamClient(connection);
        using var deadline = new CancellationTokenSource(Deadline);
        await connection.ConnectAsync(deadline.Token);
        await using var replay = stream.ReadAsync(GlobalSelector, 0, StreamReadMode.Replay, ct: deadline.Token).GetAsyncEnumerator(deadline.Token);
        Assert.True(await replay.MoveNextAsync());
        List<StreamReadBatch> batches = [replay.Current];

        // Act
        first.QueueClosed();

        while (await replay.MoveNextAsync())
            batches.Add(replay.Current);

        // Assert
        Assert.Equal([0UL, 41UL, 51UL], batches.Select(batch => batch.FromOffset));
        Assert.Equal([41UL, 51UL, 61UL], batches.Select(batch => batch.NextOffset));
        Assert.Equal([false, false, true], batches.Select(batch => batch.CaughtUp));
        Assert.Equal(new ReadRequest[] { new(41, null, null), new(51, 68, Watermark) }, Reads(second));
    }

    [Fact]
    public async Task ShouldReadPageAgainGivenItsSessionEndedWhenConsumerReachesPageReadAhead()
    {
        // Arrange
        await using var first = new TestQueuedTransport();
        await using var second = new TestQueuedTransport();
        var sent = new SentFrameReader(first);
        first.QueueResponse(MessageTypes.StreamRead, Page(lastOffset: 40, more: true, fingerprint: 67));
        first.QueueResponse(MessageTypes.StreamRead, Page(lastOffset: 50, more: true, fingerprint: 67));
        second.QueueResponse(MessageTypes.StreamRead, Page(lastOffset: 60, more: false, fingerprint: 68));
        await using var connection = Connect(first, second);
        await using var stream = new StreamClient(connection);
        await connection.ConnectAsync();
        var lost = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var listening = connection.OnDisconnect(() => lost.TrySetResult());
        using var deadline = new CancellationTokenSource(Deadline);
        await using var replay = stream.ReadAsync(GlobalSelector, 0, StreamReadMode.Replay, ct: deadline.Token).GetAsyncEnumerator(deadline.Token);
        Assert.True(await replay.MoveNextAsync());
        await sent.NextAsync(MessageTypes.StreamRead);
        await sent.NextAsync(MessageTypes.StreamRead);

        // Act
        first.QueueClosed();
        await lost.Task.WaitAsync(Deadline);
        Assert.True(await replay.MoveNextAsync());
        var batch = replay.Current;

        // Assert
        Assert.Equal(41UL, batch.FromOffset);
        Assert.Equal(61UL, batch.NextOffset);
        Assert.True(batch.CaughtUp);
        Assert.False(await replay.MoveNextAsync());
        Assert.Equal(new ReadRequest[] { new(41, null, null) }, Reads(second));
    }

    [Fact]
    public async Task ShouldFailGivenClosedConnectionBetweenReplayPages()
    {
        // Arrange
        await using var transport = new TestQueuedTransport();
        transport.QueueResponse(MessageTypes.StreamRead, Page(lastOffset: 40, more: true, fingerprint: 67));
        await using var connection = Connect(transport);
        await using var stream = new StreamClient(connection);
        await connection.ConnectAsync();
        await using var replay = stream.ReadAsync(GlobalSelector, 0, StreamReadMode.Replay).GetAsyncEnumerator();
        Assert.True(await replay.MoveNextAsync());

        // Act
        await connection.CloseAsync();
        var error = await Record.ExceptionAsync(() => replay.MoveNextAsync().AsTask().WaitAsync(Deadline));

        // Assert
        Assert.IsType<ConnectionException>(error);
    }

    static FitzConnection Connect(params TestQueuedTransport[] transports)
    {
        var attempts = 0;
        var config = new ClientConfig(transports[0].Url) { Reconnect = new ReconnectOptions(Backoff: TimeSpan.FromMilliseconds(1)) };
        return new FitzConnection(config, () => transports[Math.Min(attempts++, transports.Length - 1)]);
    }

    static ReadRequest[] Reads(TestQueuedTransport transport) =>
    [
        .. transport.SentFrames
            .Select(bytes => FrameCodec.DecodeStrict(bytes))
            .Where(frame => frame.MessageType == MessageTypes.StreamRead)
            .Select(frame => ReadRequest.Parse(frame.Payload)),
    ];

    internal static byte[] Page(ulong lastOffset, bool more, ulong fingerprint = 1, ulong watermark = Watermark)
    {
        using var page = new BinaryBufferWriter();
        page.WriteU32(0);
        page.WriteU64(lastOffset);

        // Area, realm and global offsets, each present.
        for (var axis = 0; axis < 3; axis++)
        {
            page.WriteU8(1);
            page.WriteU64(lastOffset);
        }

        page.WriteU8(more ? (byte)1 : (byte)0);
        page.WriteU8(1);
        page.WriteU64(fingerprint);
        page.WriteU8(1);
        page.WriteU64(watermark);

        using var response = new BinaryBufferWriter();
        response.WriteU8(0);
        response.WriteU8(0);
        response.WriteLengthPrefixed(page.WrittenSpan);
        return response.Build();
    }

    sealed record ReadRequest(ulong FromOffset, ulong? Fingerprint, ulong? Watermark)
    {
        internal static ReadRequest Parse(ReadOnlyMemory<byte> payload)
        {
            var request = new BinaryBufferReader(payload);
            request.ReadString();
            var fromOffset = request.ReadU64();
            request.ReadU64();
            Assert.Equal(new byte[2], request.ReadBytes(2));
            return new ReadRequest(
                fromOffset,
                StreamWireHelpers.ReadOptionalU64(ref request, "READ", "fingerprint"),
                StreamWireHelpers.ReadOptionalU64(ref request, "READ", "watermark"));
        }
    }
}
