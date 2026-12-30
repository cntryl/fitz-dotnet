using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class KvBatchWindowTests
{
    const string Route = "kv://prod/app/data";
    static readonly TimeSpan Deadline = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task ShouldRequestFewerKeysGivenPartialReplyWhenManyKeysRemain()
    {
        // Arrange
        const int keyCount = 300;
        const int repliesPerPage = 10;
        await using var broker = new BatchBroker(repliesPerPage);
        await using var client = broker.CreateClient();
        await client.ConnectAsync();

        // Act
        var results = await client.Kv.GetBatchAsync(Keys(keyCount)).WaitAsync(Deadline);

        // Assert
        AssertInOrder(results, keyCount);
        Assert.Equal(keyCount, broker.RequestedCounts[0]);
        Assert.InRange(broker.RequestedCounts[1], 1, 2 * repliesPerPage);
        Assert.InRange(broker.RequestedCounts.Sum(), keyCount, 3 * keyCount);
    }

    [Fact]
    public async Task ShouldSendFullBatchesGivenCompleteRepliesWhenKeysExceedOneBatch()
    {
        // Arrange
        await using var broker = new BatchBroker(repliesPerPage: 1024);
        await using var client = broker.CreateClient();
        await client.ConnectAsync();

        // Act
        var results = await client.Kv.GetBatchAsync(Keys(1500)).WaitAsync(Deadline);

        // Assert
        AssertInOrder(results, 1500);
        Assert.Equal([1024, 476], broker.RequestedCounts);
    }

    static KvGetBatchRequest[] Keys(int count) =>
        [.. Enumerable.Range(0, count).Select(index => new KvGetBatchRequest(Route, Key(index)))];

    static byte[] Key(int index) => [(byte)(index >> 8), (byte)index];

    static void AssertInOrder(IReadOnlyList<KvGetResult> results, int count)
    {
        Assert.Equal(count, results.Count);

        for (var index = 0; index < count; index++)
            Assert.Equal(Key(index), Assert.IsType<KvFound>(results[index].Value).Value.ToArray());
    }

    // Finds every key, with the key itself as its value, but fits only so many in one reply.
    sealed class BatchBroker : IAsyncDisposable
    {
        readonly ScriptedBroker _broker = new();
        readonly int _repliesPerPage;

        internal BatchBroker(int repliesPerPage)
        {
            _repliesPerPage = repliesPerPage;
            _broker.Replies[MessageTypes.KvGetBatch] = Reply;
        }

        internal List<int> RequestedCounts { get; } = [];

        internal FitzClient CreateClient() => new(new ClientConfig(_broker.Url) { TransportFactory = _ => _broker });

        public ValueTask DisposeAsync() => _broker.DisposeAsync();

        byte[] Reply()
        {
            var request = new BinaryBufferReader(_broker.Requests.Last().Payload);
            var count = (int)request.ReadU32();
            RequestedCounts.Add(count);
            var returned = Math.Min(count, _repliesPerPage);
            return ScriptedBroker.Bytes((ref BinaryBufferWriter reply) =>
            {
                reply.WriteU8(0);
                reply.WriteU32((uint)returned);

                for (var index = 0; index < returned; index++)
                {
                    request.ReadString();
                    reply.WriteU8(1);
                    reply.WriteLengthPrefixed(request.ReadBytes(request.ReadU32()));
                }
            });
        }
    }
}
