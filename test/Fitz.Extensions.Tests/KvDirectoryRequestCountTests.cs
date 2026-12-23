using Cntryl.Fitz.Testing;
using Cntryl.Keys;

namespace Cntryl.Fitz.Extensions.Tests;

public sealed class KvDirectoryRequestCountTests
{
    const string Route = "kv://test/widgets/tenant1";

    static readonly KvDirectoryIndex<Widget> ByName = new("by_name", 1, static widget => [widget.Name]);
    static readonly KvDirectoryIndex<Widget> ByTag = KvDirectoryIndex.Many<Widget>(
        "by_tag", 1, static widget => widget.Tags!.Select(static tag => new LexKeyPart[] { tag }).ToArray());
    static readonly KvDirectory<Widget, Guid> Directory = new(
        "widgets", WidgetJsonContext.Default.Widget, static widget => widget.Id, static id => [id], [ByName, ByTag]);
    static readonly KvDirectory<Widget, Guid> Untagged = new(
        "widgets", WidgetJsonContext.Default.Widget, static widget => widget.Id, static id => [id], [ByName]);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ShouldSendNoDeleteGivenUnchangedIndexKeysWhenReplacing(bool upsert)
    {
        // Arrange
        var client = new InMemoryKvClient();
        var previous = new Widget(Guid.NewGuid(), "Alpha", 1, ["a", "b"]);
        // The tags are only reordered, so every index key stays the same.
        var current = previous with { Priority = 2, Tags = ["b", "a"] };
        await using var transaction = await client.BeginAsync(Route);
        await Directory.InsertAsync(transaction, previous);
        client.ClearOperations();

        // Act
        await WriteAsync(transaction, previous, current, upsert);

        // Assert
        Assert.Empty(DeletedKeys(client));
        Assert.Equal(2, Assert.Single(await QueryAsync(transaction, ByName.Query())).Priority);
        Assert.Equal([2, 2], (await QueryAsync(transaction, ByTag.Query())).Select(static widget => widget.Priority));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ShouldDeleteOnlyTheOldKeyGivenOneChangedIndexKeyWhenReplacing(bool upsert)
    {
        // Arrange
        var client = new InMemoryKvClient();
        var previous = new Widget(Guid.NewGuid(), "Alpha", 1, ["a", "b"]);
        var current = previous with { Tags = ["b", "c"] };
        await using var transaction = await client.BeginAsync(Route);
        await Directory.InsertAsync(transaction, previous);
        var before = await KeysAsync(transaction);
        client.ClearOperations();

        // Act
        await WriteAsync(transaction, previous, current, upsert);

        // Assert
        var deleted = DeletedKeys(client);
        var after = await KeysAsync(transaction);
        Assert.Single(deleted);
        Assert.Equal(before.Except(after), deleted);
        Assert.Equal(4, after.Length);
        Assert.Empty(await QueryAsync(transaction, ByTag.Query().WithPrefix(["a"])));
        Assert.Single(await QueryAsync(transaction, ByTag.Query().WithPrefix(["c"])));
    }

    [Fact]
    public async Task ShouldSendOneBatchAndNoBeginGivenBatchSupportWhenReadingOneEntity()
    {
        // Arrange
        var store = new InMemoryKvClient();
        var stored = new Widget(Guid.NewGuid(), "Alpha", 1);
        await StoreAsync(store, stored);
        var client = new BatchKvClient(store);

        // Act
        var found = await Untagged.GetAsync(client, Route, stored.Id);
        var missing = await Untagged.GetAsync(client, Route, Guid.NewGuid());

        // Assert
        Assert.Equal(stored, found);
        Assert.Null(missing);
        Assert.Equal([1, 1], client.BatchSizes);
        Assert.Equal(0, client.Begins);
    }

    [Fact]
    public async Task ShouldReadInOneTransactionGivenClientWithoutBatchSupport()
    {
        // Arrange
        var store = new InMemoryKvClient();
        var stored = new Widget(Guid.NewGuid(), "Alpha", 1);
        await StoreAsync(store, stored);
        var client = new TransactionKvClient(store);

        // Act
        var found = await Untagged.GetAsync(client, Route, stored.Id);

        // Assert
        Assert.Equal(stored, found);
        Assert.Equal(1, client.Begins);
    }

    static async Task WriteAsync(IKvTransaction transaction, Widget previous, Widget current, bool upsert)
    {
        if (upsert)
            await Directory.UpsertAsync(transaction, current);
        else
            await Directory.ReplaceAsync(transaction, previous, current);
    }

    static async Task StoreAsync(InMemoryKvClient client, Widget widget)
    {
        await using var transaction = await client.BeginAsync(Route);
        await Untagged.InsertAsync(transaction, widget);
        await transaction.CommitAsync(KvDurability.Sync);
    }

    static async Task<IReadOnlyList<Widget>> QueryAsync(IKvTransaction transaction, KvDirectoryQuery<Widget> query) =>
        (await Directory.QueryAsync(transaction, query)).Items;

    static async Task<string[]> KeysAsync(IKvTransaction transaction) =>
        [.. (await transaction.ScanAsync(new KvScanQuery())).Pairs
            .Select(static pair => Convert.ToHexString(pair.Key.Span))];

    static string[] DeletedKeys(InMemoryKvClient client) =>
        [.. client.Operations
            .Where(static operation => operation.Operation is KvTestOperation.Delete)
            .Select(static operation => Convert.ToHexString(operation.Key!.Value.Span))];

    // Leaves GetBatchAsync to the interface, as a client written before batch reads does.
    class TransactionKvClient(InMemoryKvClient store) : IKvClient
    {
        internal int Begins { get; private set; }

        public Task<IKvTransaction> BeginAsync(
            string route,
            KvMode mode = KvMode.ReadWrite,
            CancellationToken ct = default
        )
        {
            Begins++;
            return store.BeginAsync(route, mode, ct);
        }

        public Task<KvSubscription> SubscribeAsync(string pattern, CancellationToken ct = default) =>
            store.SubscribeAsync(pattern, ct);
    }

    sealed class BatchKvClient(InMemoryKvClient store) : TransactionKvClient(store), IKvClient
    {
        readonly InMemoryKvClient _store = store;

        internal List<int> BatchSizes { get; } = [];

        public Task<IReadOnlyList<KvGetResult>> GetBatchAsync(
            IReadOnlyList<KvGetBatchRequest> requests,
            CancellationToken ct = default
        )
        {
            BatchSizes.Add(requests.Count);
            return _store.GetBatchAsync(requests, ct);
        }
    }
}
