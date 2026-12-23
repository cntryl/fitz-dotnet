using Cntryl.Fitz.Testing;

namespace Cntryl.Fitz.Extensions.Tests;

public sealed class KvDirectoryKeyLengthTests
{
    const string Route = "kv://test/widgets/tenant1";

    // A cursor holds 21 bytes besides the key, so these options leave room for a 107-byte key.
    static readonly KvDirectoryOptions ShortCursors = new() { MaximumCursorBytes = 128 };

    // The by_name key is 44 bytes plus the name; the primary key of a named widget is 15 plus the name.
    const int LongestIndexedName = 63;
    const int LongestIdentityName = 92;

    static readonly KvDirectoryIndex<Widget> ByName = new("by_name", 1, static widget => [widget.Name]);
    static readonly KvDirectoryIndex<Widget> ByPriority = new("by_priority", 1, static widget => [widget.Priority]);
    static readonly KvDirectory<Widget, Guid> Indexed = CreateIndexed(ShortCursors, ByName);
    static readonly KvDirectory<Widget, string> Named = CreateNamed(ShortCursors);

    [Theory]
    [InlineData("insert")]
    [InlineData("replace")]
    [InlineData("upsert")]
    public async Task ShouldSendNothingGivenIndexKeyTooLongForCursorWhenWriting(string write)
    {
        // Arrange
        var client = new InMemoryKvClient();
        var stored = new Widget(Guid.NewGuid(), "Alpha", 1);
        var tooLong = stored with { Name = new string('x', LongestIndexedName + 1) };
        await using var transaction = await client.BeginAsync(Route);
        client.ClearOperations();

        // Act
        var act = () => write switch
        {
            "insert" => Indexed.InsertAsync(transaction, tooLong).AsTask(),
            "replace" => Indexed.ReplaceAsync(transaction, stored, tooLong).AsTask(),
            _ => Indexed.UpsertAsync(transaction, tooLong).AsTask(),
        };

        // Assert
        var error = await Assert.ThrowsAsync<InvalidOperationException>(act);
        Assert.Contains("'by_name'", error.Message, StringComparison.Ordinal);
        Assert.Contains("MaximumCursorBytes", error.Message, StringComparison.Ordinal);
        Assert.Empty(client.Operations);
    }

    [Theory]
    [InlineData("insert")]
    [InlineData("upsert")]
    public async Task ShouldSendNothingGivenPrimaryKeyTooLongForCursorWhenWriting(string write)
    {
        // Arrange
        var client = new InMemoryKvClient();
        var tooLong = new Widget(Guid.NewGuid(), new string('x', LongestIdentityName + 1), 1);
        await using var transaction = await client.BeginAsync(Route);
        client.ClearOperations();

        // Act
        var act = () => write == "insert"
            ? Named.InsertAsync(transaction, tooLong).AsTask()
            : Named.UpsertAsync(transaction, tooLong).AsTask();

        // Assert
        var error = await Assert.ThrowsAsync<InvalidOperationException>(act);
        Assert.Contains("MaximumCursorBytes", error.Message, StringComparison.Ordinal);
        Assert.Empty(client.Operations);
    }

    [Fact]
    public async Task ShouldPageEveryRowGivenLongestKeysThatFitACursor()
    {
        // Arrange
        var client = new InMemoryKvClient();
        var first = new Widget(Guid.NewGuid(), new string('x', LongestIndexedName), 1);
        var second = new Widget(Guid.NewGuid(), new string('y', LongestIndexedName), 1);
        var firstNamed = new Widget(Guid.NewGuid(), new string('x', LongestIdentityName), 1);
        var secondNamed = new Widget(Guid.NewGuid(), new string('y', LongestIdentityName), 1);
        await using var indexed = await client.BeginAsync(Route);
        await Indexed.InsertAsync(indexed, first);
        await Indexed.InsertAsync(indexed, second);
        await using var named = await client.BeginAsync("kv://test/widgets/tenant2");
        await Named.InsertAsync(named, firstNamed);
        await Named.InsertAsync(named, secondNamed);

        // Act
        var indexPage = await Indexed.QueryAsync(indexed, ByName.Query().Take(1));
        var nextIndexPage = await Indexed.QueryAsync(indexed, ByName.Query().Take(1).After(indexPage.NextCursor));
        var primaryPage = await Named.QueryPrimaryAsync(named, limit: 1);
        var nextPrimaryPage = await Named.QueryPrimaryAsync(named, limit: 1, cursor: primaryPage.NextCursor);

        // Assert
        Assert.Equal([first, second], indexPage.Items.Concat(nextIndexPage.Items));
        Assert.Equal([firstNamed, secondNamed], primaryPage.Items.Concat(nextPrimaryPage.Items));
    }

    [Theory]
    [InlineData("delete")]
    [InlineData("replace")]
    [InlineData("upsert")]
    public async Task ShouldRemoveOldRowsGivenStoredKeyTooLongForCursor(string write)
    {
        // Arrange
        var client = new InMemoryKvClient();
        var stored = new Widget(Guid.NewGuid(), new string('x', LongestIndexedName + 1), 1);
        var shorter = stored with { Name = "Alpha" };
        await using var transaction = await client.BeginAsync(Route);
        await CreateIndexed(new KvDirectoryOptions(), ByName).InsertAsync(transaction, stored);

        // Act
        await (write switch
        {
            "delete" => Indexed.DeleteAsync(transaction, stored).AsTask(),
            "replace" => Indexed.ReplaceAsync(transaction, stored, shorter).AsTask(),
            _ => Indexed.UpsertAsync(transaction, shorter).AsTask(),
        });

        // Assert
        Widget[] expected = write == "delete" ? [] : [shorter];
        Assert.Equal(expected, (await Indexed.QueryAsync(transaction, ByName.Query())).Items);
    }

    [Fact]
    public async Task ShouldNotCommitBackfillGivenPageThatCannotProduceItsCursor()
    {
        // Arrange
        var client = new InMemoryKvClient();
        await using (var transaction = await client.BeginAsync(Route))
        {
            var original = CreateNamed(new KvDirectoryOptions());
            await original.InsertAsync(
                transaction, new Widget(Guid.NewGuid(), new string('x', LongestIdentityName + 1), 1));
            await original.InsertAsync(transaction, new Widget(Guid.NewGuid(), "y", 1));
            await transaction.CommitAsync(KvDurability.Sync);
        }
        client.ClearOperations();
        var upgraded = CreateNamed(ShortCursors, ByPriority);

        // Act
        var backfill = () => upgraded.BackfillAsync(
            client, Route, ByPriority, limit: 1, durability: KvDurability.Sync).AsTask();

        // Assert
        var error = await Assert.ThrowsAsync<InvalidOperationException>(backfill);
        Assert.Contains("MaximumCursorBytes", error.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(client.Operations, static operation => operation.Operation is KvTestOperation.Commit);
        Assert.Equal(2, client.Snapshot(Route).Count);
    }

    [Fact]
    public async Task ShouldNotCommitBackfillGivenIndexKeyTooLongForCursor()
    {
        // Arrange
        var client = new InMemoryKvClient();
        await using (var transaction = await client.BeginAsync(Route))
        {
            await CreateIndexed(new KvDirectoryOptions()).InsertAsync(
                transaction, new Widget(Guid.NewGuid(), new string('x', LongestIndexedName + 1), 1));
            await transaction.CommitAsync(KvDurability.Sync);
        }

        // Act
        var backfill = () => Indexed.BackfillAsync(
            client, Route, ByName, limit: 1, durability: KvDurability.Sync).AsTask();

        // Assert
        var error = await Assert.ThrowsAsync<InvalidOperationException>(backfill);
        Assert.Contains("'by_name'", error.Message, StringComparison.Ordinal);
        Assert.Single(client.Snapshot(Route));
    }

    static KvDirectory<Widget, Guid> CreateIndexed(KvDirectoryOptions options, params KvDirectoryIndex<Widget>[] indexes) =>
        new(
            "widgets", WidgetJsonContext.Default.Widget, static widget => widget.Id, static id => [id], indexes, options);

    static KvDirectory<Widget, string> CreateNamed(KvDirectoryOptions options, params KvDirectoryIndex<Widget>[] indexes) =>
        new(
            "widgets", WidgetJsonContext.Default.Widget, static widget => widget.Name, static name => [name], indexes,
            options);
}
