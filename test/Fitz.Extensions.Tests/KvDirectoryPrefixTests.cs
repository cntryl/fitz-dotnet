using Cntryl.Fitz.Testing;
using Cntryl.Keys;

namespace Cntryl.Fitz.Extensions.Tests;

public sealed class KvDirectoryPrefixTests
{
    const string Route = "kv://test/widgets/tenant1";

    // Cursors of the query "by_tag, prefix REVIEW, ascending" in the format 4.7.0 issues. The first
    // stopped on widget 1 tagged REVIEW, the second on widget 2 tagged REVIEWER.
    const string CursorOnMatchingRow =
        "AfIpJv82X6bkEzxqvLvvggEAAAAxd2lkZ2V0cwBpbmRleABieV90YWcAAAAAAQBSRVZJRVcAAAAAAQAAAAAAAAAAAAAAAA==";
    const string CursorOnLongerValue =
        "AfIpJv82X6bkEzxqvLvvggEAAAAzd2lkZ2V0cwBpbmRleABieV90YWcAAAAAAQBSRVZJRVdFUgAAAAACAAAAAAAAAAAAAAAA";

    static readonly KvDirectoryIndex<Widget> ByTag = KvDirectoryIndex.Many<Widget>(
        "by_tag", 1, static widget => widget.Tags!.Select(static tag => new LexKeyPart[] { tag }).ToArray());
    static readonly KvDirectoryIndex<Widget> ByBytes = KvDirectoryIndex.Many<Widget>(
        "by_bytes", 1, static widget => widget.Tags!
            .Select(static tag => new LexKeyPart[] { Convert.FromHexString(tag) }).ToArray());
    static readonly KvDirectoryIndex<Widget> ByPriorityName = new(
        "by_priority_name", 1, static widget => [widget.Priority, widget.Name]);
    static readonly KvDirectoryIndex<Widget> ByPriority = new(
        "by_priority", 1, static widget => [widget.Priority]);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ShouldReturnOneRowGivenAnotherValueStartsWithThePrefix(bool descending)
    {
        // Arrange
        var client = new InMemoryKvClient();
        var directory = Create(ByTag);
        await InsertAsync(client, directory, Tagged(1, "REVIEW"), Tagged(2, "REVIEWER"));

        // Act
        var page = await directory.QueryAsync(client, Route, Ordered(ByTag, descending).WithPrefix(["REVIEW"]));

        // Assert
        Assert.Equal(["REVIEW"], page.Items.Select(static widget => widget.Name));
        Assert.Null(page.NextCursor);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ShouldReturnOnlyWholePartMatchesGivenPrefixWhenWalkingEveryPage(bool descending)
    {
        // Arrange
        var client = new InMemoryKvClient(new InMemoryKvClientOptions { ScanPageSize = 1 });
        var directory = Create(ByTag);
        await InsertAsync(
            client, directory,
            Tagged(1, "REVIEW"), Tagged(2, "REVIEWER"), Tagged(3, "REVIEW"), Tagged(4, "REVIEWS"), Tagged(5, "REVIEW"));
        int[] expected = descending ? [5, 3, 1] : [1, 3, 5];
        var ids = new List<Guid>();
        string? cursor = null;

        // Act
        do
        {
            var page = await directory.QueryAsync(
                client, Route, Ordered(ByTag, descending).WithPrefix(["REVIEW"]).Take(1).After(cursor));
            ids.AddRange(page.Items.Select(static widget => widget.Id));
            cursor = page.NextCursor;
        }
        while (cursor is not null);

        // Assert
        Assert.Equal(expected.Select(Id), ids);
    }

    // The second value is the prefix followed by this character. U+0001 is the closest byte to the
    // separator, U+0301 and U+672C are encoded as several bytes, and U+FFFF is the highest one.
    [Theory]
    [InlineData("a", 0x0001)]
    [InlineData("a", 0x0020)]
    [InlineData("a", 0xFFFF)]
    [InlineData("", 0x0001)]
    [InlineData("", 0x0061)]
    [InlineData("e", 0x0301)]
    [InlineData("日", 0x672C)]
    public async Task ShouldMatchWholeStringPartGivenNeighbouringValue(string prefix, int suffix)
    {
        // Arrange
        var client = new InMemoryKvClient();
        var directory = Create(ByTag);
        await InsertAsync(client, directory, Tagged(1, prefix), Tagged(2, prefix + (char)suffix));

        // Act
        var forward = await directory.QueryAsync(client, Route, ByTag.Query().WithPrefix([prefix]));
        var reverse = await directory.QueryAsync(client, Route, ByTag.Query().WithPrefix([prefix]).Descending());

        // Assert
        Assert.Equal([Id(1)], forward.Items.Select(static widget => widget.Id));
        Assert.Equal([Id(1)], reverse.Items.Select(static widget => widget.Id));
    }

    [Theory]
    [InlineData("FF", "FF01")]
    [InlineData("FF", "FFFF")]
    [InlineData("01", "0101")]
    [InlineData("00", "0001")]
    [InlineData("", "01")]
    [InlineData("", "FF")]
    public async Task ShouldMatchWholeByteArrayPartGivenNeighbouringValue(string prefix, string neighbour)
    {
        // Arrange
        var client = new InMemoryKvClient();
        var directory = Create(ByBytes);
        await InsertAsync(client, directory, Tagged(1, prefix), Tagged(2, neighbour));
        LexKeyPart part = Convert.FromHexString(prefix);

        // Act
        var forward = await directory.QueryAsync(client, Route, ByBytes.Query().WithPrefix(part));
        var reverse = await directory.QueryAsync(client, Route, ByBytes.Query().WithPrefix(part).Descending());

        // Assert
        Assert.Equal([Id(1)], forward.Items.Select(static widget => widget.Id));
        Assert.Equal([Id(1)], reverse.Items.Select(static widget => widget.Id));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ShouldMatchEveryPartGivenMultiPartPrefix(bool descending)
    {
        // Arrange
        var client = new InMemoryKvClient();
        var directory = Create(ByPriorityName);
        await InsertAsync(
            client, directory,
            new Widget(Id(1), "AB", 1), new Widget(Id(2), "ABC", 1), new Widget(Id(3), "AB", 2));
        int[] samePriority = descending ? [2, 1] : [1, 2];

        // Act
        var both = await directory.QueryAsync(
            client, Route, Ordered(ByPriorityName, descending).WithPrefix([1, "AB"]));
        var first = await directory.QueryAsync(client, Route, Ordered(ByPriorityName, descending).WithPrefix([1]));

        // Assert
        Assert.Equal([Id(1)], both.Items.Select(static widget => widget.Id));
        Assert.Equal(samePriority.Select(Id), first.Items.Select(static widget => widget.Id));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ShouldReturnEveryRowGivenNoPrefix(bool descending)
    {
        // Arrange
        var client = new InMemoryKvClient();
        var directory = Create(ByBytes);
        await InsertAsync(client, directory, Tagged(1, ""), Tagged(2, "01"), Tagged(3, "FF"), Tagged(4, "FFFF"));
        int[] expected = descending ? [4, 3, 2, 1] : [1, 2, 3, 4];

        // Act
        var page = await directory.QueryAsync(client, Route, Ordered(ByBytes, descending));

        // Assert
        Assert.Equal(expected.Select(Id), page.Items.Select(static widget => widget.Id));
    }

    // The key of the row with the empty identity ends at the separator, so it is the first key in range.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ShouldReturnRowWithEmptyIdentityGivenPrefixCoversTheIndexKey(bool descending)
    {
        // Arrange
        var client = new InMemoryKvClient();
        var directory = new KvDirectory<Widget, string>(
            "widgets",
            WidgetJsonContext.Default.Widget,
            static widget => widget.Name,
            static name => [name],
            [ByPriority]);
        await using var transaction = await client.BeginAsync(Route);
        await directory.InsertAsync(transaction, new Widget(Id(1), "", 1));
        await directory.InsertAsync(transaction, new Widget(Id(2), "a", 1));
        int[] expected = descending ? [2, 1] : [1, 2];

        // Act
        var page = await directory.QueryAsync(transaction, Ordered(ByPriority, descending).WithPrefix([1]));

        // Assert
        Assert.Equal(expected.Select(Id), page.Items.Select(static widget => widget.Id));
    }

    [Fact]
    public async Task ShouldResumeGivenEarlierCursorOnMatchingRow()
    {
        // Arrange
        var client = new InMemoryKvClient();
        var directory = Create(ByTag);
        await InsertAsync(client, directory, Tagged(1, "REVIEW"), Tagged(3, "REVIEW"), Tagged(5, "REVIEW"));

        // Act
        var page = await directory.QueryAsync(
            client, Route, ByTag.Query().WithPrefix(["REVIEW"]).After(CursorOnMatchingRow));

        // Assert
        Assert.Equal([Id(3), Id(5)], page.Items.Select(static widget => widget.Id));
    }

    [Fact]
    public async Task ShouldRejectAsInvalidGivenEarlierCursorOnLongerValue()
    {
        // Arrange
        var client = new InMemoryKvClient();
        var directory = Create(ByTag);

        // Act
        var query = () => directory.QueryAsync(
            client, Route, ByTag.Query().WithPrefix(["REVIEW"]).After(CursorOnLongerValue)).AsTask();

        // Assert
        var error = await Assert.ThrowsAsync<KvDirectoryQueryException>(query);
        Assert.Equal(KvDirectoryQueryError.InvalidCursor, error.Kind);
    }

    static Guid Id(int value) => new(value, 0, 0, [0, 0, 0, 0, 0, 0, 0, 0]);

    static Widget Tagged(int id, string tag) => new(Id(id), tag, 1, [tag]);

    static KvDirectoryQuery<Widget> Ordered(KvDirectoryIndex<Widget> index, bool descending) =>
        descending ? index.Query().Descending() : index.Query();

    static KvDirectory<Widget, Guid> Create(KvDirectoryIndex<Widget> index) =>
        new("widgets", WidgetJsonContext.Default.Widget, static widget => widget.Id, static id => [id], [index]);

    static async Task InsertAsync(
        InMemoryKvClient client,
        KvDirectory<Widget, Guid> directory,
        params Widget[] widgets
    )
    {
        await using var transaction = await client.BeginAsync(Route);

        foreach (var widget in widgets)
            await directory.InsertAsync(transaction, widget);

        await transaction.CommitAsync(KvDurability.Sync);
    }
}
