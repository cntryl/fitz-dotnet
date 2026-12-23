using Cntryl.Fitz.Testing;

namespace Cntryl.Fitz.Extensions.Tests;

public sealed class KvDirectoryIdentityTests
{
    const string Route = "kv://test/widgets/tenant1";

    static readonly KvDirectoryIndex<Widget> ByName = new("by_name", 1, static widget => [widget.Name]);

    // Every call to the identity selector returns a new array, and arrays compare by reference.
    static readonly KvDirectory<Widget, byte[]> Directory = new(
        "widgets",
        WidgetJsonContext.Default.Widget,
        static widget => widget.Id.ToByteArray(),
        static id => [id],
        [ByName]);

    [Fact]
    public async Task ShouldReplaceStoredEntityGivenByteArrayIdentityWhenUpsertingTwice()
    {
        // Arrange
        var client = new InMemoryKvClient();
        var before = new Widget(Guid.NewGuid(), "Before", 1);
        var after = before with { Name = "After" };
        await using var transaction = await client.BeginAsync(Route);
        await Directory.UpsertAsync(transaction, before);

        // Act
        await Directory.UpsertAsync(transaction, after);

        // Assert
        Assert.Equal(after, await Directory.GetAsync(transaction, after.Id.ToByteArray()));
        Assert.Equal([after], (await Directory.QueryAsync(transaction, ByName.Query())).Items);
    }

    [Fact]
    public async Task ShouldRejectReplacementGivenDifferentByteArrayIdentity()
    {
        // Arrange
        var client = new InMemoryKvClient();
        var stored = new Widget(Guid.NewGuid(), "Alpha", 1);
        await using var transaction = await client.BeginAsync(Route);
        await Directory.InsertAsync(transaction, stored);
        client.ClearOperations();

        // Act
        var replace = () => Directory.ReplaceAsync(
            transaction, stored, stored with { Id = Guid.NewGuid() }).AsTask();

        // Assert
        var error = await Assert.ThrowsAsync<ArgumentException>(replace);
        Assert.Equal("current", error.ParamName);
        Assert.Empty(client.Operations);
    }
}
