using Cntryl.Fitz.Domains.Schedule;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class ScheduleSelectorPagingTests
{
    // LIST orders entries by the bytes of their route, so "app-x" comes before "app/".
    static readonly string[][] Pages =
    [
        ["schedule://prod/app-x/a/run", "schedule://prod/app/a/run"],
        ["schedule://prod/app/b/run", "schedule://prod/apq/a/run"],
        ["schedule://stage/app/a/run"],
    ];

    [Theory]
    [InlineData("schedule://prod/app-x/a/run", 1, "schedule://prod/app-x/a/run")]
    [InlineData("schedule://prod/app/a/run", 1, "schedule://prod/app/a/run")]
    [InlineData("schedule://prod/app/*/run", 2, "schedule://prod/app/a/run schedule://prod/app/b/run")]
    [InlineData("schedule://prod/apq/*/run", 3, "schedule://prod/apq/a/run")]
    [InlineData("schedule://*/app/*/run", 3, "schedule://prod/app/a/run schedule://prod/app/b/run schedule://stage/app/a/run")]
    public async Task ShouldStopPagingGivenNoLaterRouteCanMatchWhenListingBySelector(string selector, int expectedLists, string expectedRoutes)
    {
        // Arrange
        var lists = 0;
        await using var schedule = new ScheduleClient((_, _, _) => Task.FromResult(Page(lists++)));

        // Act
        var entries = await schedule.ListBySelectorAsync(selector);

        // Assert
        Assert.Equal(expectedRoutes, string.Join(' ', entries.Select(entry => entry.Route)));
        Assert.Equal(expectedLists, lists);
    }

    [Fact]
    public async Task ShouldReadOnePageGivenEnumerationStoppedAfterFirstMatch()
    {
        // Arrange
        var lists = 0;
        await using var schedule = new ScheduleClient((_, _, _) => Task.FromResult(Page(lists++)));
        await using var entries = schedule.EnumerateBySelectorAsync("schedule://*/app/*/run").GetAsyncEnumerator();

        // Act
        var hasFirst = await entries.MoveNextAsync();

        // Assert
        Assert.True(hasFirst);
        Assert.Equal("schedule://prod/app/a/run", entries.Current.Route);
        Assert.Equal(1, lists);
    }

    [Fact]
    public async Task ShouldRejectPageGivenNonAdvancingRoutesWhenEnumeratingSelector()
    {
        // Arrange
        await using var schedule = new ScheduleClient((_, _, _) => Task.FromResult(Page(0)));
        await using var entries = schedule.EnumerateBySelectorAsync("schedule://*/app/*/run").GetAsyncEnumerator();
        Assert.True(await entries.MoveNextAsync());

        // Act
        var error = await Record.ExceptionAsync(async () => await entries.MoveNextAsync());

        // Assert
        Assert.Equal("LIST_INVALID_RESPONSE", Assert.IsType<ScheduleException>(error).Code);
    }

    [Fact]
    public async Task ShouldThrowGivenMoreThanTenThousandMatchesWhenCollectingSelector()
    {
        // Arrange
        var pages = 0;
        await using var schedule = new ScheduleClient((_, _, _) => Task.FromResult(InventoryPage(pages++)));

        // Act
        var error = await Record.ExceptionAsync(() => schedule.ListBySelectorAsync("schedule://prod/app/*/*"));

        // Assert
        Assert.Equal("LIST_RESULT_LIMIT_EXCEEDED", Assert.IsType<ScheduleException>(error).Code);
        Assert.Equal(11, pages);
    }

    static byte[] InventoryPage(int page) => ScriptedBroker.Bytes((ref BinaryBufferWriter writer) =>
    {
        var more = page < 10;
        writer.WriteU8(0);
        writer.WriteU8(1);
        writer.WriteU8(more ? (byte)1 : (byte)0);
        writer.WriteU8(more ? (byte)1 : (byte)0);

        if (more)
        {
            writer.WriteString(FormattableString.Invariant($"page-{page:D2}"));
        }

        var entries = more ? 1000 : 1;

        for (var i = 0; i < entries; i++)
        {
            writer.WriteU8(1);
            writer.WriteString(FormattableString.Invariant($"schedule://prod/app/{page:D2}/{i:D4}"));
            writer.WriteString("* * * * *");
            writer.WriteU8(0);
            writer.WriteU32(0);
        }

        writer.WriteU8(0);
    });

    static byte[] Page(int index)
    {
        var more = index < Pages.Length - 1;
        using var page = new BinaryBufferWriter();
        page.WriteU8(0);
        page.WriteU8(1);
        page.WriteU8(more ? (byte)1 : (byte)0);
        page.WriteU8(more ? (byte)1 : (byte)0);

        if (more)
            page.WriteString(Pages[index][^1]);

        foreach (var route in Pages[index])
        {
            page.WriteU8(1);
            page.WriteString(route);
            page.WriteString("*/5 * * * *");
            page.WriteU8(0);
            page.WriteU32(0);
        }

        page.WriteU8(0);
        return page.Build();
    }
}
