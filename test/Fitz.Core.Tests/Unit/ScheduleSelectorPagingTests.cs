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
