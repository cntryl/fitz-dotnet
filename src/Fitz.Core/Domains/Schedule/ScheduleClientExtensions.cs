using System.Runtime.CompilerServices;

namespace Cntryl.Fitz;

/// <summary>Streaming operations over a schedule client.</summary>
public static class ScheduleClientExtensions
{
    /// <summary>Streams schedules matching an exact route or whole-segment pattern in broker order.</summary>
    /// <param name="client">The schedule client to page.</param>
    /// <param name="selector">The schedule route or pattern.</param>
    /// <param name="ct">Cancels enumeration and any outstanding page request.</param>
    /// <returns>The matching schedules, fetched one page at a time.</returns>
    public static async IAsyncEnumerable<ScheduleEntry> EnumerateBySelectorAsync(
        this IScheduleClient client,
        string selector,
        [EnumeratorCancellation] CancellationToken ct = default
    )
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentNullException.ThrowIfNull(selector);

        if (!RouteValidation.IsRegistrationPattern(selector, "schedule", 4))
            throw new ArgumentException("Expected a four-segment schedule route or whole-segment pattern.", nameof(selector));


        var wildcard = selector.IndexOf('*', StringComparison.Ordinal);
        var prefix = wildcard < 0 ? selector : selector[..wildcard];
        string? continuation = null;
        string? previousRoute = null;

        do
        {
            ct.ThrowIfCancellationRequested();
            var page = await client.ListAsync(continuation, 1000, ct).ConfigureAwait(false);

            if (page.HasMore != (page.Continuation is not null) ||
                (page.HasMore && (page.Entries.Count == 0 || page.Continuation == continuation)))
            {
                throw new ScheduleException("LIST returned an invalid continuation.", "LIST_INVALID_RESPONSE");
            }


            foreach (var entry in page.Entries)
            {
                if (previousRoute is not null && CompareRoutes(previousRoute, entry.Route) >= 0)
                    throw new ScheduleException("LIST routes did not advance in UTF-8 order.", "LIST_INVALID_RESPONSE");

                previousRoute = entry.Route;
            }

            foreach (var entry in page.Entries)
            {
                ct.ThrowIfCancellationRequested();

                if (RouteValidation.MatchesPattern(entry.Route, selector))
                    yield return entry;


                if (wildcard < 0 ? CompareRoutes(entry.Route, selector) >= 0
                    : !entry.Route.StartsWith(prefix, StringComparison.Ordinal) && CompareRoutes(entry.Route, prefix) > 0)
                {
                    yield break;
                }
            }

            continuation = page.Continuation;
        } while (continuation is not null);
    }

    // UTF-8 compares Unicode scalar values in ordinal order, including supplementary characters.
    static int CompareRoutes(string left, string right)
    {
        var a = left.EnumerateRunes();
        var b = right.EnumerateRunes();

        while (a.MoveNext())
        {
            if (!b.MoveNext())
                return 1;

            var comparison = a.Current.Value.CompareTo(b.Current.Value);

            if (comparison != 0)
                return comparison;
        }


        return b.MoveNext() ? -1 : 0;
    }
}
