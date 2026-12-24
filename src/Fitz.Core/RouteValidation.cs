namespace Cntryl.Fitz;

static class RouteValidation
{
    internal static bool IsConcreteRoute(string route, string scheme) => TryValidateConcreteRoute(route, scheme, out _);

    internal static bool IsFixedRoute(string route, string scheme, int segmentCount) => TryValidateFixedRoute(route, scheme, segmentCount, out _);

    internal static bool IsSelectorRoute(string route, string scheme, int segmentCount, bool allowRealmWildcard) => TryValidateSelectorRoute(route, scheme, segmentCount, allowRealmWildcard, out _);

    internal static bool IsRegistrationPattern(string route, string scheme, int requiredSegments = 0) => TryValidateRegistrationPattern(route, scheme, requiredSegments, out _);

    internal static bool IsStreamSelector(string route) => TryGetStreamSelectorScope(route, out _);

    internal static bool TryGetStreamSelectorScope(string route, out StreamSelectorScope scope) => RouteGrammar.TryGetStreamSelectorScope(route, out scope);

    internal static bool TryValidateRegistrationPattern(
        string route,
        string scheme,
        int requiredSegments,
        out RouteValidationFailure failure
    ) => RouteGrammar.TryValidateRegistrationPattern(route, scheme, requiredSegments, out failure);

    internal static bool MatchesPattern(string route, string pattern)
    {
        var routeMarker = route.IndexOf("://", StringComparison.Ordinal);
        var patternMarker = pattern.IndexOf("://", StringComparison.Ordinal);

        if (routeMarker < 1 || patternMarker < 1 ||
            !route.AsSpan(0, routeMarker).SequenceEqual(pattern.AsSpan(0, patternMarker)))
        {
            return false;
        }

        var path = route.AsSpan(routeMarker + 3);
        var template = pattern.AsSpan(patternMarker + 3);
        var segments = path.Split('/');
        var expected = template.Split('/');
        var hasPattern = expected.MoveNext();
        var wildcard = expected;
        var retryFrom = segments;
        var canRetry = false;

        while (segments.MoveNext())
        {
            var actual = path[segments.Current];

            while (hasPattern && template[expected.Current] is "**" && actual is not "**")
            {
                // Try matching zero segments first. On a mismatch, let the last **
                // absorb one more segment and retry the suffix.
                wildcard = expected;
                retryFrom = segments;
                canRetry = true;
                hasPattern = expected.MoveNext();
            }

            if (hasPattern && (template[expected.Current] is "*" || template[expected.Current].SequenceEqual(actual)))
            {
                hasPattern = expected.MoveNext();
                continue;
            }

            if (!canRetry)
                return false;

            segments = retryFrom;
            retryFrom.MoveNext();
            expected = wildcard;
            hasPattern = expected.MoveNext();
        }

        while (hasPattern && template[expected.Current] is "**")
            hasPattern = expected.MoveNext();

        return !hasPattern;
    }

    internal static bool TryValidateConcreteRoute(string route, string scheme, out RouteValidationFailure failure) => RouteGrammar.TryValidateConcreteRoute(route, scheme, out failure);

    internal static bool TryValidateFixedRoute(string route, string scheme, int segmentCount, out RouteValidationFailure failure) => RouteGrammar.TryValidateFixedRoute(route, scheme, segmentCount, out failure);

    internal static bool TryValidateSelectorRoute(string route, string scheme, int segmentCount, bool allowRealmWildcard, out RouteValidationFailure failure) => RouteGrammar.TryValidateSelectorRoute(route, scheme, segmentCount, allowRealmWildcard, out failure);
}
