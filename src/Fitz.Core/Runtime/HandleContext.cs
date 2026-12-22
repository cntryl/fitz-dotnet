namespace Cntryl.Fitz.Runtime;

/// <summary>
/// What a client shares with every handle it opens. Handles are allocated per operation, so they
/// hold this as one reference instead of a field for each member.
/// </summary>
/// <param name="Time">The clock for cleanup deadlines.</param>
/// <param name="Observability">The client's observability options.</param>
/// <param name="SupportsCapability">Tests whether the broker negotiated a capability.</param>
sealed record HandleContext(
    TimeProvider Time,
    FitzObservabilityOptions? Observability = null,
    Func<uint, bool>? SupportsCapability = null)
{
    internal static readonly HandleContext Default = new(TimeProvider.System);

    /// <summary>Whether spans or metrics need a handle's concrete route, to record or to match a template.</summary>
    internal bool NeedsRoute => Observability is { IncludeRouteInSpans: true } or { RouteTemplates.Count: > 0 };
}
