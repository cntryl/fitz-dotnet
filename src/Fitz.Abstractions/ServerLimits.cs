namespace Cntryl.Fitz;

/// <summary>Configured registration capacities advertised by the broker for the current session.</summary>
/// <param name="NonStreamTotalPerSession">Per-domain total for each non-Stream domain: KV, Queue, RPC, Lease, Notice, and Schedule.</param>
/// <param name="NonStreamWildcardsPerSession">Per-domain wildcard subset for each non-Stream domain.</param>
/// <param name="StreamSubscriptionsPerSession">Maximum Stream subscriptions in one session.</param>
/// <param name="StreamSharedRegistrationBudgetBytes">Broker-wide shared byte budget for Stream registrations.</param>
/// <remarks>These are configured capacities, not current usage, remaining capacity, or an admission guarantee.</remarks>
public sealed record ServerLimits(
    uint NonStreamTotalPerSession,
    uint NonStreamWildcardsPerSession,
    ulong StreamSubscriptionsPerSession,
    ulong StreamSharedRegistrationBudgetBytes);
