namespace Cntryl.Fitz;

/// <summary>
/// A point-in-time view of a lease's ownership, as reported by <c>ILeaseClient.QueryAsync</c>.
/// </summary>
/// <param name="IsHeld">Whether the lease was held when the broker answered.</param>
/// <param name="Owner">
/// Identifier of the current holder, when the broker discloses one. This SDK names each acquisition
/// rather than each client, so the value changes every time a lease is acquired.
/// </param>
/// <param name="TtlRemaining">Time remaining before the current hold expires.</param>
/// <param name="PendingWaiters">Number of acquisitions waiting for the lease.</param>
/// <remarks>
/// This is a snapshot, not a reservation. Ownership can change immediately after the query
/// returns; use a fencing token to gate side effects rather than acting on this value.
/// </remarks>
public sealed record LeaseInfo(
    bool IsHeld,
    string? Owner = null,
    TimeSpan? TtlRemaining = null,
    uint PendingWaiters = 0);
