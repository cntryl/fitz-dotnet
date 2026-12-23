namespace Cntryl.Fitz;

/// <summary>One lease entry returned by a Lease LIST scan.</summary>
/// <remarks>
/// This SDK sends an owner id that names one acquisition within one session, so
/// <see cref="OwnerId"/> does not identify a client and can repeat across clients. Compare
/// <see cref="HolderIncarnation"/> to tell which entries one session holds.
/// </remarks>
public sealed record LeaseListItem(
    string Route,
    string OwnerId,
    ulong HolderIncarnation,
    DateTimeOffset AcquiredAt,
    TimeSpan ExpiresIn,
    uint Renewals);
