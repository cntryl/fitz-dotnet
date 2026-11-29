namespace Cntryl.Fitz;

/// <summary>
/// Stream commit notification, including broker-assigned scope offsets when available.
/// </summary>
/// <param name="Route">The concrete resource route affected by the commit.</param>
/// <param name="CommitOffset">The last resource offset assigned to the commit, or zero when unavailable.</param>
public sealed record StreamCommitEvent(string Route, ulong CommitOffset)
{
    /// <summary>Whether the broker metadata contained a valid commit offset.</summary>
    public StreamCommitOffsetStatus CommitOffsetStatus { get; init; } = StreamCommitOffsetStatus.Present;

    /// <summary>The first area offset assigned to this commit, when advertised.</summary>
    public ulong? FirstAreaOffset { get; init; }

    /// <summary>The last area offset assigned to this commit, when advertised.</summary>
    public ulong? LastAreaOffset { get; init; }

    /// <summary>The first realm offset assigned to this commit, when advertised.</summary>
    public ulong? FirstRealmOffset { get; init; }

    /// <summary>The last realm offset assigned to this commit, when advertised.</summary>
    public ulong? LastRealmOffset { get; init; }

    /// <summary>The first global offset assigned to this commit, when advertised.</summary>
    public ulong? FirstGlobalOffset { get; init; }

    /// <summary>The last global offset assigned to this commit, when advertised.</summary>
    public ulong? LastGlobalOffset { get; init; }

    /// <summary>The per-selector notification sequence, when capability 4 is negotiated.</summary>
    public ulong? Sequence { get; init; }

    /// <summary>A typed indication that this notification may follow missed notifications.</summary>
    public StreamNotificationGap? NotificationGap { get; init; }
}

/// <summary>Explains why a Stream notification may follow missed notifications.</summary>
public enum StreamNotificationGapReason
{
    /// <summary>The connection was restored and the broker created a new session-scoped subscription.</summary>
    Reconnected,

    /// <summary>The received selector sequence differs from the next expected sequence.</summary>
    SequenceDiscontinuity,

    /// <summary>A notification did not contain a valid sequence while capability 4 was negotiated.</summary>
    MissingSequence,
}

/// <summary>Describes a possible gap in a Stream subscription's best-effort notifications.</summary>
/// <param name="Reason">Why the notification may follow missed notifications.</param>
/// <param name="ExpectedSequence">The next sequence the client expected, when known.</param>
/// <param name="ReceivedSequence">The sequence received on this notification, when valid.</param>
/// <remarks>Notifications are hints; use durable Stream reads to reconcile history after a gap.</remarks>
public sealed record StreamNotificationGap(
    StreamNotificationGapReason Reason,
    ulong? ExpectedSequence,
    ulong? ReceivedSequence);

/// <summary>Describes how a stream commit offset was obtained from broker metadata.</summary>
public enum StreamCommitOffsetStatus
{
    /// <summary>The metadata carried a valid commit offset.</summary>
    Present,

    /// <summary>The metadata carried no commit offset.</summary>
    Absent,

    /// <summary>The metadata carried a commit offset that could not be parsed.</summary>
    Malformed,
}
