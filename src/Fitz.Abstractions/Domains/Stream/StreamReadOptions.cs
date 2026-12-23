namespace Cntryl.Fitz;

/// <summary>How a stream read behaves at the end of a snapshot.</summary>
public enum StreamReadMode
{
    /// <summary>Complete after yielding the first caught-up batch.</summary>
    /// <remarks>
    /// One replay reads one snapshot. If the connection is replaced between two batches, the rest
    /// comes from a newer snapshot that starts at the last yielded
    /// <see cref="StreamReadBatch.NextOffset"/>: nothing is skipped or repeated, but events committed
    /// after the replay started can be included.
    /// </remarks>
    Replay,
    /// <summary>Subscribe before reading and resume after commits and reconnections.</summary>
    Follow,
}

/// <summary>Limits and filtering applied to each broker read.</summary>
/// <remarks>
/// While you process one batch, the client already reads the next one, so a reader can hold two
/// batches of this size. An error on the next batch is raised when you ask for that batch.
/// Stopping early cancels the pending read.
/// </remarks>
public sealed record StreamReadOptions
{
    /// <summary>Maximum items requested per batch. Defaults to 100.</summary>
    public ulong BatchSize { get; init; } = 100;

    /// <summary>Optional server-side filter.</summary>
    public StreamFilterSet? Filter { get; init; }

    /// <summary>Optional maximum bytes per batch.</summary>
    public ulong? MaxBytes { get; init; }
}
