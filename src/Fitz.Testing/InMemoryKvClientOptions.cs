namespace Cntryl.Fitz.Testing;

/// <summary>Configures the deterministic behavior of <see cref="InMemoryKvClient"/>.</summary>
public sealed record InMemoryKvClientOptions
{
    /// <summary>
    /// Gets the maximum number of pairs returned by one scan, even when the query asks for
    /// more. A value of <see langword="null"/> applies only the broker's own limits: 1024 pairs
    /// and 65,529 bytes of encoded pairs per page. A larger value cannot raise those limits.
    /// </summary>
    public int? ScanPageSize { get; init; }

    /// <summary>
    /// Gets the maximum buffered notifications per subscription. A value of
    /// <see langword="null"/> uses the default of 256.
    /// </summary>
    public int? SubscriptionBufferCapacity { get; init; }

    /// <summary>Maximum retained operation records. Defaults to 4096. Zero disables recording.</summary>
    public int OperationHistoryCapacity { get; init; } = 4096;

    /// <summary>Maximum estimated bytes of retained operation records. Defaults to 16 MiB.</summary>
    public long MaxOperationHistoryBytes { get; init; } = 16L * 1024 * 1024;

    /// <summary>
    /// Gets the largest encoded request frame, including the 15-byte header, that a transaction
    /// will send. A larger request fails with <see cref="ProtocolException"/> like the real
    /// client's. Defaults to <see cref="FitzLimits.MaxFrameSize"/>, the broker default of 1 MiB;
    /// it must be between <see cref="FitzLimits.MinFrameSize"/> and that maximum.
    /// </summary>
    public int MaxFrameSize { get; init; } = FitzLimits.MaxFrameSize;
}

/// <summary>Identifies an operation recorded or faulted by <see cref="InMemoryKvClient"/>.</summary>
public enum KvTestOperation
{
    /// <summary>Begin a transaction.</summary>
    Begin,
    /// <summary>Read one key.</summary>
    Get,
    /// <summary>Upsert one key.</summary>
    Put,
    /// <summary>Insert one key.</summary>
    Insert,
    /// <summary>Delete one key.</summary>
    Delete,
    /// <summary>Delete a key range.</summary>
    DeleteRange,
    /// <summary>Scan a key range.</summary>
    Scan,
    /// <summary>Commit a transaction.</summary>
    Commit,
    /// <summary>Roll back a transaction.</summary>
    Rollback,
    /// <summary>Subscribe to mutations.</summary>
    Subscribe,
    /// <summary>Read several keys in one request, without a transaction.</summary>
    GetBatch,
}

/// <summary>Describes one operation observed by an in-memory KV client.</summary>
/// <param name="TransactionId">Stable test-local transaction identifier, when applicable.</param>
/// <param name="Operation">Operation kind.</param>
/// <param name="Route">Exact route or subscription pattern used by the operation.</param>
/// <param name="Durability">Requested persistence, for a commit operation.</param>
/// <param name="Mode">Transaction mode, when applicable.</param>
/// <param name="Key">Cloned primary key (or delete-range start key), when applicable.</param>
/// <param name="Value">Cloned value, when applicable.</param>
/// <param name="EndKey">Cloned exclusive end key, for a delete-range operation.</param>
/// <param name="ScanQuery">Deeply cloned query, for a scan operation.</param>
public sealed record KvTestOperationRecord(
    long? TransactionId,
    KvTestOperation Operation,
    string Route,
    KvDurability? Durability = null,
    KvMode? Mode = null,
    ReadOnlyMemory<byte>? Key = null,
    ReadOnlyMemory<byte>? Value = null,
    ReadOnlyMemory<byte>? EndKey = null,
    KvScanQuery? ScanQuery = null)
{
    /// <summary>Gets the deeply cloned lookups in request order, for a batch read.</summary>
    public IReadOnlyList<KvGetBatchRequest>? BatchRequests { get; init; }
}
