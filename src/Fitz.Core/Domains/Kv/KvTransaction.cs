using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Observability;
using Cntryl.Fitz.Protocol;
using Cntryl.Fitz.Runtime;

namespace Cntryl.Fitz.Domains.Kv;

/// <summary>
/// The default <see cref="IKvTransaction"/>. Obtained from <see cref="KvClient.BeginAsync"/>.
/// </summary>
/// <remarks>
/// Operations on one transaction are serialized. Commit becomes terminal only after broker
/// success; a definite rejection leaves the transaction retryable.
/// </remarks>
sealed class KvTransaction : IKvTransaction
{
    static readonly TimeSpan CleanupBudget = TimeSpan.FromSeconds(5);

    readonly Func<ushort, ReadOnlyMemory<byte>, CancellationToken, ValueTask<ReadOnlyMemory<byte>>> _request;
    readonly Func<RetryOperation, ushort, ReadOnlyMemory<byte>, CancellationToken, ValueTask<ReadOnlyMemory<byte>>>? _retryRequest;
    readonly Func<bool> _supportsExclusiveScan;
    readonly bool _ownsResponses;
    readonly HandleContext _context;
    readonly string _route;
    readonly ulong _txId;
    readonly SessionLatch _session;
    readonly SemaphoreSlim _finalizationGate = new(1, 1);
    readonly BufferBudget _operationAdmission;
    readonly BufferBudget _finalizationAdmission;
    readonly SemaphoreSlim _operationGate = new(1, 1);
    readonly CancellationTokenSource _closing = new();
    readonly CancellationToken _closingToken;
    bool _disposed;

    internal KvTransaction(
        Func<ushort, ReadOnlyMemory<byte>, CancellationToken, ValueTask<ReadOnlyMemory<byte>>> request,
        string route,
        ulong txId,
        Func<Action, IDisposable>? registerOnDisconnect = null,
        Func<RetryOperation, ushort, ReadOnlyMemory<byte>, CancellationToken, ValueTask<ReadOnlyMemory<byte>>>? retryRequest = null,
        Func<bool>? supportsExclusiveScan = null,
        HandleContext? context = null,
        bool ownsResponses = false
    )
    {
        _request = request;
        _context = context ?? HandleContext.Default;
        var capacity = 1L + (_context.Connection?.MaxRequestQueueSize ?? ClientConfig.DefaultRequestQueueSize);
        _operationAdmission = new BufferBudget(capacity);
        _finalizationAdmission = new BufferBudget(capacity);
        _closingToken = _closing.Token;
        _route = route;
        _txId = txId;
        _retryRequest = retryRequest;
        _ownsResponses = ownsResponses;
        _supportsExclusiveScan = supportsExclusiveScan ?? (() => true);
        _session = new SessionLatch(registerOnDisconnect);
    }

    /// <inheritdoc />
    public string Route => _route;

    /// <inheritdoc />
    public bool SupportsExclusiveScan => _supportsExclusiveScan();

    /// <inheritdoc />
    public Task<KvGetResult> GetAsync(ReadOnlyMemory<byte> key, CancellationToken ct = default) =>
        Operations.KvGet.IsEnabled
            ? FitzOperation.RunAsync(Operations.KvGet, _context.Observability, _route, (this, key, ct),
                static s => s.Item1.GetCoreAsync(s.key, s.ct))
            : GetCoreAsync(key, ct);

    async Task<KvGetResult> GetCoreAsync(ReadOnlyMemory<byte> key, CancellationToken ct)
    {
        ThrowIfClosed();
        using var gate = await EnterOperationAsync(ct).ConfigureAwait(false);
        using var writer = Payload();
        writer.WriteLengthPrefixed(key.Span);

        var response = await RequestWithRetryAsync(
            RetryOperations.KvGet,
            MessageTypes.KvGet,
            writer.WrittenMemory,
            ct).ConfigureAwait(false);
        var reader = KvWireHelpers.ReadSuccess(response, "GET");

        if (reader.IsEof)
        {
            return KvNotFound.Instance;
        }

        var found = reader.ReadU8();

        if (found > 1)
        {
            throw new KvException($"GET response has invalid found flag {found}", "GET_INVALID_RESPONSE");
        }


        if (found != 1)
        {
            if (reader.IsEof)
            {
                return KvNotFound.Instance;
            }

            if (reader.RemainingBytes != 4 || reader.ReadU32() != 0 || !reader.IsEof)
            {
                throw new KvException("GET not-found response has invalid value length", "GET_INVALID_RESPONSE");
            }

            return KvNotFound.Instance;
        }

        if (reader.RemainingBytes < 4)
        {
            throw new KvException("GET response missing value length", "GET_INVALID_RESPONSE");
        }

        var valueLength = reader.ReadU32();

        if (reader.RemainingBytes < valueLength)
        {
            throw new KvException("GET response truncated value", "GET_INVALID_RESPONSE");
        }


        // A connection hands us a private copy of the payload. A request delegate can
        // reuse its buffer, so its results still need a copy.
        var value = _ownsResponses ? reader.ReadMemory(valueLength) : reader.ReadBytes(valueLength);

        if (!reader.IsEof)
        {
            throw new KvException("GET response has trailing bytes", "GET_INVALID_RESPONSE");
        }


        return new KvFound(value);
    }

    /// <inheritdoc />
    public Task PutAsync(ReadOnlyMemory<byte> key, ReadOnlyMemory<byte> value, CancellationToken ct = default)
    {
        ThrowIfClosed();
        return Operations.KvPut.IsEnabled
            ? FitzOperation.RunAsync(Operations.KvPut, _context.Observability, _route, (this, key, value, ct),
                static s => s.Item1.WriteAsync(MessageTypes.KvPut, s.key, s.value, "PUT", s.ct))
            : WriteAsync(MessageTypes.KvPut, key, value, "PUT", ct);
    }

    /// <inheritdoc />
    public Task InsertAsync(ReadOnlyMemory<byte> key, ReadOnlyMemory<byte> value, CancellationToken ct = default)
    {
        ThrowIfClosed();
        return Operations.KvInsert.IsEnabled
            ? FitzOperation.RunAsync(Operations.KvInsert, _context.Observability, _route, (this, key, value, ct),
                static s => s.Item1.WriteAsync(MessageTypes.KvInsert, s.key, s.value, "INSERT", s.ct))
            : WriteAsync(MessageTypes.KvInsert, key, value, "INSERT", ct);
    }

    /// <inheritdoc />
    public Task DeleteAsync(ReadOnlyMemory<byte> key, CancellationToken ct = default) =>
        Operations.KvDelete.IsEnabled
            ? FitzOperation.RunAsync(Operations.KvDelete, _context.Observability, _route, (this, key, ct),
                static s => s.Item1.DeleteCoreAsync(s.key, s.ct))
            : DeleteCoreAsync(key, ct);

    async Task DeleteCoreAsync(ReadOnlyMemory<byte> key, CancellationToken ct)
    {
        ThrowIfClosed();
        using var gate = await EnterOperationAsync(ct).ConfigureAwait(false);
        using var writer = Payload();
        writer.WriteLengthPrefixed(key.Span);
        await SendStatusAsync(MessageTypes.KvDelete, writer.WrittenMemory, "DELETE", ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public Task DeleteRangeAsync(ReadOnlyMemory<byte> startKey, ReadOnlyMemory<byte> endKey, CancellationToken ct = default) =>
        Operations.KvDeleteRange.IsEnabled
            ? FitzOperation.RunAsync(Operations.KvDeleteRange, _context.Observability, _route, (this, startKey, endKey, ct),
                static s => s.Item1.DeleteRangeCoreAsync(s.startKey, s.endKey, s.ct))
            : DeleteRangeCoreAsync(startKey, endKey, ct);

    async Task DeleteRangeCoreAsync(ReadOnlyMemory<byte> startKey, ReadOnlyMemory<byte> endKey, CancellationToken ct)
    {
        ThrowIfClosed();
        using var gate = await EnterOperationAsync(ct).ConfigureAwait(false);
        using var writer = Payload();
        writer.WriteLengthPrefixed(startKey.Span);
        writer.WriteLengthPrefixed(endKey.Span);
        await SendStatusAsync(MessageTypes.KvDeleteRange, writer.WrittenMemory, "DELETE_RANGE", ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public Task<KvScanResult> ScanAsync(KvScanQuery query, CancellationToken ct = default) =>
        Operations.KvScan.IsEnabled
            ? FitzOperation.RunAsync(Operations.KvScan, _context.Observability, _route, (this, query, ct),
                static s => s.Item1.ScanCoreAsync(s.query, s.ct))
            : ScanCoreAsync(query, ct);

    async Task<KvScanResult> ScanCoreAsync(KvScanQuery query, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(query);
        ThrowIfClosed();
        using var gate = await EnterOperationAsync(ct).ConfigureAwait(false);
        using var writer = Payload();
        writer.WriteOptionalLengthPrefixed(query.StartKey);
        writer.WriteOptionalLengthPrefixed(query.EndKey);
        writer.WriteU8(query.Limit.HasValue ? (byte)1 : (byte)0);

        if (query.Limit is { } limit)
        {
            writer.WriteU32(limit);
        }

        // Wire 3 combines reverse and exclusive-start into the final options byte.

        writer.WriteU8((byte)((query.Reverse ? 1 : 0) | (query.StartExclusive ? 2 : 0)));

        var response = await RequestWithRetryAsync(
            RetryOperations.KvScan,
            MessageTypes.KvScan,
            writer.WrittenMemory,
            ct).ConfigureAwait(false);
        var reader = KvWireHelpers.ReadSuccess(response, "SCAN");

        var pairCount = reader.ReadU32();

        if (reader.RemainingBytes < 1 || pairCount > (uint)((reader.RemainingBytes - 1) / 8))
        {
            throw new KvException("SCAN response pair count exceeds the remaining payload", "SCAN_INVALID_RESPONSE");
        }

        var pairs = new List<KvPair>(checked((int)pairCount));

        for (var i = 0; i < pairCount; i++)
        {
            ct.ThrowIfCancellationRequested();
            var keyPath = reader.ReadLengthPrefixed();
            var value = reader.ReadLengthPrefixed();
            pairs.Add(new KvPair(keyPath, value));
        }



        if (reader.RemainingBytes != 1)
        {
            throw new KvException("SCAN response missing has_more", "SCAN_INVALID_RESPONSE");
        }

        var hasMoreByte = reader.ReadU8();

        if (hasMoreByte > 1)
        {
            throw new KvException("SCAN response has invalid has_more", "SCAN_INVALID_RESPONSE");
        }


        if (!reader.IsEof)
        {
            throw new KvException("SCAN response has trailing bytes", "SCAN_INVALID_RESPONSE");
        }

        return new KvScanResult(pairs, hasMoreByte == 1);
    }

    /// <inheritdoc />
    public Task CommitAsync(KvDurability durability, CancellationToken ct = default)
    {
        ThrowIfClosed();

        if (durability is not KvDurability.Buffered and not KvDurability.Sync)
        {
            throw new ArgumentOutOfRangeException(nameof(durability), durability, "Unknown KV commit persistence");
        }

        return Operations.KvCommit.IsEnabled
            ? FitzOperation.RunAsync(Operations.KvCommit, _context.Observability, _route, (this, durability, ct),
                static s => s.Item1.FinalizeAsync(MessageTypes.KvCommit, "COMMIT", s.ct, s.durability))
            : FinalizeAsync(MessageTypes.KvCommit, "COMMIT", ct, durability);
    }

    /// <inheritdoc />
    public Task RollbackAsync(CancellationToken ct = default)
    {
        if (_session.IsClosed)
        {
            return Task.CompletedTask;
        }

        return Operations.KvRollback.IsEnabled
            ? FitzOperation.RunAsync(Operations.KvRollback, _context.Observability, _route, (this, ct),
                static s => s.Item1.FinalizeAsync(MessageTypes.KvRollback, "ROLLBACK", s.ct))
            : FinalizeAsync(MessageTypes.KvRollback, "ROLLBACK", ct);
    }

    /// <summary>Rolls the transaction back if it has not been committed.</summary>
    /// <returns>A task that completes once cleanup finishes.</returns>
    /// <remarks>
    /// Waits for in-progress operations to finish first. Queued operations fail as closed,
    /// except a queued rollback, which returns because disposal rolls back.
    /// </remarks>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, true))
        {
            return;
        }

        await _closing.CancelAsync().ConfigureAwait(false);
        await _finalizationGate.DrainAndDisposeAsync().ConfigureAwait(false);
        await _operationGate.DrainAndDisposeAsync().ConfigureAwait(false);
        _closing.Dispose();

        try
        {
            if (!_session.IsClosed)
            {
                using var cleanupDeadline = new CancellationTokenSource(CleanupBudget, _context.Time);
                using var writer = FinalizationPayload(durability: null);

                if (Operations.KvRollback.IsEnabled)
                {
                    await FitzOperation.RunAsync(Operations.KvRollback, _context.Observability, _route, (this, Payload: writer.WrittenMemory, cleanupDeadline.Token),
                        static s => s.Item1.SendStatusAsync(MessageTypes.KvRollback, s.Payload, "ROLLBACK", s.Token)).ConfigureAwait(false);
                }
                else
                {
                    await SendStatusAsync(MessageTypes.KvRollback, writer.WrittenMemory, "ROLLBACK", cleanupDeadline.Token).ConfigureAwait(false);
                }
            }
        }
        catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
        {
            // Best-effort cleanup must not replace an exception leaving an await-using scope.
        }
        finally
        {
            MarkClosed();
        }
    }

    async Task WriteAsync(ushort messageType, ReadOnlyMemory<byte> key, ReadOnlyMemory<byte> value, string operation, CancellationToken ct)
    {
        using var gate = await EnterOperationAsync(ct).ConfigureAwait(false);
        using var writer = Payload();
        writer.WriteLengthPrefixed(key.Span);
        writer.WriteLengthPrefixed(value.Span);
        await SendStatusAsync(messageType, writer.WrittenMemory, operation, ct).ConfigureAwait(false);
    }

    async Task FinalizeAsync(ushort messageType, string operation, CancellationToken ct, KvDurability? durability = null)
    {
        using var admission = _finalizationAdmission.Take(1);

        if (!await _finalizationGate.TryEnterAsync(_closingToken, ct).ConfigureAwait(false))
        {
            // Disposal is rolling the transaction back, which is what a rollback asked for.
            if (messageType == MessageTypes.KvRollback)
                return;

            throw ClosedException();
        }


        try
        {
            ThrowIfClosed();
            using var gate = await EnterOperationAsync(ct, finalizing: true).ConfigureAwait(false);
            using var writer = FinalizationPayload(durability);
            await SendStatusAsync(messageType, writer.WrittenMemory, operation, ct).ConfigureAwait(false);
            MarkClosed();
        }
        finally
        {
            _finalizationGate.Release();
        }
    }

    BinaryBufferWriter FinalizationPayload(KvDurability? durability) => Payload(control: true, durability);

    // Callers hold the operation gate, or have drained it during disposal.
    async Task SendStatusAsync(ushort messageType, ReadOnlyMemory<byte> payload, string operation, CancellationToken ct)
    {
        var response = await _request(messageType, payload, ct).ConfigureAwait(false);
        var reader = KvWireHelpers.ReadSuccess(response, operation);

        if (!reader.IsEof)
        {
            throw new KvException($"{operation} response has trailing bytes", $"{operation}_INVALID_RESPONSE");
        }
    }

    async ValueTask<OperationSlot> EnterOperationAsync(CancellationToken ct, bool finalizing = false)
    {
        ThrowIfClosed();
        ct.ThrowIfCancellationRequested();
        var credit = finalizing ? default : _operationAdmission.Take(1);

        try
        {
            if (!await _operationGate.TryEnterAsync(_closingToken, ct).ConfigureAwait(false))
                throw ClosedException();

            if (_session.IsClosed)
            {
                _operationGate.Release();
                throw ClosedException();
            }

            return new OperationSlot(_operationGate, credit);
        }
        catch
        {
            credit.Dispose();
            throw;
        }
    }

    ValueTask<ReadOnlyMemory<byte>> RequestWithRetryAsync(
        RetryOperation operation,
        ushort messageType,
        ReadOnlyMemory<byte> payload,
        CancellationToken ct
    ) =>
        _retryRequest is null ? _request(messageType, payload, ct) : _retryRequest(operation, messageType, payload, ct);

    BinaryBufferWriter Payload(bool control = false, KvDurability? durability = null)
    {
        var writer = _context.CreateWriter(control);

        try
        {
            writer.WriteU64(_txId);
            writer.WriteString(_route);

            if (durability is { } persistence)
                writer.WriteU8((byte)persistence);


            return writer;
        }
        catch
        {
            writer.Dispose();
            throw;
        }
    }

    readonly struct OperationSlot(SemaphoreSlim gate, BufferBudget.Credit credit) : IDisposable
    {
        public void Dispose()
        {
            credit.Dispose();
            gate.Release();
        }
    }

    void ThrowIfClosed()
    {
        if (_session.IsClosed)
            throw ClosedException();
    }

    static KvException ClosedException() => new("Transaction is no longer valid after disconnect", "TX_CLOSED");

    void MarkClosed() => _session.TryClose();
}
