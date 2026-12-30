using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Observability;
using Cntryl.Fitz.Protocol;
using Cntryl.Fitz.Runtime;

namespace Cntryl.Fitz.Domains.Kv;

/// <summary>
/// The default <see cref="IKvClient"/>: KV transactions and key-change subscriptions.
/// </summary>
/// <remarks>
/// Obtained from <see cref="FitzClient"/> rather than constructed directly. The public
/// constructors exist for testing against a transport delegate.
/// </remarks>
sealed class KvClient : IKvClient, IAsyncDisposable
{
    const uint GetBatchCapability = 3;

    // The most keys the broker accepts in one GET_BATCH.
    const int MaxBatchKeys = 1024;

    readonly Func<ushort, ReadOnlyMemory<byte>, CancellationToken, ValueTask<ReadOnlyMemory<byte>>> _request;
    readonly Func<Action, IDisposable>? _registerOnDisconnect;
    readonly Func<RetryOperation, ushort, ReadOnlyMemory<byte>, CancellationToken, ValueTask<ReadOnlyMemory<byte>>>? _retryRequest;
    readonly FitzConnection? _connection;
    readonly FitzObservabilityOptions? _observability;
    readonly Func<bool> _supportsExclusiveScan;
    readonly TimeProvider _time;
    readonly HandleContext _handleContext;
    readonly SubscriptionTable<KvNotification> _subscriptions;
    readonly IDisposable? _connectionBinding;
    bool _disposed;

    internal KvClient(FitzConnection connection)
        : this(
            connection.RequestAsync,
            connection.OnDisconnect,
            connection.RequestWithRetryAsync,
            connection.RegisterNotificationHandler,
            (handler, rejected) => connection.TryDispatchAsyncHandler("kv", handler, rejected),
            connection.SubscriptionBufferCapacity,
            () => true,
            connection.Time)
    {
        _connection = connection;
        _observability = connection.Observability;
        _handleContext = new HandleContext(_time, _observability, Connection: connection);
        _connectionBinding = _subscriptions.AttachTo(connection);
    }

    /// <summary>
    /// Creates a domain client over a request delegate, for testing without a broker.
    /// </summary>
    public KvClient(Func<ushort, byte[], CancellationToken, Task<byte[]>> request)
        : this(async (messageType, payload, ct) => new ReadOnlyMemory<byte>(await request(messageType, payload.ToArray(), ct).ConfigureAwait(false)))
    {
        ArgumentNullException.ThrowIfNull(request);
    }

    internal KvClient(
        Func<ushort, ReadOnlyMemory<byte>, CancellationToken, ValueTask<ReadOnlyMemory<byte>>> request,
        Func<Action, IDisposable>? registerOnDisconnect = null,
        Func<RetryOperation, ushort, ReadOnlyMemory<byte>, CancellationToken, ValueTask<ReadOnlyMemory<byte>>>? retryRequest = null,
        Func<ushort, Action<ReadOnlyMemory<byte>>, IDisposable>? registerNotificationHandler = null,
        AsyncHandlerDispatch? dispatchAsyncHandler = null,
        int subscriptionBufferCapacity = SubscriptionRegistration<KvNotification>.DefaultCapacity,
        Func<bool>? supportsExclusiveScan = null,
        TimeProvider? timeProvider = null
    )
    {
        _request = request;
        _time = timeProvider ?? TimeProvider.System;
        _handleContext = new HandleContext(_time);
        _registerOnDisconnect = registerOnDisconnect;
        _retryRequest = retryRequest;
        _subscriptions = new SubscriptionTable<KvNotification>(
            this,
            "kv",
            MessageTypes.KvNotify,
            registerNotificationHandler,
            dispatchAsyncHandler,
            subscriptionBufferCapacity,
            SubscribeWireAsync,
            UnsubscribeWireAsync,
            DecodeNotification,
            _time);
        _supportsExclusiveScan = supportsExclusiveScan ?? (() => true);
    }

    /// <inheritdoc />
    public Task DropAsync(string selector, KvDurability durability, CancellationToken ct = default) =>
        Operations.KvDrop.IsEnabled
            ? FitzOperation.RunAsync(Operations.KvDrop, _observability, selector, (this, selector, durability, ct),
                static s => s.Item1.DropCoreAsync(s.selector, s.durability, s.ct))
            : DropCoreAsync(selector, durability, ct);

    async Task DropCoreAsync(string selector, KvDurability durability, CancellationToken ct)
    {
        ThrowIfDisposed();
        ScopedDrop.Validate(selector, "kv");

        if (durability is not KvDurability.Buffered and not KvDurability.Sync)
            throw new ArgumentOutOfRangeException(nameof(durability), durability, "Unknown persistence policy");

        using var writer = _connection?.CreateWriter() ?? new BinaryBufferWriter();
        writer.WriteString(selector);
        writer.WriteU8((byte)durability);

        var response = await _request(MessageTypes.KvDrop, writer.WrittenMemory, ct).ConfigureAwait(false);
        var reader = KvWireHelpers.ReadSuccess(response, "DROP");

        if (!reader.IsEof)
            throw KvWireHelpers.InvalidResponse("DROP", "response has trailing bytes");
    }

    /// <inheritdoc />
    public Task<IKvTransaction> BeginAsync(
        string route,
        KvMode mode = KvMode.ReadWrite,
        CancellationToken ct = default
    )
    {
        if (Operations.KvBegin.IsEnabled)
        {
            return FitzOperation.RunAsync(Operations.KvBegin, _observability, route, (this, route, mode, ct),
                static s => s.Item1.BeginCoreAsync(s.route, s.mode, s.ct));
        }

        return BeginCoreAsync(route, mode, ct);
    }

    async Task<IKvTransaction> BeginCoreAsync(string route, KvMode mode, CancellationToken ct)
    {
        ThrowIfDisposed();

        if (!RouteValidation.IsFixedRoute(route, "kv", 3))
        {
            throw new ArgumentException($"route '{route}' must be kv://{{realm}}/{{area}}/{{resource}}", nameof(route));
        }

        if (mode is not KvMode.ReadOnly and not KvMode.ReadWrite)
        {
            throw new ArgumentOutOfRangeException(nameof(mode), mode, "Unknown KV transaction mode");
        }

        using var writer = _connection?.CreateWriter() ?? new BinaryBufferWriter();
        writer.WriteString(route);
        writer.WriteU8((byte)mode);

        using var session = new SessionRequestContext(_connection, _request, _registerOnDisconnect);
        var response = await session.RequestHandleAsync(MessageTypes.KvBegin, writer.WrittenMemory, ReleaseLateBeginAsync, ct).ConfigureAwait(false);
        return OpenTransaction(session, route, response);
    }

    // The caller left before the broker opened this transaction, so nobody else can end it.
    async Task ReleaseLateBeginAsync(SessionRequestContext session, ReadOnlyMemory<byte> request, ReadOnlyMemory<byte> response)
    {
        var route = new BinaryBufferReader(request).ReadString();
        await OpenTransaction(session, route, response).DisposeAsync().ConfigureAwait(false);
    }

    KvTransaction OpenTransaction(SessionRequestContext session, string route, ReadOnlyMemory<byte> response)
    {
        var reader = KvWireHelpers.ReadSuccess(response, "BEGIN");

        if (reader.IsEof || reader.RemainingBytes < 8)
        {
            throw new KvException("BEGIN response missing transaction id", "MISSING_TX_ID");
        }

        var txId = reader.ReadU64();

        if (!reader.IsEof)
        {
            throw new KvException("BEGIN response has trailing bytes", "BEGIN_INVALID_RESPONSE");
        }


        session.EnsureValid();
        return new KvTransaction(
            session.BoundRequest,
            route,
            txId,
            session.RegisterOnDisconnect,
            session.BindRetry(_retryRequest),
            _supportsExclusiveScan,
            _handleContext,
            ownsResponses: _connection is not null);
    }

    /// <inheritdoc />
    public Task<IReadOnlyList<KvGetResult>> GetBatchAsync(
        IReadOnlyList<KvGetBatchRequest> requests,
        CancellationToken ct = default
    ) =>
        Operations.KvGetBatch.IsEnabled
            ? FitzOperation.RunAsync(Operations.KvGetBatch, _observability, route: null, (this, requests, ct),
                static s => s.Item1.GetBatchCoreAsync(s.requests, s.ct))
            : GetBatchCoreAsync(requests, ct);

    async Task<IReadOnlyList<KvGetResult>> GetBatchCoreAsync(IReadOnlyList<KvGetBatchRequest> requests, CancellationToken ct)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(requests);

        if (requests.Count == 0)
            return Array.Empty<KvGetResult>();

        for (var index = 0; index < requests.Count; index++)
        {
            var request = requests[index] ?? throw new ArgumentException("Batch requests cannot contain null items.", nameof(requests));

            if (string.IsNullOrWhiteSpace(request.Route) || !RouteValidation.IsFixedRoute(request.Route, "kv", 3))
                throw new ArgumentException($"route '{request.Route}' must be kv://{{realm}}/{{area}}/{{resource}}", nameof(requests));
        }

        if (_connection is not { } connection ||
            !await SessionCapabilities.SupportsWhenReadyAsync(connection, GetBatchCapability, ct).ConfigureAwait(false))
        {
            return await ReadBatchFallbackAsync(requests, ct).ConfigureAwait(false);
        }

        var results = new KvGetResult[requests.Count];
        var offset = 0;
        var window = MaxBatchKeys;

        while (offset < requests.Count)
        {
            var requested = Math.Min(window, requests.Count - offset);
            var response = await ReadBatchPageAsync(requests, offset, requested, ct).ConfigureAwait(false);
            var reader = KvWireHelpers.ReadSuccess(response, "GET_BATCH");

            if (reader.RemainingBytes < 4)
                throw KvWireHelpers.InvalidResponse("GET_BATCH", "response missing returned count");

            var returned = reader.ReadU32();

            if (returned == 0 || returned > requested)
                throw KvWireHelpers.InvalidResponse("GET_BATCH", $"returned invalid item count {returned}");

            for (var index = 0u; index < returned; index++)
            {
                if (reader.RemainingBytes < 5)
                    throw KvWireHelpers.InvalidResponse("GET_BATCH", "response truncated before an item");

                var found = reader.ReadU8();
                var valueLength = reader.ReadU32();

                if (found > 1 || valueLength > int.MaxValue || valueLength > reader.RemainingBytes || (found == 0 && valueLength != 0))
                    throw KvWireHelpers.InvalidResponse("GET_BATCH", "response contains an invalid item");

                results[offset + (int)index] = found == 0
                    ? KvNotFound.Instance
                    : new KvFound(reader.ReadPageItem(valueLength, returned));
            }

            if (!reader.IsEof)
                throw KvWireHelpers.InvalidResponse("GET_BATCH", "response has trailing bytes");

            offset += (int)returned;

            // The broker returns only what fits in one reply. Ask for about that much next, so that
            // the keys behind it are not sent again and again, and grow while replies are complete.
            window = returned < requested ? (int)returned : Math.Min(MaxBatchKeys, window * 2);
        }

        return Array.AsReadOnly(results);
    }

    /// <inheritdoc />
    public Task<KvSubscription> SubscribeAsync(
        string pattern,
        CancellationToken ct = default
    )
    {
        ThrowIfDisposed();
        EnsurePattern(pattern);
        return _subscriptions.SubscribeBufferedAsync(
            pattern,
            static (pattern, notifications, unsubscribe, completion, time) => new KvSubscription(pattern, notifications, unsubscribe, completion, time),
            preDispatch: null,
            ct);
    }

    internal async Task<KvSubscription> SubscribeAsync(
        string pattern,
        Func<KvNotification, CancellationToken, ValueTask> handler,
        CancellationToken ct = default
    )
    {
        EnsurePattern(pattern);
        var binding = await _subscriptions.SubscribeAsync(pattern, handler, preDispatch: null, ct).ConfigureAwait(false);
        return new KvSubscription(pattern, binding.Unsubscribe, binding.Completion, _subscriptions.Time);
    }

    /// <summary>Releases local resources and ends any registrations this client owns.</summary>
    /// <returns>A task that completes once an in-progress subscription change has finished.</returns>
    /// <remarks>Queued and later subscription changes fail with <see cref="ObjectDisposedException"/>;
    /// unsubscribes and reconnect restoration become no-ops.</remarks>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, true))
        {
            return;
        }

        _connectionBinding?.Dispose();
        await _subscriptions.DisposeAsync().ConfigureAwait(false);
    }

    static void EnsurePattern(string pattern)
    {
        if (!RouteValidation.IsRegistrationPattern(pattern, "kv", 3))
        {
            throw new ArgumentException($"pattern '{pattern}' must use whole-segment wildcards and match a three-segment KV route", nameof(pattern));
        }
    }

    Task<ulong> SubscribeWireAsync(string pattern, SubscriptionSession session, CancellationToken ct) =>
        Operations.KvSubscribe.IsEnabled
            ? FitzOperation.RunAsync(Operations.KvSubscribe, _observability, pattern, (this, pattern, session, ct),
                static s => s.Item1.SubscribeWireCoreAsync(s.pattern, s.session, s.ct))
            : SubscribeWireCoreAsync(pattern, session, ct);

    async Task<ulong> SubscribeWireCoreAsync(string pattern, SubscriptionSession session, CancellationToken ct)
    {
        using var writer = _connection?.CreateWriter() ?? new BinaryBufferWriter();
        writer.WriteString(pattern);
        var response = await session.RequestAsync(_request, MessageTypes.KvSubscribe, writer.WrittenMemory, ct).ConfigureAwait(false);
        var reader = ReadSubscriptionResponse(response, "SUBSCRIBE", expectedBytes: 8);
        return reader.ReadU64();
    }

    async Task<ReadOnlyMemory<byte>> ReadBatchPageAsync(
        IReadOnlyList<KvGetBatchRequest> requests,
        int start,
        int count,
        CancellationToken ct
    )
    {
        using var writer = _connection?.CreateWriter() ?? new BinaryBufferWriter();
        writer.WriteU32((uint)count);

        for (var index = start; index < start + count; index++)
        {
            var request = requests[index];
            writer.WriteString(request.Route);
            writer.WriteLengthPrefixed(request.Key.Span);
        }

        if (_retryRequest is null)
            return await _request(MessageTypes.KvGetBatch, writer.WrittenMemory, ct).ConfigureAwait(false);

        return await _retryRequest(RetryOperations.KvGetBatch, MessageTypes.KvGetBatch, writer.WrittenMemory, ct).ConfigureAwait(false);
    }

    async Task<IReadOnlyList<KvGetResult>> ReadBatchFallbackAsync(IReadOnlyList<KvGetBatchRequest> requests, CancellationToken ct)
    {
        var results = new KvGetResult[requests.Count];

        for (var index = 0; index < requests.Count; index++)
        {
            ct.ThrowIfCancellationRequested();
            var transaction = await BeginAsync(requests[index].Route, KvMode.ReadOnly, ct).ConfigureAwait(false);

            await using (transaction.ConfigureAwait(false))
            {
                results[index] = await transaction.GetAsync(requests[index].Key, ct).ConfigureAwait(false);
                await transaction.RollbackAsync(ct).ConfigureAwait(false);
            }
        }

        return Array.AsReadOnly(results);
    }

    Task UnsubscribeWireAsync(string pattern, ulong subscriptionId, SubscriptionSession session, CancellationToken ct) =>
        Operations.KvUnsubscribe.IsEnabled
            ? FitzOperation.RunAsync(Operations.KvUnsubscribe, _observability, pattern, (this, pattern, session, ct),
                static s => s.Item1.UnsubscribeWireCoreAsync(s.pattern, s.session, s.ct))
            : UnsubscribeWireCoreAsync(pattern, session, ct);

    async Task UnsubscribeWireCoreAsync(string pattern, SubscriptionSession session, CancellationToken ct)
    {
        using var writer = _connection?.CreateWriter(control: true) ?? new BinaryBufferWriter();
        writer.WriteString(pattern);
        var response = await session.RequestAsync(_request, MessageTypes.KvUnsubscribe, writer.WrittenMemory, ct).ConfigureAwait(false);
        ReadSubscriptionResponse(response, "UNSUBSCRIBE", expectedBytes: 0);
    }

    static BinaryBufferReader ReadSubscriptionResponse(ReadOnlyMemory<byte> response, string operation, int expectedBytes)
    {
        var reader = KvWireHelpers.ReadSuccess(response, operation);

        if (reader.RemainingBytes != expectedBytes)
        {
            throw KvWireHelpers.InvalidResponse(operation, $"expected {expectedBytes} payload bytes, got {reader.RemainingBytes}");
        }


        return reader;
    }

    static DecodedNotification<KvNotification>? DecodeNotification(ReadOnlyMemory<byte> payload)
    {
        var reader = new BinaryBufferReader(payload);
        var subscriptionId = reader.ReadU64();
        var route = reader.ReadString();
        var mutationCount = reader.ReadU64();
        return reader.IsEof
            ? new DecodedNotification<KvNotification>(subscriptionId, route, new KvNotification(route, mutationCount))
            : null;
    }

    void ThrowIfDisposed() => FitzRequestOutcome.ThrowIfDisposed(Volatile.Read(ref _disposed), this);
}
