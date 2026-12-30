using System.Runtime.CompilerServices;
using System.Threading.Channels;
using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Observability;
using Cntryl.Fitz.Protocol;
using Cntryl.Fitz.Runtime;

namespace Cntryl.Fitz.Domains.Stream;

/// <summary>
/// The default <see cref="IStreamClient"/>: stream append sessions, reads, and commit subscriptions.
/// </summary>
/// <remarks>
/// Obtained from <see cref="FitzClient"/> rather than constructed directly. The public
/// constructors exist for testing against a transport delegate.
/// </remarks>
sealed class StreamClient : IStreamClient, IAsyncDisposable
{
    const int MaxConcurrentSubscriptionChanges = 16;

    readonly Func<ushort, ReadOnlyMemory<byte>, CancellationToken, ValueTask<ReadOnlyMemory<byte>>> _request;
    readonly Func<RetryOperation, ushort, ReadOnlyMemory<byte>, CancellationToken, ValueTask<ReadOnlyMemory<byte>>>? _retryRequest;
    readonly Func<Action, IDisposable>? _registerOnDisconnect;
    readonly FitzConnection? _connection;
    readonly StreamReadFilterCache? _readFilters;
    readonly FitzObservabilityOptions? _observability;
    readonly TimeProvider _time;
    readonly HandleContext _handleContext;
    readonly SubscriptionTable<StreamCommitEvent> _subscriptions;
    readonly IDisposable? _connectionBinding;
    readonly object _sequenceGate = new();
    readonly Dictionary<string, StreamNotificationSequenceState> _sequenceByPattern = [with(StringComparer.Ordinal)];
    readonly Dictionary<ulong, StreamNotificationSequenceState> _sequenceById = [];
    readonly HashSet<string> _registeringPatterns = [with(StringComparer.Ordinal)];
    readonly Dictionary<ulong, Queue<StreamCommitEvent>> _pendingSequenceNotifications = [];
    long _pendingSequenceNotificationCount;
    bool _disposed;

    internal StreamClient(FitzConnection connection)
        : this(
            connection.RequestAsync,
            connection.RegisterNotificationHandler,
            connection.OnDisconnect,
            (handler, rejected) => connection.TryDispatchAsyncHandler("stream", handler, rejected),
            connection.RequestWithRetryAsync,
            connection.SubscriptionBufferCapacity,
            connection.Time)
    {
        _connection = connection;

        if (connection.MaxStreamReadFilterCacheEntries > 0)
        {
            _readFilters = new StreamReadFilterCache(connection);
        }


        _observability = connection.Observability;
        _handleContext = new HandleContext(_time, _observability);
        _connectionBinding = _subscriptions.AttachTo(connection);
    }

    /// <summary>
    /// Creates a domain client over a request delegate, for testing without a broker.
    /// </summary>
    public StreamClient(
        Func<ushort, byte[], CancellationToken, Task<byte[]>> request,
        Func<ushort, Action<byte[]>, IDisposable>? registerNotificationHandler = null
    )
        : this(
            async (messageType, payload, ct) => new ReadOnlyMemory<byte>(await request(messageType, payload.ToArray(), ct).ConfigureAwait(false)),
            NotificationRegistrationAdapter.Adapt(registerNotificationHandler))
    {
        ArgumentNullException.ThrowIfNull(request);
    }

    internal StreamClient(
        Func<ushort, ReadOnlyMemory<byte>, CancellationToken, ValueTask<ReadOnlyMemory<byte>>> request,
        Func<ushort, Action<ReadOnlyMemory<byte>>, IDisposable>? registerNotificationHandler = null,
        Func<Action, IDisposable>? registerOnDisconnect = null,
        AsyncHandlerDispatch? dispatchAsyncHandler = null,
        Func<RetryOperation, ushort, ReadOnlyMemory<byte>, CancellationToken, ValueTask<ReadOnlyMemory<byte>>>? retryRequest = null,
        int subscriptionBufferCapacity = SubscriptionRegistration<StreamCommitEvent>.DefaultCapacity,
        TimeProvider? timeProvider = null
    )
    {
        _request = request;
        _time = timeProvider ?? TimeProvider.System;
        _handleContext = new HandleContext(_time);
        _registerOnDisconnect = registerOnDisconnect;
        _retryRequest = retryRequest;
        _subscriptions = new SubscriptionTable<StreamCommitEvent>(
            this,
            "stream",
            MessageTypes.StreamNotify,
            registerNotificationHandler,
            dispatchAsyncHandler,
            subscriptionBufferCapacity,
            SubscribeWireAsync,
            UnsubscribeWireAsync,
            DecodeNotification,
            _time,
            maxConcurrentChanges: MaxConcurrentSubscriptionChanges);
    }

    /// <inheritdoc />
    public Task DropAsync(string selector, StreamCommitMode mode, CancellationToken ct = default) =>
        Operations.StreamDrop.IsEnabled
            ? FitzOperation.RunAsync(Operations.StreamDrop, _observability, selector, (this, selector, mode, ct),
                static s => s.Item1.DropCoreAsync(s.selector, s.mode, s.ct))
            : DropCoreAsync(selector, mode, ct);

    async Task DropCoreAsync(string selector, StreamCommitMode mode, CancellationToken ct)
    {
        ThrowIfDisposed();
        ScopedDrop.Validate(selector, "stream");

        if (mode is not StreamCommitMode.Buffered and not StreamCommitMode.Sync)
            throw new ArgumentOutOfRangeException(nameof(mode), mode, "Unknown persistence policy");

        using var writer = new BinaryBufferWriter();
        writer.WriteString(selector);
        writer.WriteU8((byte)mode);

        var response = await _request(MessageTypes.StreamDrop, writer.WrittenMemory, ct).ConfigureAwait(false);
        StreamWireHelpers.EnsureSuccessStatusOnly(response, "DROP");
    }

    /// <inheritdoc />
    public Task<IStreamSession> BeginAsync(string route, ReadOnlyMemory<byte>? ingestMetadata = null, CancellationToken ct = default)
    {
        if (Operations.StreamBegin.IsEnabled)
        {
            return FitzOperation.RunAsync(Operations.StreamBegin, _observability, route, (this, route, ingestMetadata, ct),
                static s => s.Item1.BeginCoreAsync(s.route, s.ingestMetadata, s.ct));
        }

        return BeginCoreAsync(route, ingestMetadata, ct);
    }

    async Task<IStreamSession> BeginCoreAsync(string route, ReadOnlyMemory<byte>? ingestMetadata, CancellationToken ct)
    {
        ThrowIfDisposed();
        ValidateExactStreamRoute(route);

        using var writer = new BinaryBufferWriter();
        writer.WriteString(route);

        if (ingestMetadata.HasValue && ingestMetadata.Value.Length > 0)
        {
            writer.WriteU8(1);
            writer.WriteLengthPrefixed(ingestMetadata.Value.Span);
        }
        else
        {
            writer.WriteU8(0);
        }


        using var session = new SessionRequestContext(_connection, _request, _registerOnDisconnect);
        var response = await session.RequestHandleAsync(MessageTypes.StreamBegin, writer.WrittenMemory, ReleaseLateBeginAsync, ct).ConfigureAwait(false);
        return OpenSession(session, writer.WrittenMemory, response);
    }

    // The caller left before the broker opened this session, so nobody else can end it.
    async Task ReleaseLateBeginAsync(SessionRequestContext session, ReadOnlyMemory<byte> request, ReadOnlyMemory<byte> response) =>
        await OpenSession(session, request, response).DisposeAsync().ConfigureAwait(false);

    StreamSession OpenSession(SessionRequestContext session, ReadOnlyMemory<byte> request, ReadOnlyMemory<byte> response)
    {
        var sessionId = StreamWireHelpers.ReadBeginSessionId(response);
        session.EnsureValid();

        if (!_handleContext.NeedsRoute)
            return new StreamSession(session.BoundRequest, sessionId, session.RegisterOnDisconnect, _handleContext);

        // Read back from the request: passing the parameter here would keep it alive across the wait
        // for the reply, which costs memory for clients that do not need it.
        var requestedRoute = new BinaryBufferReader(request).ReadString();
        return new RoutedStreamSession(
            session.BoundRequest, sessionId, session.RegisterOnDisconnect, _handleContext, requestedRoute);
    }

    /// <inheritdoc />
    public IAsyncEnumerable<StreamReadBatch> ReadAsync(
        string route,
        ulong fromOffset,
        StreamReadMode mode,
        StreamReadOptions? options = null,
        CancellationToken ct = default
    )
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(route);

        if (!RouteValidation.TryGetStreamSelectorScope(route, out var scope))
            throw new ArgumentException($"Invalid stream selector '{route}'.", nameof(route));


        if (mode is not (StreamReadMode.Replay or StreamReadMode.Follow))
            throw new ArgumentOutOfRangeException(nameof(mode));

        options ??= new StreamReadOptions();
        return mode == StreamReadMode.Replay
            ? ReplayAsync(route, scope, fromOffset, options, ct)
            : FollowAsync(route, scope, fromOffset, options, ct);
    }

    // Replay is one snapshot unless its session ends. The broker process that issued a cursor is the
    // only one that accepts it, so what is left then comes from a new snapshot.
    async IAsyncEnumerable<StreamReadBatch> ReplayAsync(
        string route,
        StreamSelectorScope scope,
        ulong fromOffset,
        StreamReadOptions options,
        [EnumeratorCancellation] CancellationToken ct
    )
    {
        var caughtUp = false;

        while (!caughtUp)
        {
            await foreach (var batch in ReadSnapshotAsync(route, scope, fromOffset, options, session: null, ct).ConfigureAwait(false))
            {
                yield return batch;
                fromOffset = batch.NextOffset;
                caughtUp = batch.CaughtUp;
            }
        }
    }

    async IAsyncEnumerable<StreamReadBatch> FollowAsync(
        string route,
        StreamSelectorScope scope,
        ulong fromOffset,
        StreamReadOptions options,
        [EnumeratorCancellation] CancellationToken ct
    )
    {
        // One pending wake covers any number of commits during a read or while yielding a batch.
        var wake = Channel.CreateBounded<bool>(1);
        var binding = await _subscriptions.SubscribeAsync(route, (_, _) =>
        {
            wake.Writer.TryWrite(true);
            return ValueTask.CompletedTask;
        }, preDispatch: null, ct, bestEffort: true).ConfigureAwait(false);
        IAsyncDisposable subscription = new StreamSubscription(route, binding.Unsubscribe, binding.Completion, _time);
        await using var cleanup = subscription.ConfigureAwait(false);
        using var lifetime = CancellationTokenSource.CreateLinkedTokenSource(ct, binding.Ended);

        try
        {
            while (true)
            {
                lifetime.Token.ThrowIfCancellationRequested();
                var session = _connection is null ? CancellationToken.None
                    : await _connection.WaitUntilReadyAsync(Timeout.InfiniteTimeSpan, lifetime.Token).ConfigureAwait(false);
                using var snapshot = CancellationTokenSource.CreateLinkedTokenSource(lifetime.Token, session);

                await foreach (var batch in ReadSnapshotAsync(route, scope, fromOffset, options, session, snapshot.Token).ConfigureAwait(false))
                {
                    lifetime.Token.ThrowIfCancellationRequested();
                    yield return batch;
                    fromOffset = batch.NextOffset;
                }


                try
                {
                    _ = await wake.Reader.ReadAsync(snapshot.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (session.IsCancellationRequested && !lifetime.IsCancellationRequested)
                {
                    // Restart with a fresh snapshot after the replacement session restores subscriptions.
                }
            }
        }
        finally
        {
            // Preserve a delivery failure that interrupted a read or wait.
            if (binding.Ended.IsCancellationRequested && !ct.IsCancellationRequested)
                await binding.Completion.ConfigureAwait(false);
        }
    }

    // Reads one snapshot on one session: the given one, or the one that answers the first page. If that
    // session ends, so does the enumeration, without a caught-up batch. While the consumer holds a
    // batch, the next page is already on its way; its failure waits until the consumer gets there.
    async IAsyncEnumerable<StreamReadBatch> ReadSnapshotAsync(
        string route,
        StreamSelectorScope scope,
        ulong fromOffset,
        StreamReadOptions options,
        CancellationToken? session,
        [EnumeratorCancellation] CancellationToken ct
    )
    {
        ulong? previousNext = null;
        var lifetime = CancellationTokenSource.CreateLinkedTokenSource(ct);
        CancellationTokenRegistration sessionClosed = default;
        Task<(StreamReadPage Page, CancellationToken Session)>? readAhead = null;

        try
        {
            while (true)
            {
                StreamReadPage page;
                CancellationToken answeredOn;

                try
                {
                    ct.ThrowIfCancellationRequested();
                    readAhead ??= ReadPageAsync(route, fromOffset, options, cursorFingerprint: null, capturedWatermark: null, session, lifetime.Token);
                    (page, answeredOn) = await readAhead.ConfigureAwait(false);
                }
                catch (Exception error) when (session is { IsCancellationRequested: true } &&
                    error is OperationCanceledException or ConnectionException or IOException or RequestTimeoutException)
                {
                    yield break;
                }

                if (session is null && page.Cursor.HasMore)
                {
                    sessionClosed = answeredOn.UnsafeRegister(static state => ((CancellationTokenSource)state!).Cancel(), lifetime);
                }

                session = answeredOn;
                var next = page.NextOffset(scope, fromOffset);

                if (!page.Cursor.HasMore)
                {
                    yield return new StreamReadBatch(page.Items, fromOffset, next, caughtUp: true);
                    yield break;
                }

                if (next == previousNext)
                    throw new StreamException("Two consecutive READ pages have a stalled cursor.", "READ_STALLED");

                previousNext = next;
                ulong? fingerprint = null;
                ulong? watermark = null;

                if (scope == StreamSelectorScope.Global)
                {
                    fingerprint = page.Cursor.CursorFingerprint
                        ?? throw new StreamException("READ response is missing the global cursor fingerprint", "READ_INVALID_RESPONSE");
                    watermark = page.Cursor.CapturedWatermark
                        ?? throw new StreamException("READ response is missing the captured watermark", "READ_INVALID_RESPONSE");
                }

                readAhead = ReadPageAsync(route, next, options, fingerprint, watermark, session, lifetime.Token);
                yield return new StreamReadBatch(page.Items, fromOffset, next, caughtUp: false);

                // A page read ahead on a lost session belongs to a snapshot that cannot go on.
                if (answeredOn.IsCancellationRequested)
                    yield break;

                fromOffset = next;
            }
        }
        finally
        {
            // The consumer may have stopped, or the session ended, before it needed the page read ahead.
            await sessionClosed.DisposeAsync().ConfigureAwait(false);
            await lifetime.CancelAsync().ConfigureAwait(false);
            _ = DiscardAsync(readAhead ?? Task.CompletedTask, lifetime);
        }
    }

    // Not awaited by the reader, so a transport that is slow to cancel cannot hold it up. The
    // lifetime must outlast the page that uses it.
    static async Task DiscardAsync(Task page, CancellationTokenSource lifetime)
    {
        using var ended = lifetime;

        try
        {
            await page.ConfigureAwait(false);
        }
        catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
        {
            // Nobody will use this page, so its cancellation or failure does not matter either.
        }
    }

    // Returns the page with the session that answered it.
    Task<(StreamReadPage Page, CancellationToken Session)> ReadPageAsync(
        string route,
        ulong startOffset,
        StreamReadOptions options,
        ulong? cursorFingerprint,
        ulong? capturedWatermark,
        CancellationToken? session,
        CancellationToken ct
    ) =>
        Operations.StreamRead.IsEnabled
            ? FitzOperation.RunAsync(Operations.StreamRead, _observability, route,
                (this, route, startOffset, options, cursorFingerprint, capturedWatermark, session, ct),
                static s => s.Item1.ReadPageCoreAsync(
                    s.route, s.startOffset, s.options, s.cursorFingerprint, s.capturedWatermark, s.session, s.ct))
            : ReadPageCoreAsync(route, startOffset, options, cursorFingerprint, capturedWatermark, session, ct);

    async Task<(StreamReadPage Page, CancellationToken Session)> ReadPageCoreAsync(
        string route,
        ulong startOffset,
        StreamReadOptions options,
        ulong? cursorFingerprint,
        ulong? capturedWatermark,
        CancellationToken? session,
        CancellationToken ct
    )
    {
        ThrowIfDisposed();
        var request = new PageRequest(route, startOffset, options, cursorFingerprint, capturedWatermark);

        if (_connection is { } connection && _readFilters is { } cache && options.Filter is { Clauses.Count: > 0 } filter)
        {
            return await ReadFilteredPageAsync(connection, cache, request, filter, session, ct).ConfigureAwait(false);
        }


        var frameLimit = _connection?.EffectiveFrameLimit ?? FrameCodec.MaxTransportFrameSize;
        var filterBytes = StreamWireHelpers.EncodeStreamFilterSet(options.Filter, frameLimit - FrameCodec.MaxHeaderSize);
        using var writer = EncodePageRequest(request, filterBytes, reference: null, frameLimit);
        var response = await RequestPageAsync(writer.WrittenMemory, session, ct).ConfigureAwait(false);
        return (DecodePage(response.Payload, route), response.Closed);
    }

    static StreamReadPage DecodePage(ReadOnlyMemory<byte> response, string route) =>
        StreamWireHelpers.ReadReadPage(StreamWireHelpers.ReadOptionalPayload(response, "READ"), "READ", route);

    static ValueTask<(StreamReadPage Page, CancellationToken Session)> ReadFilteredPageAsync(
        FitzConnection connection,
        StreamReadFilterCache cache,
        PageRequest request,
        StreamFilterSet filter,
        CancellationToken? session,
        CancellationToken ct
    )
    {
        StreamReadFilterEncoding? encoding = null;
        byte[]? legacyEncoding = null;
        CancellationToken? inlineOn = null;
        var repaired = false;
        return connection.ExecuteWithRetryAsync<(StreamReadPage, CancellationToken)>(RetryOperations.StreamRead, async token =>
        {
            session?.ThrowIfCancellationRequested();
            var bound = session ?? await connection.WaitUntilReadyAsync(connection.Timeout, token).ConfigureAwait(false);

            if (!connection.IsRequestSessionCurrent(bound))
            {
                throw ConnectionException.BeforeSend("The Stream READ session ended.");
            }


            var frameLimit = connection.EffectiveFrameLimit;
            var supportsReferences = connection.Capabilities.SupportsCapability(ServerCapabilities.StreamReadFilterReference);

            if (encoding is null && legacyEncoding is null)
            {
                if (supportsReferences)
                {
                    encoding = cache.FindEncoding(filter, bound)
                        ?? StreamReadFilterEncoding.Create(filter, frameLimit - FrameCodec.MaxHeaderSize);
                }
                else
                {
                    // An older broker needs only the inline bytes, not the cache's comparison data.
                    legacyEncoding = StreamWireHelpers.EncodeStreamFilterSet(filter, frameLimit - FrameCodec.MaxHeaderSize);
                }
            }


            if (encoding is not null && inlineOn != bound && supportsReferences &&
                encoding.Registration.Length <= frameLimit - FrameCodec.MaxHeaderSize)
            {
                while (true)
                {
                    var borrow = await cache.BorrowAsync(encoding, filter, bound, token).ConfigureAwait(false);

                    if (borrow is null)
                    {
                        break;
                    }


                    try
                    {
                        return await ReadWithFilterAsync(connection, request, borrow, frameLimit, bound, token, ct).ConfigureAwait(false);
                    }
                    catch (StreamException error) when (error is
                    { DomainCode: FitzErrorCodes.StreamFilterReferenceInvalid, ErrorClass: 9, ErrorEffect: 0 })
                    {
                        borrow.Invalidate();

                        if (repaired)
                        {
                            throw;
                        }


                        repaired = true;
                        token.ThrowIfCancellationRequested();
                    }
                }
            }

            inlineOn = bound;
            using var writer = EncodePageRequest(request, encoding is null ? legacyEncoding : encoding.Filter, reference: null, frameLimit);
            var response = await connection.RequestOnSessionAsync(MessageTypes.StreamRead, writer.WrittenMemory, bound, token, callerToken: ct).ConfigureAwait(false);
            return (DecodePage(response, request.Route), bound);
        }, requireDeadline: true, ct);
    }

    static async ValueTask<(StreamReadPage Page, CancellationToken Session)> ReadWithFilterAsync(
        FitzConnection connection,
        PageRequest request,
        StreamReadFilterCache.Borrow borrow,
        int frameLimit,
        CancellationToken session,
        CancellationToken ct,
        CancellationToken callerToken
    )
    {
        var handedOff = false;

        try
        {
            using var writer = EncodePageRequest(request, [], borrow.Handle, frameLimit);
            var settlement = new RequestSettlement(_ => borrow.Dispose());
            handedOff = true;
            var response = await connection.RequestOnSessionTrackedAsync(MessageTypes.StreamReadWithFilter,
                writer.WrittenMemory, settlement, session, ct, callerToken).ConfigureAwait(false);

            return (DecodePage(response, request.Route), session);
        }
        finally
        {
            if (!handedOff)
            {
                borrow.Dispose();
            }
        }
    }

    static BinaryBufferWriter EncodePageRequest(
        PageRequest request,
        ReadOnlySpan<byte> filter,
        StreamReadFilterHandle? reference,
        int frameLimit
    )
    {
        var writer = new BinaryBufferWriter(frameLimit - FrameCodec.MaxHeaderSize);

        try
        {
            writer.WriteString(request.Route);
            writer.WriteU64(request.Offset);
            writer.WriteU64(request.Options.BatchSize);
            WriteOptionalU64(ref writer, request.Options.MaxBytes);

            if (reference is { } handle)
            {
                handle.Write(ref writer);
            }
            else
            {
                writer.WriteU8(filter.IsEmpty ? (byte)0 : (byte)1);

                if (!filter.IsEmpty)
                {
                    writer.WriteLengthPrefixed(filter);
                }
            }


            WriteOptionalU64(ref writer, request.Fingerprint);
            WriteOptionalU64(ref writer, request.Watermark);
            return writer;
        }
        catch
        {
            writer.Dispose();
            throw;
        }
    }

    static void WriteOptionalU64(ref BinaryBufferWriter writer, ulong? value)
    {
        writer.WriteU8(value.HasValue ? (byte)1 : (byte)0);

        if (value is { } number)
        {
            writer.WriteU64(number);
        }
    }

    readonly record struct PageRequest(string Route, ulong Offset, StreamReadOptions Options, ulong? Fingerprint, ulong? Watermark);

    // Without a session, a retry may move the read to a new one. That is safe only without a cursor.
    async ValueTask<SessionResponse> RequestPageAsync(ReadOnlyMemory<byte> payload, CancellationToken? session, CancellationToken ct)
    {
        if (_connection is not { } connection)
        {
            var response = await RequestWithRetryAsync(RetryOperations.StreamRead, MessageTypes.StreamRead, payload, ct).ConfigureAwait(false);
            return new SessionResponse(response, CancellationToken.None);
        }

        return await connection.ExecuteWithRetryAsync<SessionResponse>(
            RetryOperations.StreamRead,
            async token =>
            {
                if (session is not { } bound)
                    return await connection.RequestInSessionAsync(MessageTypes.StreamRead, payload, ct: token).ConfigureAwait(false);

                // Retrying on a session that has ended can only fail again.
                bound.ThrowIfCancellationRequested();
                return new SessionResponse(
                    await connection.RequestOnSessionAsync(MessageTypes.StreamRead, payload, bound, token).ConfigureAwait(false), bound);
            },
            ct).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public Task<StreamRecord?> PeekAsync(string route, CancellationToken ct = default) =>
        Operations.StreamLast.IsEnabled
            ? FitzOperation.RunAsync(Operations.StreamLast, _observability, route, (this, route, ct),
                static s => s.Item1.PeekCoreAsync(s.route, s.ct))
            : PeekCoreAsync(route, ct);

    async Task<StreamRecord?> PeekCoreAsync(string route, CancellationToken ct)
    {
        ThrowIfDisposed();
        ValidateExactStreamRoute(route);

        using var writer = new BinaryBufferWriter();
        writer.WriteString(route);

        var response = await RequestWithRetryAsync(
            RetryOperations.StreamLast,
            MessageTypes.StreamLast,
            writer.WrittenMemory,
            ct).ConfigureAwait(false);
        var data = StreamWireHelpers.ReadOptionalPayload(response, "LAST");

        if (data.IsEmpty)
        {
            return null;
        }


        return StreamWireHelpers.ReadRecord(data, "LAST", route);
    }

    /// <inheritdoc />
    public Task<StreamMetadata> MetadataAsync(string route, CancellationToken ct = default) =>
        Operations.StreamMetadata.IsEnabled
            ? FitzOperation.RunAsync(Operations.StreamMetadata, _observability, route, (this, route, ct),
                static s => s.Item1.MetadataCoreAsync(s.route, s.ct))
            : MetadataCoreAsync(route, ct);

    async Task<StreamMetadata> MetadataCoreAsync(string route, CancellationToken ct)
    {
        ThrowIfDisposed();

        if (!RouteValidation.IsStreamSelector(route))
            throw new ArgumentException($"selector '{route}' must be a valid three-segment Stream selector", nameof(route));

        var patternScope = MetadataPatternScope(route);
        var isPattern = route.Contains('*', StringComparison.Ordinal);

        using var writer = new BinaryBufferWriter();
        writer.WriteString(route);
        var response = await RequestWithRetryAsync(
            RetryOperations.StreamMetadata,
            MessageTypes.StreamGetMetadata,
            writer.WrittenMemory,
            ct).ConfigureAwait(false);
        var data = StreamWireHelpers.ReadOptionalPayload(response, "METADATA");

        if (data.IsEmpty)
        {
            return new StreamMetadata(0, 0, 0)
            {
                Scope = isPattern ? patternScope : StreamMetadataScope.Resource,
                IsSupported = !isPattern,
            };
        }

        var inner = new BinaryBufferReader(data);

        if (isPattern)
        {
            if (inner.RemainingBytes != 9)
                throw new StreamException("METADATA pattern response must contain a scope and next offset", "METADATA_INVALID_RESPONSE");

            var scope = inner.ReadU8() switch
            {
                1 => StreamMetadataScope.Area,
                2 => StreamMetadataScope.Realm,
                var value => throw new StreamException($"METADATA pattern response has invalid scope {value}", "METADATA_INVALID_RESPONSE"),
            };
            var nextOffset = inner.ReadU64();

            if (patternScope != StreamMetadataScope.Unknown && scope != patternScope)
                throw new StreamException("METADATA pattern response scope does not match the selector", "METADATA_INVALID_RESPONSE");

            return new StreamMetadata(0, 0, 0)
            {
                Scope = scope,
                NextOffset = nextOffset,
            };
        }

        var firstOffset = StreamWireHelpers.ReadOptionalU64(ref inner, "METADATA", "first offset") ?? 0;
        var lastOffset = StreamWireHelpers.ReadOptionalU64(ref inner, "METADATA", "last offset") ?? 0;

        if (inner.RemainingBytes < 24)
        {
            throw new StreamException("METADATA response missing metadata payload", "METADATA_INVALID_RESPONSE");
        }


        var recordCount = inner.ReadU64();
        _ = inner.ReadU64();
        _ = inner.ReadU64();
        _ = StreamWireHelpers.ReadOptionalU64(ref inner, "METADATA", "ttl seconds");

        if (inner.RemainingBytes < 16)
        {
            throw new StreamException("METADATA response missing metadata payload", "METADATA_INVALID_RESPONSE");
        }

        var areaWatermark = inner.ReadU64();
        var realmWatermark = inner.ReadU64();

        if (!inner.IsEof)
        {
            throw new StreamException("METADATA response has trailing bytes", "METADATA_INVALID_RESPONSE");
        }

        return new StreamMetadata(firstOffset, lastOffset, recordCount)
        {
            Scope = StreamMetadataScope.Resource,
            AreaWatermark = areaWatermark,
            RealmWatermark = realmWatermark,
        };
    }

    /// <inheritdoc />
    public Task<StreamSubscription> SubscribeAsync(
        string pattern,
        CancellationToken ct = default
    )
    {
        ThrowIfDisposed();
        EnsureSubscriptionPattern(pattern);
        return _subscriptions.SubscribeReaderAsync(
            pattern,
            static (pattern, notifications, unsubscribe, completion, time) => new StreamSubscription(pattern, notifications, unsubscribe, completion, time),
            ct);
    }

    internal async Task<StreamSubscription> SubscribeAsync(
        string pattern,
        Func<StreamCommitEvent, CancellationToken, ValueTask> handler,
        CancellationToken ct = default
    )
    {
        EnsureSubscriptionPattern(pattern);
        var binding = await _subscriptions.SubscribeAsync(pattern, handler, preDispatch: null, ct).ConfigureAwait(false);
        return new StreamSubscription(pattern, binding.Unsubscribe, binding.Completion, _subscriptions.Time);
    }

    static void EnsureSubscriptionPattern(string pattern)
    {
        if (!RouteValidation.IsStreamSelector(pattern))
        {
            throw new ArgumentException($"pattern '{pattern}' must use whole-segment wildcards and match a three-segment stream route", nameof(pattern));
        }
    }

    static StreamMetadataScope MetadataPatternScope(string selector)
    {
        var segments = selector["stream://".Length..].Split('/');

        if (segments.Length == 2 && segments[1] == "**")
            return StreamMetadataScope.Realm;

        if (segments.Length == 3 && segments[0] != "*" && segments[1] == "*" && segments[2] == "*")
            return StreamMetadataScope.Realm;

        if (segments.Length == 3 && segments[0] != "*" && segments[1] != "*" && segments[2] == "*")
            return StreamMetadataScope.Area;

        return StreamMetadataScope.Unknown;
    }

    Task<ulong> SubscribeWireAsync(string pattern, SubscriptionSession session, CancellationToken ct) =>
        Operations.StreamSubscribe.IsEnabled
            ? FitzOperation.RunAsync(Operations.StreamSubscribe, _observability, pattern, (this, pattern, session, ct),
                static s => s.Item1.SubscribeWireCoreAsync(s.pattern, s.session, s.ct))
            : SubscribeWireCoreAsync(pattern, session, ct);

    async Task<ulong> SubscribeWireCoreAsync(string pattern, SubscriptionSession session, CancellationToken ct)
    {
        using var writer = new BinaryBufferWriter();
        writer.WriteString(pattern);

        var trackSequence = _connection?.Capabilities.SupportsCapability(4) == true;

        if (trackSequence)
        {
            BeginSequenceRegistration(pattern);
        }

        try
        {
            var response = await session.RequestAsync(_request, MessageTypes.StreamSubscribe, writer.WrittenMemory, ct).ConfigureAwait(false);
            var ack = StreamWireHelpers.ReadSubscriptionAck(response, trackSequence);

            if (trackSequence)
            {
                CompleteSequenceRegistration(pattern, ack);
            }

            return ack.SubscriptionId;
        }
        finally
        {
            if (trackSequence)
            {
                EndSequenceRegistration(pattern);
            }
        }
    }

    void BeginSequenceRegistration(string pattern)
    {
        lock (_sequenceGate)
        {
            if (_sequenceByPattern.TryGetValue(pattern, out var state))
            {
                RemoveSequenceIdUnsafe(state);
            }

            _registeringPatterns.Add(pattern);
        }
    }

    // A restarted broker numbers subscriptions from the beginning, so a pattern restored earlier
    // can already own the id this one had on the previous session.
    void RemoveSequenceIdUnsafe(StreamNotificationSequenceState state)
    {
        if (state.SubscriptionId is { } id && _sequenceById.TryGetValue(id, out var owner) && ReferenceEquals(owner, state))
        {
            _sequenceById.Remove(id);
        }
    }

    void CompleteSequenceRegistration(string pattern, StreamSubscriptionAck ack)
    {
        lock (_sequenceGate)
        {
            var restored = _sequenceByPattern.TryGetValue(pattern, out var state);
            state ??= new StreamNotificationSequenceState();
            state.Register(ack.NextSequence, enabled: true, restored);
            state.SubscriptionId = ack.SubscriptionId;
            _sequenceByPattern[pattern] = state;
            _sequenceById[ack.SubscriptionId] = state;

            if (_pendingSequenceNotifications.Remove(ack.SubscriptionId, out var notifications))
            {
                _pendingSequenceNotificationCount -= notifications.Count;

                foreach (var notification in notifications)
                {
                    notification.NotificationGap = state.Observe(notification.Sequence);
                }
            }
        }
    }

    void EndSequenceRegistration(string pattern)
    {
        lock (_sequenceGate)
        {
            _registeringPatterns.Remove(pattern);

            if (_registeringPatterns.Count == 0)
            {
                _pendingSequenceNotifications.Clear();
                _pendingSequenceNotificationCount = 0;
            }

        }
    }

    Task UnsubscribeWireAsync(string pattern, ulong subscriptionId, SubscriptionSession session, CancellationToken ct) =>
        Operations.StreamUnsubscribe.IsEnabled
            ? FitzOperation.RunAsync(Operations.StreamUnsubscribe, _observability, pattern, (this, pattern, subscriptionId, session, ct),
                static s => s.Item1.UnsubscribeWireCoreAsync(s.pattern, s.subscriptionId, s.session, s.ct))
            : UnsubscribeWireCoreAsync(pattern, subscriptionId, session, ct);

    async Task UnsubscribeWireCoreAsync(string pattern, ulong subscriptionId, SubscriptionSession session, CancellationToken ct)
    {
        using var writer = new BinaryBufferWriter();
        writer.WriteString(pattern);

        var response = await session.RequestAsync(_request, MessageTypes.StreamUnsubscribe, writer.WrittenMemory, ct).ConfigureAwait(false);
        StreamWireHelpers.EnsureSuccessStatusOnly(response, "UNSUBSCRIBE");

        lock (_sequenceGate)
        {
            if (_sequenceByPattern.TryGetValue(pattern, out var state) && state.SubscriptionId == subscriptionId)
            {
                _sequenceByPattern.Remove(pattern);
                RemoveSequenceIdUnsafe(state);
            }
        }
    }

    DecodedNotification<StreamCommitEvent>? DecodeNotification(ReadOnlyMemory<byte> payload)
    {
        var reader = new BinaryBufferReader(payload);
        var subscriptionId = reader.ReadU64();
        var route = reader.ReadString();
        var bodyLength = reader.ReadU32();
        var body = reader.ReadSpan(bodyLength);

        if (!reader.IsEof)
            return null;


        var metadata = StreamWireHelpers.ParseCommitNotification(body);
        var sequenceNegotiated = _connection?.Capabilities.SupportsCapability(4) == true;

        var notification = new StreamCommitEvent(route, metadata.Offset)
        {
            CommitOffsetStatus = metadata.OffsetStatus,
            FirstAreaOffset = metadata.FirstAreaOffset,
            LastAreaOffset = metadata.LastAreaOffset,
            FirstRealmOffset = metadata.FirstRealmOffset,
            LastRealmOffset = metadata.LastRealmOffset,
            FirstGlobalOffset = metadata.FirstGlobalOffset,
            LastGlobalOffset = metadata.LastGlobalOffset,
            Sequence = sequenceNegotiated ? metadata.Sequence : null,
        };

        if (sequenceNegotiated)
        {
            lock (_sequenceGate)
            {
                if (_sequenceById.TryGetValue(subscriptionId, out var state))
                {
                    notification.NotificationGap = state.Observe(metadata.Sequence);
                }
                else if (IsRegisteringRoute(route))
                {
                    BufferPendingSequenceNotification(subscriptionId, notification);
                }
            }
        }

        return new DecodedNotification<StreamCommitEvent>(subscriptionId, route, notification);
    }

    bool IsRegisteringRoute(string route)
    {
        foreach (var pattern in _registeringPatterns)
        {
            if (RouteValidation.MatchesPattern(route, pattern))
            {
                return true;
            }

        }

        return false;
    }

    void BufferPendingSequenceNotification(ulong subscriptionId, StreamCommitEvent notification)
    {
        var limit = (long)_subscriptions.BufferCapacity * MaxConcurrentSubscriptionChanges;

        if (_pendingSequenceNotificationCount >= limit)
        {
            // The subscription activation buffer has the same bound and will fail the
            // activation rather than deliver an event whose sequence could not be tracked.
            return;
        }

        if (!_pendingSequenceNotifications.TryGetValue(subscriptionId, out var notifications))
        {
            notifications = new Queue<StreamCommitEvent>();
            _pendingSequenceNotifications.Add(subscriptionId, notifications);
        }

        notifications.Enqueue(notification);
        _pendingSequenceNotificationCount++;
    }

    sealed class StreamNotificationSequenceState
    {
        ulong? _expected;
        ulong? _previousExpected;
        bool _enabled;
        bool _reconnected;

        internal ulong? SubscriptionId { get; set; }

        internal void Register(ulong? nextSequence, bool enabled, bool restored)
        {
            _previousExpected = _expected;
            _enabled = enabled;
            _expected = enabled ? nextSequence : null;
            _reconnected = enabled && restored;
        }

        internal StreamNotificationGap? Observe(ulong? received)
        {
            if (!_enabled)
                return null;

            if (received is not { } sequence)
            {
                var reason = _reconnected
                    ? StreamNotificationGapReason.Reconnected
                    : StreamNotificationGapReason.MissingSequence;
                var expected = _reconnected ? _previousExpected : _expected;
                _reconnected = false;
                return new StreamNotificationGap(reason, expected, null);
            }

            if (_reconnected)
            {
                _reconnected = false;
                SetNext(sequence);
                return new StreamNotificationGap(StreamNotificationGapReason.Reconnected, _previousExpected, sequence);
            }

            StreamNotificationGap? gap = null;

            if (_expected is { } expectedSequence && expectedSequence != sequence)
                gap = new StreamNotificationGap(StreamNotificationGapReason.SequenceDiscontinuity, expectedSequence, sequence);

            SetNext(sequence);
            return gap;
        }

        void SetNext(ulong sequence) => _expected = sequence == ulong.MaxValue ? null : sequence + 1;
    }

    static void ValidateExactStreamRoute(string route)
    {
        if (RouteValidation.TryValidateFixedRoute(route, "stream", 3, out var failure))
        {
            return;
        }

        ThrowInvalidExactRoute(route, failure);
    }

    static void ThrowInvalidExactRoute(string route, RouteValidationFailure failure)
    {
        var message = failure switch
        {
            RouteValidationFailure.InvalidScheme => $"stream route '{route}' must start with stream://",
            RouteValidationFailure.EmptySegment => $"stream route '{route}' segments must be non-empty",
            _ => $"stream route '{route}' must be stream://{{realm}}/{{area}}/{{resource}}",
        };

        throw new ArgumentException(message, nameof(route));
    }

    ValueTask<ReadOnlyMemory<byte>> RequestWithRetryAsync(
        RetryOperation operation,
        ushort messageType,
        ReadOnlyMemory<byte> payload,
        CancellationToken ct
    )
    {
        if (_retryRequest is null)
        {
            return _request(messageType, payload, ct);
        }

        return _retryRequest(operation, messageType, payload, ct);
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

        _readFilters?.Dispose();
        _connectionBinding?.Dispose();
        await _subscriptions.DisposeAsync().ConfigureAwait(false);
    }

    void ThrowIfDisposed() => FitzRequestOutcome.ThrowIfDisposed(Volatile.Read(ref _disposed), this);
}
