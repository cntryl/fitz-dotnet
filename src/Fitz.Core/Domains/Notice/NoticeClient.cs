using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Observability;
using Cntryl.Fitz.Protocol;
using Cntryl.Fitz.Runtime;

namespace Cntryl.Fitz.Domains.Notice;

/// <summary>
/// The default <see cref="INoticeClient"/>: notice publish and subscribe.
/// </summary>
/// <remarks>
/// Obtained from <see cref="FitzClient"/> rather than constructed directly. The public
/// constructors exist for testing against a transport delegate.
/// </remarks>
sealed class NoticeClient : INoticeClient, IAsyncDisposable
{
    readonly FitzConnection? _connection;
    readonly Func<ushort, ReadOnlyMemory<byte>, CancellationToken, ValueTask> _send;
    readonly Func<ushort, ReadOnlyMemory<byte>, CancellationToken, ValueTask<ReadOnlyMemory<byte>>>? _request;
    readonly Func<ushort, ReadOnlyMemory<byte>, byte, CancellationToken, ValueTask<ReadOnlyMemory<byte>>>? _requestWithFlags;
    bool _disposed;
    readonly FitzObservabilityOptions? _observability;
    readonly SubscriptionTable<NoticeMessage> _subscriptions;
    readonly IDisposable? _connectionBinding;

    internal NoticeClient(FitzConnection connection)
        : this(
            connection.SendAsync,
            connection.RequestAsync,
            connection.RegisterNotificationHandler,
            (handler, rejected) => connection.TryDispatchAsyncHandler("notice", handler, rejected),
            connection.SubscriptionBufferCapacity,
            connection.RequestWithFlagsAsync,
            connection.Time)
    {
        _connection = connection;
        _observability = connection.Observability;
        _connectionBinding = _subscriptions.AttachTo(connection);
    }

    /// <summary>
    /// Creates a domain client over a request delegate, for testing without a broker.
    /// </summary>
    public NoticeClient(
        Func<ushort, byte[], CancellationToken, Task> send,
        Func<ushort, byte[], CancellationToken, Task<byte[]>>? request = null,
        Func<ushort, Action<byte[]>, IDisposable>? registerNotificationHandler = null
    )
        : this(
            async (messageType, payload, ct) => await send(messageType, payload.ToArray(), ct).ConfigureAwait(false),
            request is null
                ? null
                : async (messageType, payload, ct) => new ReadOnlyMemory<byte>(await request(messageType, payload.ToArray(), ct).ConfigureAwait(false)),
            NotificationRegistrationAdapter.Adapt(registerNotificationHandler))
    {
        ArgumentNullException.ThrowIfNull(send);
    }

    internal NoticeClient(
        Func<ushort, ReadOnlyMemory<byte>, CancellationToken, ValueTask> send,
        Func<ushort, ReadOnlyMemory<byte>, CancellationToken, ValueTask<ReadOnlyMemory<byte>>>? request = null,
        Func<ushort, Action<ReadOnlyMemory<byte>>, IDisposable>? registerNotificationHandler = null,
        AsyncHandlerDispatch? dispatchAsyncHandler = null,
        int subscriptionBufferCapacity = SubscriptionRegistration<NoticeMessage>.DefaultCapacity,
        Func<ushort, ReadOnlyMemory<byte>, byte, CancellationToken, ValueTask<ReadOnlyMemory<byte>>>? requestWithFlags = null,
        TimeProvider? timeProvider = null
    )
    {
        _send = send;
        _request = request;
        _requestWithFlags = requestWithFlags;
        _subscriptions = new SubscriptionTable<NoticeMessage>(
            this,
            "notice",
            MessageTypes.NoticeNotify,
            registerNotificationHandler,
            dispatchAsyncHandler,
            subscriptionBufferCapacity,
            SubscribeWireAsync,
            UnsubscribeWireAsync,
            DecodeNotification,
            timeProvider);
    }

    /// <inheritdoc />
    public Task PublishAsync(string route, ReadOnlyMemory<byte> body, CancellationToken ct = default) =>
        Operations.NoticeSend.IsEnabled
            ? FitzOperation.RunAsync(Operations.NoticeSend, _observability, route, (this, route, body, ct),
                static s =>
                {
                    FitzOperation.Current?.SetBodySize(s.body.Length);
                    return s.Item1.PublishCoreAsync(s.route, s.body, s.ct);
                })
            : PublishCoreAsync(route, body, ct);

    async Task PublishCoreAsync(string route, ReadOnlyMemory<byte> body, CancellationToken ct)
    {
        ThrowIfDisposed();

        if (!RouteValidation.IsFixedRoute(route, "notice", 3))
        {
            throw new ArgumentException($"route '{route}' must be notice://{{realm}}/{{area}}/{{resource}}", nameof(route));
        }


        using var admission = _connection?.AdmitOneWay(control: false, ct);
        using var writer = _connection?.CreateWriter() ?? new BinaryBufferWriter();
        writer.WriteString(route);
        writer.WriteLengthPrefixed(body.Span);

        if (_connection is null)
        {
            await _send(MessageTypes.NoticePublish, writer.WrittenMemory, ct).ConfigureAwait(false);
        }
        else
        {
            await _connection.SendInSessionAsync(MessageTypes.NoticePublish, writer.WrittenMemory, correlate: false, ct,
                oneWay: admission).ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public Task PublishWithAckAsync(string route, ReadOnlyMemory<byte> body, CancellationToken ct = default) =>
        Operations.NoticeSend.IsEnabled
            ? FitzOperation.RunAsync(Operations.NoticeSend, _observability, route, (this, route, body, ct),
                static s =>
                {
                    FitzOperation.Current?.SetBodySize(s.body.Length);
                    return s.Item1.PublishWithAckCoreAsync(s.route, s.body, s.ct);
                })
            : PublishWithAckCoreAsync(route, body, ct);

    async Task PublishWithAckCoreAsync(string route, ReadOnlyMemory<byte> body, CancellationToken ct)
    {
        ThrowIfDisposed();

        if (!RouteValidation.IsFixedRoute(route, "notice", 3))
        {
            throw new ArgumentException($"route '{route}' must be notice://{{realm}}/{{area}}/{{resource}}", nameof(route));
        }

        if (_requestWithFlags is null)
        {
            throw new InvalidOperationException("Request support with frame flags is required for acknowledged notice publish");
        }

        using var writer = _connection?.CreateWriter() ?? new BinaryBufferWriter();
        writer.WriteString(route);
        writer.WriteLengthPrefixed(body.Span);
        var response = await _requestWithFlags(
            MessageTypes.NoticePublish,
            writer.WrittenMemory,
            FrameCodec.AckRequestedFlag,
            ct).ConfigureAwait(false);
        var reader = NoticeWireHelpers.ReadSuccess(response, "PUBLISH");

        if (!reader.IsEof)
        {
            throw new NoticeException("PUBLISH acknowledgement has trailing bytes", "PUBLISH_INVALID_RESPONSE");
        }
    }

    /// <inheritdoc />
    public Task<NoticeSubscription> SubscribeAsync(string pattern, CancellationToken ct = default)
    {
        ThrowIfDisposed();
        EnsurePattern(pattern);
        return _subscriptions.SubscribeBufferedAsync(
            pattern,
            static (pattern, notifications, unsubscribe, completion, time) => new NoticeSubscription(pattern, notifications, unsubscribe, completion, time),
            preDispatch: null,
            ct);
    }

    internal async Task<NoticeSubscription> SubscribeAsync(string pattern, Func<NoticeMessage, CancellationToken, ValueTask> handler, CancellationToken ct = default)
    {
        ThrowIfDisposed();
        EnsurePattern(pattern);
        var binding = await _subscriptions.SubscribeAsync(pattern, handler, preDispatch: null, ct).ConfigureAwait(false);
        return new NoticeSubscription(pattern, binding.Unsubscribe, binding.Completion, _subscriptions.Time);
    }

    /// <inheritdoc />
    public Task UnsubscribeAllAsync(CancellationToken ct = default)
    {
        ThrowIfDisposed();

        if (_request is null)
        {
            throw new InvalidOperationException("Request support is required for notice unsubscription");
        }


        return _subscriptions.RemoveAllAsync(ObserveUnsubscribeAllWireAsync, ct);
    }

    static void EnsurePattern(string pattern)
    {
        if (!RouteValidation.IsRegistrationPattern(pattern, "notice"))
        {
            throw new ArgumentException($"pattern '{pattern}' must use whole-segment * or ** wildcards", nameof(pattern));
        }
    }

    Task<ulong> SubscribeWireAsync(string pattern, SubscriptionSession session, CancellationToken ct) =>
        Operations.NoticeSubscribe.IsEnabled
            ? FitzOperation.RunAsync(Operations.NoticeSubscribe, _observability, pattern, (this, pattern, session, ct),
                static s => s.Item1.SubscribeWireCoreAsync(s.pattern, s.session, s.ct))
            : SubscribeWireCoreAsync(pattern, session, ct);

    async Task<ulong> SubscribeWireCoreAsync(string pattern, SubscriptionSession session, CancellationToken ct)
    {
        if (_request is null)
        {
            throw new InvalidOperationException("Request support is required for notice subscriptions");
        }

        using var writer = _connection?.CreateWriter() ?? new BinaryBufferWriter();
        writer.WriteString(pattern);

        var response = await session.RequestAsync(_request, MessageTypes.NoticeSubscribe, writer.WrittenMemory, ct).ConfigureAwait(false);
        var reader = NoticeWireHelpers.ReadSuccess(response, "SUBSCRIBE");

        if (reader.IsEof || reader.ReadU8() != 1 || reader.RemainingBytes < 8)
        {
            throw new NoticeException("SUBSCRIBE response missing subscription id", "MISSING_SUB_ID");
        }

        var subscriptionId = reader.ReadU64();

        if (!reader.IsEof)
        {
            throw new NoticeException("SUBSCRIBE response has trailing bytes", "SUBSCRIBE_INVALID_RESPONSE");
        }


        return subscriptionId;
    }

    // NOTICE unsubscribes by subscription id; the pattern is not on the wire.
    Task UnsubscribeWireAsync(string pattern, ulong subscriptionId, SubscriptionSession session, CancellationToken ct) =>
        Operations.NoticeUnsubscribe.IsEnabled
            ? FitzOperation.RunAsync(Operations.NoticeUnsubscribe, _observability, pattern, (this, subscriptionId, session, ct),
                static s => s.Item1.UnsubscribeWireCoreAsync(s.subscriptionId, s.session, s.ct))
            : UnsubscribeWireCoreAsync(subscriptionId, session, ct);

    async Task UnsubscribeWireCoreAsync(ulong subscriptionId, SubscriptionSession session, CancellationToken ct)
    {
        if (_request is null)
        {
            throw new InvalidOperationException("Request support is required for notice unsubscription");
        }

        using var writer = _connection?.CreateWriter(control: true) ?? new BinaryBufferWriter();
        writer.WriteU64(subscriptionId);

        var response = await session.RequestAsync(_request, MessageTypes.NoticeUnsubscribe, writer.WrittenMemory, ct).ConfigureAwait(false);
        var reader = NoticeWireHelpers.ReadSuccess(response, "UNSUBSCRIBE");

        if (!reader.IsEof)
        {
            throw new NoticeException("UNSUBSCRIBE response has trailing bytes", "UNSUBSCRIBE_INVALID_RESPONSE");
        }
    }

    Task ObserveUnsubscribeAllWireAsync(SubscriptionSession session, CancellationToken ct) =>
        Operations.NoticeUnsubscribeAll.IsEnabled
            ? FitzOperation.RunAsync(Operations.NoticeUnsubscribeAll, _observability, route: null, (this, session, ct),
                static s => s.Item1.UnsubscribeAllWireAsync(s.session, s.ct))
            : UnsubscribeAllWireAsync(session, ct);

    async Task UnsubscribeAllWireAsync(SubscriptionSession session, CancellationToken ct)
    {
        var response = await session.RequestAsync(_request!, MessageTypes.NoticeUnsubscribeAll, ReadOnlyMemory<byte>.Empty, ct).ConfigureAwait(false);
        var reader = NoticeWireHelpers.ReadSuccess(response, "UNSUBSCRIBE_ALL");

        if (!reader.IsEof)
        {
            throw new NoticeException("UNSUBSCRIBE_ALL response has trailing bytes", "UNSUBSCRIBE_ALL_INVALID_RESPONSE");
        }
    }

    DecodedNotification<NoticeMessage>? DecodeNotification(ReadOnlyMemory<byte> payload)
    {
        var reader = new BinaryBufferReader(payload);
        var subscriptionId = reader.ReadU64();
        var route = reader.ReadString();
        var bodyLength = reader.ReadU32();
        var body = reader.ReadBytes(bodyLength);

        if (!reader.IsEof)
            return null;

        var parent = Multiplexer.DeliveryTraceContext;
        var message = new NoticeMessage(route, body);

        if (parent != default)
        {
            message = message with { TraceContext = parent };
            FitzOperation.RecordDelivery(Operations.NoticeReceive, _observability, route, parent);
        }

        return new DecodedNotification<NoticeMessage>(subscriptionId, route, message);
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

    void ThrowIfDisposed() => FitzRequestOutcome.ThrowIfDisposed(Volatile.Read(ref _disposed), this);
}
