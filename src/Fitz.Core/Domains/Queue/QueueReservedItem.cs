using Cntryl.Fitz.Observability;
using Cntryl.Fitz.Protocol;
using Cntryl.Fitz.Runtime;

namespace Cntryl.Fitz.Domains.Queue;

sealed class QueueReservedItem : QueueItem
{
    readonly ulong _id;
    readonly ulong _token;
    readonly Func<ushort, ReadOnlyMemory<byte>, CancellationToken, ValueTask<ReadOnlyMemory<byte>>> _requestFn;
    readonly SessionLatch _session;
    bool _completing;
    readonly Func<uint, bool>? _supportsNack;
    readonly FitzObservabilityOptions? _observability;

    internal QueueReservedItem(
        string route,
        ReadOnlyMemory<byte> body,
        ulong id,
        ulong token,
        Func<ushort, ReadOnlyMemory<byte>, CancellationToken, ValueTask<ReadOnlyMemory<byte>>> requestFn,
        Func<Action, IDisposable>? registerOnDisconnect = null,
        Func<uint, bool>? supportsNack = null,
        FitzObservabilityOptions? observability = null
    )
        : base(route, body)
    {
        _id = id;
        _token = token;
        _requestFn = requestFn;
        _supportsNack = supportsNack;
        _observability = observability;
        _session = new SessionLatch(registerOnDisconnect);
    }

    public override Task ExtendAsync(TimeSpan lease, CancellationToken ct = default) =>
        Operations.QueueExtend.IsEnabled
            ? FitzOperation.RunAsync(Operations.QueueExtend, _observability, Route, (this, lease, ct),
                static s => s.Item1.ExtendCoreAsync(s.lease, s.ct))
            : ExtendCoreAsync(lease, ct);

    async Task ExtendCoreAsync(TimeSpan lease, CancellationToken ct)
    {
        var leaseSeconds = WireDuration.ToSeconds(lease, nameof(lease));
        ArgumentOutOfRangeException.ThrowIfZero(leaseSeconds, nameof(lease));
        ThrowIfClosed();

        using var writer = new BinaryBufferWriter();
        writer.WriteString(Route);
        writer.WriteU64(_id);
        writer.WriteU64(_token);
        writer.WriteU64(leaseSeconds);

        var response = await _requestFn(MessageTypes.QueueExtend, writer.WrittenMemory, ct).ConfigureAwait(false);
        var reader = QueueWireHelpers.ReadSuccess(response, "EXTEND");

        if (!reader.IsEof)
        {
            throw new QueueException("EXTEND response has trailing bytes", "EXTEND_INVALID_RESPONSE");
        }
    }

    public override Task CompleteAsync(CancellationToken ct = default) => ObserveCompleteAsync(_token, ct);

    public override Task CompleteWithTokenAsync(ulong token, CancellationToken ct = default) => ObserveCompleteAsync(token, ct);

    Task ObserveCompleteAsync(ulong token, CancellationToken ct) =>
        Operations.QueueComplete.IsEnabled
            ? FitzOperation.RunAsync(Operations.QueueComplete, _observability, Route, (this, token, ct),
                static s => s.Item1.CompleteCoreAsync(s.token, s.ct))
            : CompleteCoreAsync(token, ct);

    public override Task NackAsync(TimeSpan visibilityDelay = default, CancellationToken ct = default) =>
        Operations.QueueNack.IsEnabled
            ? FitzOperation.RunAsync(Operations.QueueNack, _observability, Route, (this, visibilityDelay, ct),
                static s => s.Item1.NackCoreAsync(s.visibilityDelay, s.ct))
            : NackCoreAsync(visibilityDelay, ct);

    async Task NackCoreAsync(TimeSpan visibilityDelay, CancellationToken ct)
    {
        ThrowIfClosed();
        var seconds = WireDuration.ToSeconds(visibilityDelay, nameof(visibilityDelay));

        if (_supportsNack?.Invoke(2) != true)
            throw new NotSupportedException("Queue NACK capability was not negotiated.");

        BeginCompletion();

        try
        {
            using var writer = new BinaryBufferWriter();
            writer.WriteString(Route);
            writer.WriteU64(_id);
            writer.WriteU64(_token);
            writer.WriteU64(seconds);
            var response = await _requestFn(MessageTypes.QueueNack, writer.WrittenMemory, ct).ConfigureAwait(false);
            var reader = QueueWireHelpers.ReadSuccess(response, "NACK");

            if (!reader.IsEof)
                throw new QueueException("NACK response has trailing bytes", "NACK_INVALID_RESPONSE");

            MarkClosed();
        }
        finally
        {
            Volatile.Write(ref _completing, false);
        }
    }

    public override ValueTask DisposeAsync()
    {
        MarkClosed();
        GC.SuppressFinalize(this);
        return ValueTask.CompletedTask;
    }

    async Task CompleteCoreAsync(ulong token, CancellationToken ct)
    {
        BeginCompletion();

        try
        {
            using var writer = new BinaryBufferWriter();
            writer.WriteString(Route);
            writer.WriteU64(_id);
            writer.WriteU64(token);

            var response = await _requestFn(MessageTypes.QueueComplete, writer.WrittenMemory, ct).ConfigureAwait(false);
            var reader = QueueWireHelpers.ReadSuccess(response, "COMPLETE");

            if (!reader.IsEof)
            {
                throw new QueueException("COMPLETE response has trailing bytes", "COMPLETE_INVALID_RESPONSE");
            }

            MarkClosed();
        }
        finally
        {
            Volatile.Write(ref _completing, false);
        }
    }

    void ThrowIfClosed()
    {
        if (!_session.IsClosed && !Volatile.Read(ref _completing))
        {
            return;
        }

        throw new QueueException("Queue item is no longer valid after disconnect", "ITEM_CLOSED");
    }

    void MarkClosed() => _session.TryClose();

    void BeginCompletion()
    {
        if (!_session.IsClosed && !Interlocked.CompareExchange(ref _completing, true, false))
        {
            return;
        }

        throw new QueueException("Queue item is completing or closed", "ITEM_CLOSED");
    }
}
