using System.Collections.Concurrent;
using System.Collections.Frozen;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Observability;

sealed class RequestMetrics(IFitzMeter meter, TimeProvider time)
{
    readonly ConcurrentDictionary<(ushort MessageType, string Outcome), IReadOnlyDictionary<string, object?>> _attributes = new();

    internal long Start() => time.GetTimestamp();

    internal void CompleteResponse(ushort messageType, long started, ReadOnlyMemory<byte> response)
    {
        var outcome = Lookup(messageType).Domain == "other" ? "response" : response.Span switch
        {
            [0, ..] => "success",
            [1, ..] => "broker_error",
            _ => "invalid_response",
        };
        Complete(messageType, started, outcome);
    }

    internal void CompleteFailure(ushort messageType, long started, Exception error)
    {
        var outcome = error switch
        {
            RequestQueueFullException => "gate_rejected",
            OperationCanceledException => "canceled",
            RequestTimeoutException or TimeoutException or ConnectionException { InnerException: TimeoutException } => "timeout",
            FitzException { RequestWasNotSent: true } => "not_sent",
            ConnectionException or IOException => "transport_error",
            _ => "error",
        };
        Complete(messageType, started, outcome);
    }

    internal void Complete(ushort messageType, long started, string outcome)
    {
        var elapsed = time.GetElapsedTime(started).TotalSeconds;
        var attributes = Attributes(messageType, outcome);
        Count("fitz.request.count", 1, attributes);
        ObservabilityHook.Invoke((meter, elapsed, attributes), static state =>
            state.meter.Histogram("fitz.request.duration", state.elapsed, state.attributes));
    }

    internal void Gate(int inFlight, int queued)
    {
        Gauge("fitz.request_gate.in_flight", inFlight);
        Gauge("fitz.request_gate.queued", queued);
    }

    internal void ReadyWaiters(int waiting) => Gauge("fitz.request_gate.waiting_for_connection", waiting);

    internal void NotificationReceived(ushort messageType)
    {
        if (IsSubscriptionNotification(messageType))
            Count("fitz.subscription.notification.received", 1, Attributes(messageType, "received"));
    }

    internal void NotificationDropped(ushort messageType, string reason, long count = 1)
    {
        if (count > 0 && IsSubscriptionNotification(messageType))
            Count("fitz.subscription.notification.dropped", count, Attributes(messageType, reason));
    }

    static bool IsSubscriptionNotification(ushort type) => type is
        MessageTypes.KvNotify or MessageTypes.QueueNotify or MessageTypes.LeaseNotify or
        MessageTypes.NoticeNotify or MessageTypes.StreamNotify or MessageTypes.ScheduleNotify;

    void Gauge(string name, int value) =>
        ObservabilityHook.Invoke((meter, name, value), static state => state.meter.Gauge(state.name, state.value));

    void Count(string name, long count, IReadOnlyDictionary<string, object?> attributes) =>
        ObservabilityHook.Invoke((meter, name, count, attributes), static state =>
            state.meter.Counter(state.name, state.count, state.attributes));

    IReadOnlyDictionary<string, object?> Attributes(ushort messageType, string outcome)
    {
        var operation = Lookup(messageType);
        var key = (operation.Domain == "other" ? (ushort)0 : messageType, outcome);
        return _attributes.GetOrAdd(key, static (pair, operation) =>
            new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["domain"] = operation.Domain,
                ["operation"] = operation.Operation,
                ["outcome"] = pair.Outcome,
            }.ToFrozenDictionary(StringComparer.Ordinal), operation);
    }

    static (string Domain, string Operation) Lookup(ushort type) => type switch
    {
        MessageTypes.KvBegin => ("kv", "begin"),
        MessageTypes.KvCommit => ("kv", "commit"),
        MessageTypes.KvRollback => ("kv", "rollback"),
        MessageTypes.KvGet => ("kv", "get"),
        MessageTypes.KvPut => ("kv", "put"),
        MessageTypes.KvInsert => ("kv", "insert"),
        MessageTypes.KvDelete => ("kv", "delete"),
        MessageTypes.KvDeleteRange => ("kv", "delete_range"),
        MessageTypes.KvScan => ("kv", "scan"),
        MessageTypes.KvSubscribe => ("kv", "subscribe"),
        MessageTypes.KvUnsubscribe => ("kv", "unsubscribe"),
        MessageTypes.KvNotify => ("kv", "notify"),
        MessageTypes.KvDrop => ("kv", "drop"),
        MessageTypes.KvGetBatch => ("kv", "get_batch"),
        MessageTypes.QueueEnqueue => ("queue", "enqueue"),
        MessageTypes.QueueReserve => ("queue", "reserve"),
        MessageTypes.QueueExtend => ("queue", "extend"),
        MessageTypes.QueueComplete => ("queue", "complete"),
        MessageTypes.QueueSubscribe => ("queue", "subscribe"),
        MessageTypes.QueueUnsubscribe => ("queue", "unsubscribe"),
        MessageTypes.QueueNotify => ("queue", "notify"),
        MessageTypes.QueueNack => ("queue", "nack"),
        MessageTypes.RpcSubscribeWorker => ("rpc", "subscribe_worker"),
        MessageTypes.RpcUnsubscribeWorker => ("rpc", "unsubscribe_worker"),
        MessageTypes.RpcRequest => ("rpc", "request"),
        MessageTypes.RpcResponse => ("rpc", "response"),
        MessageTypes.RpcCancel => ("rpc", "cancel"),
        MessageTypes.RpcLifecycle => ("rpc", "lifecycle"),
        MessageTypes.LeaseAcquire => ("lease", "acquire"),
        MessageTypes.LeaseRenew => ("lease", "renew"),
        MessageTypes.LeaseRelease => ("lease", "release"),
        MessageTypes.LeaseQuery => ("lease", "query"),
        MessageTypes.LeaseSubscribe => ("lease", "subscribe"),
        MessageTypes.LeaseUnsubscribe => ("lease", "unsubscribe"),
        MessageTypes.LeaseNotify => ("lease", "notify"),
        MessageTypes.LeaseList => ("lease", "list"),
        MessageTypes.NoticePublish => ("notice", "publish"),
        MessageTypes.NoticeSubscribe => ("notice", "subscribe"),
        MessageTypes.NoticeUnsubscribe => ("notice", "unsubscribe"),
        MessageTypes.NoticeUnsubscribeAll => ("notice", "unsubscribe_all"),
        MessageTypes.NoticeNotify => ("notice", "notify"),
        MessageTypes.StreamBegin => ("stream", "begin"),
        MessageTypes.StreamAppend => ("stream", "append"),
        MessageTypes.StreamCommit => ("stream", "commit"),
        MessageTypes.StreamRollback => ("stream", "rollback"),
        MessageTypes.StreamRead => ("stream", "read"),
        MessageTypes.StreamLast => ("stream", "last"),
        MessageTypes.StreamGetMetadata => ("stream", "get_metadata"),
        MessageTypes.StreamSubscribe => ("stream", "subscribe"),
        MessageTypes.StreamUnsubscribe => ("stream", "unsubscribe"),
        MessageTypes.StreamNotify => ("stream", "notify"),
        MessageTypes.StreamDrop => ("stream", "drop"),
        MessageTypes.ScheduleCreate => ("schedule", "create"),
        MessageTypes.ScheduleCancel => ("schedule", "cancel"),
        MessageTypes.ScheduleList => ("schedule", "list"),
        MessageTypes.ScheduleSubscribe => ("schedule", "subscribe"),
        MessageTypes.ScheduleUnsubscribe => ("schedule", "unsubscribe"),
        MessageTypes.ScheduleNotify => ("schedule", "notify"),
        MessageTypes.ScheduleCreateBatch => ("schedule", "create_batch"),
        _ => ("other", "other"),
    };
}
