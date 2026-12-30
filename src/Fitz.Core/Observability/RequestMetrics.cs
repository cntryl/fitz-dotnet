using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Net.Sockets;
using System.Net.WebSockets;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Observability;

sealed class RequestMetrics(
    IFitzMeter meter,
    TimeProvider time,
    Func<(int InFlight, int Queued, int WaitingForConnection)> readAdmission
)
{
    const int Dirty = 1;
    const int Publishing = 2;

    int _admissionState;
    int _lastInFlight = -1;
    int _lastQueued = -1;
    int _lastWaitingForConnection = -1;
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
            ConnectionException or IOException or SocketException or WebSocketException => "transport_error",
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

    internal void AdmissionChanged()
    {
        // Only one thread publishes snapshots. A concurrent or reentrant change asks that
        // publisher to read the latest counts again, without invoking the meter under a lock.
        if (Interlocked.Or(ref _admissionState, Dirty | Publishing) != 0)
            return;

        do
        {
            Interlocked.And(ref _admissionState, Publishing);
            var (inFlight, queued, waitingForConnection) = readAdmission();

            GaugeIfChanged("fitz.request_gate.in_flight", inFlight, ref _lastInFlight);
            GaugeIfChanged("fitz.request_gate.queued", queued, ref _lastQueued);
            GaugeIfChanged("fitz.request_gate.waiting_for_connection", waitingForConnection, ref _lastWaitingForConnection);
        }
        while (Interlocked.CompareExchange(ref _admissionState, 0, Publishing) != Publishing);
    }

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

    void GaugeIfChanged(string name, int value, ref int last)
    {
        if (last == value)
            return;

        last = value;
        ObservabilityHook.Invoke((meter, name, value), static state => state.meter.Gauge(state.name, state.value));
    }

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
        MessageTypes.StreamRead or MessageTypes.StreamReadWithFilter => ("stream", "read"),
        MessageTypes.StreamRegisterReadFilter => ("stream", "register_read_filter"),
        MessageTypes.StreamReleaseReadFilter => ("stream", "release_read_filter"),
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
