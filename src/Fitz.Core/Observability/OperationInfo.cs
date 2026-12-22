using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace Cntryl.Fitz.Observability;

/// <summary>The fixed description of one client operation, shared by every call of it.</summary>
/// <param name="Domain">The route scheme, such as <c>kv</c>.</param>
/// <param name="Name">The operation name, such as <c>put</c>.</param>
/// <param name="Kind">The span kind.</param>
/// <param name="Duration">The histogram that receives the operation's duration.</param>
/// <param name="MessagingType">The messaging operation type, for queue and notice operations.</param>
sealed record OperationInfo(
    string Domain,
    string Name,
    ActivityKind Kind,
    Histogram<double> Duration,
    string? MessagingType = null)
{
    internal string SpanName { get; } = $"{Name} {Domain}";

    internal bool IsMessaging => Domain is "queue" or "notice";

    /// <summary>Whether anything would observe this operation. Allocation free.</summary>
    internal bool IsEnabled => FitzDiagnostics.ActivitySource.HasListeners() || Duration.Enabled ||
        (MessagingType == "send" && FitzDiagnostics.MessagingSent.Enabled) ||
        (Domain == "kv" && FitzDiagnostics.KvConflict.Enabled);
}

static class Operations
{
    internal static readonly OperationInfo KvBegin = Kv("begin");
    internal static readonly OperationInfo KvGet = Kv("get");
    internal static readonly OperationInfo KvGetBatch = Kv("get_batch");
    internal static readonly OperationInfo KvPut = Kv("put");
    internal static readonly OperationInfo KvInsert = Kv("insert");
    internal static readonly OperationInfo KvDelete = Kv("delete");
    internal static readonly OperationInfo KvDeleteRange = Kv("delete_range");
    internal static readonly OperationInfo KvScan = Kv("scan");
    internal static readonly OperationInfo KvCommit = Kv("commit");
    internal static readonly OperationInfo KvRollback = Kv("rollback");
    internal static readonly OperationInfo KvDrop = Kv("drop");
    internal static readonly OperationInfo KvSubscribe = Kv("subscribe");
    internal static readonly OperationInfo KvUnsubscribe = Kv("unsubscribe");

    internal static readonly OperationInfo StreamBegin = Stream("begin");
    internal static readonly OperationInfo StreamAppend = Stream("append");
    internal static readonly OperationInfo StreamCommit = Stream("commit");
    internal static readonly OperationInfo StreamRollback = Stream("rollback");
    internal static readonly OperationInfo StreamRead = Stream("read");
    internal static readonly OperationInfo StreamLast = Stream("last");
    internal static readonly OperationInfo StreamMetadata = Stream("get_metadata");
    internal static readonly OperationInfo StreamDrop = Stream("drop");
    internal static readonly OperationInfo StreamSubscribe = Stream("subscribe");
    internal static readonly OperationInfo StreamUnsubscribe = Stream("unsubscribe");

    internal static readonly OperationInfo LeaseAcquire = Lease("acquire");
    internal static readonly OperationInfo LeaseRenew = Lease("renew");
    internal static readonly OperationInfo LeaseRelease = Lease("release");
    internal static readonly OperationInfo LeaseQuery = Lease("query");
    internal static readonly OperationInfo LeaseList = Lease("list");
    internal static readonly OperationInfo LeaseSubscribe = Lease("subscribe");
    internal static readonly OperationInfo LeaseUnsubscribe = Lease("unsubscribe");

    internal static readonly OperationInfo RpcCall = Rpc("call", ActivityKind.Client);
    internal static readonly OperationInfo RpcProcess = Rpc("process", ActivityKind.Server);
    internal static readonly OperationInfo RpcRegister = Rpc("register_worker", ActivityKind.Client);
    internal static readonly OperationInfo RpcUnregister = Rpc("unregister_worker", ActivityKind.Client);

    internal static readonly OperationInfo ScheduleCreate = Schedule("create");
    internal static readonly OperationInfo ScheduleCreateBatch = Schedule("create_batch");
    internal static readonly OperationInfo ScheduleList = Schedule("list");
    internal static readonly OperationInfo ScheduleCancel = Schedule("cancel");
    internal static readonly OperationInfo ScheduleSubscribe = Schedule("subscribe");
    internal static readonly OperationInfo ScheduleUnsubscribe = Schedule("unsubscribe");

    internal static readonly OperationInfo QueueSend = Queue("send", ActivityKind.Producer, "send");
    internal static readonly OperationInfo QueueReserve = Queue("receive", ActivityKind.Client, "receive");
    internal static readonly OperationInfo QueueExtend = Queue("extend", ActivityKind.Client, null);
    internal static readonly OperationInfo QueueComplete = Queue("complete", ActivityKind.Client, "settle");
    internal static readonly OperationInfo QueueNack = Queue("nack", ActivityKind.Client, "settle");
    internal static readonly OperationInfo QueueSubscribe = Queue("subscribe", ActivityKind.Client, null);
    internal static readonly OperationInfo QueueUnsubscribe = Queue("unsubscribe", ActivityKind.Client, null);

    internal static readonly OperationInfo NoticeSend = Notice("send", ActivityKind.Producer, "send");
    internal static readonly OperationInfo NoticeReceive = Notice("receive", ActivityKind.Consumer, "receive");
    internal static readonly OperationInfo NoticeSubscribe = Notice("subscribe", ActivityKind.Client, null);
    internal static readonly OperationInfo NoticeUnsubscribe = Notice("unsubscribe", ActivityKind.Client, null);
    internal static readonly OperationInfo NoticeUnsubscribeAll = Notice("unsubscribe_all", ActivityKind.Client, null);

    static OperationInfo Kv(string name) => new("kv", name, ActivityKind.Client, FitzDiagnostics.KvDuration);

    static OperationInfo Stream(string name) => new("stream", name, ActivityKind.Client, FitzDiagnostics.StreamDuration);

    static OperationInfo Lease(string name) => new("lease", name, ActivityKind.Client, FitzDiagnostics.LeaseDuration);

    static OperationInfo Rpc(string name, ActivityKind kind) => new("rpc", name, kind, FitzDiagnostics.RpcDuration);

    static OperationInfo Schedule(string name) => new("schedule", name, ActivityKind.Client, FitzDiagnostics.ScheduleDuration);

    static OperationInfo Queue(string name, ActivityKind kind, string? type) =>
        new("queue", name, kind, FitzDiagnostics.MessagingDuration, type);

    static OperationInfo Notice(string name, ActivityKind kind, string? type) =>
        new("notice", name, kind, FitzDiagnostics.MessagingDuration, type);
}
