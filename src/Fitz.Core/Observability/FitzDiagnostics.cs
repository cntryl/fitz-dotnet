using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace Cntryl.Fitz.Observability;

static class FitzDiagnostics
{
    internal const string InstrumentationName = "Cntryl.Fitz";
    internal static readonly ActivitySource ActivitySource = new(InstrumentationName, FitzBuild.Version);
    internal static readonly Meter Meter = new(InstrumentationName, FitzBuild.Version);
    internal static readonly Counter<long> MessagingSent = Meter.CreateCounter<long>("messaging.client.sent.messages");
    internal static readonly Histogram<double> MessagingDuration =
        Meter.CreateHistogram<double>("messaging.client.operation.duration", "s");
    internal static readonly Histogram<double> KvDuration =
        Meter.CreateHistogram<double>("fitz.kv.operation.duration", "s");
    internal static readonly Histogram<double> StreamDuration =
        Meter.CreateHistogram<double>("fitz.stream.operation.duration", "s");
    internal static readonly Histogram<double> LeaseDuration =
        Meter.CreateHistogram<double>("fitz.lease.operation.duration", "s");
    internal static readonly Histogram<double> RpcDuration =
        Meter.CreateHistogram<double>("fitz.rpc.operation.duration", "s");
    internal static readonly Histogram<double> ScheduleDuration =
        Meter.CreateHistogram<double>("fitz.schedule.operation.duration", "s");
    internal static readonly Counter<long> KvConflict =
        Meter.CreateCounter<long>("fitz.kv.conflict");
    internal static readonly Counter<long> RequestTimeouts = Meter.CreateCounter<long>("fitz.request.timeout");
    internal static readonly Counter<long> RequestQueueFull = Meter.CreateCounter<long>("fitz.request_gate.full");
    internal static readonly Counter<long> RequestRetries = Meter.CreateCounter<long>("fitz.request.retry");
    internal static readonly Counter<long> RetryExhausted = Meter.CreateCounter<long>("fitz.request.retry_exhausted");
    internal static readonly Counter<long> HandlerSaturated = Meter.CreateCounter<long>("fitz.async_handlers.saturated");
    internal static readonly Counter<long> NotificationsDropped = Meter.CreateCounter<long>(
        "fitz.notification.dropped",
        description: "Broker notifications discarded without reaching a subscriber, by domain and reason.");

    /// <summary>Counts a notification the client discarded instead of delivering.</summary>
    /// <param name="domain">The domain that received it, such as <c>kv</c>.</param>
    /// <param name="reason">Why it was dropped, such as <c>malformed</c>.</param>
    internal static void RecordDroppedNotification(string domain, string reason) =>
        NotificationsDropped.Add(1, new KeyValuePair<string, object?>("domain", domain), new KeyValuePair<string, object?>("reason", reason));
}
