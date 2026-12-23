using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace Cntryl.Fitz.Observability;

static class FitzDiagnostics
{
    internal const string InstrumentationName = "Cntryl.Fitz";
    internal static readonly ActivitySource ActivitySource = new(InstrumentationName, FitzBuild.Version);
    internal static readonly Meter Meter = new(InstrumentationName, FitzBuild.Version);

    // Without advice, OpenTelemetry's buckets start at 0, 5 and 10 seconds. Static fields initialize
    // in order, so this one precedes the histograms.
    static readonly InstrumentAdvice<double> DurationAdvice = new()
    {
        HistogramBucketBoundaries = [0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60],
    };

    internal static readonly Counter<long> MessagingSent = Meter.CreateCounter<long>("messaging.client.sent.messages");
    internal static readonly Histogram<double> MessagingDuration =
        Meter.CreateHistogram("messaging.client.operation.duration", "s", advice: DurationAdvice);
    internal static readonly Histogram<double> KvDuration =
        Meter.CreateHistogram("fitz.kv.operation.duration", "s", advice: DurationAdvice);
    internal static readonly Histogram<double> StreamDuration =
        Meter.CreateHistogram("fitz.stream.operation.duration", "s", advice: DurationAdvice);
    internal static readonly Histogram<double> LeaseDuration =
        Meter.CreateHistogram("fitz.lease.operation.duration", "s", advice: DurationAdvice);
    internal static readonly Histogram<double> RpcDuration =
        Meter.CreateHistogram("fitz.rpc.operation.duration", "s", advice: DurationAdvice);
    internal static readonly Histogram<double> ScheduleDuration =
        Meter.CreateHistogram("fitz.schedule.operation.duration", "s", advice: DurationAdvice);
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
