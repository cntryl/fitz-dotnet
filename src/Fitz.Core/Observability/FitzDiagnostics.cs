using System.Collections.Generic;
using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace Cntryl.Fitz.Observability;

static class FitzDiagnostics
{
    internal const string InstrumentationName = "Cntryl.Fitz";
    internal static readonly ActivitySource ActivitySource = new(InstrumentationName);
    internal static readonly Meter Meter = new(InstrumentationName);
    internal static readonly Counter<long> MessagingSent = Meter.CreateCounter<long>("messaging.client.sent.messages");
    internal static readonly Histogram<double> MessagingDuration =
        Meter.CreateHistogram<double>("messaging.client.operation.duration", "s");
    internal static readonly Histogram<double> KvDuration =
        Meter.CreateHistogram<double>("fitz.kv.operation.duration", "s");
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

    internal static Activity? StartMessaging(string operation, string destination, string kind = "messaging")
    {
        var activity = ActivitySource.StartActivity(
            $"{operation} {destination}",
            operation == "send" ? ActivityKind.Producer : ActivityKind.Consumer);

        if (activity?.IsAllDataRequested == true)
        {
            _ = activity.SetTag("messaging.system", "fitz");
            _ = activity.SetTag("messaging.destination.name", destination);
            _ = activity.SetTag("messaging.operation.type", operation);
            _ = activity.SetTag("messaging.operation.name", operation);
        }

        return activity;
    }

    internal static Activity? StartKv(string operation, string route)
    {
        var activity = ActivitySource.StartActivity($"KV {operation}", ActivityKind.Client);

        if (activity?.IsAllDataRequested == true)
        {
            _ = activity.SetTag("db.system", "fitz");
            _ = activity.SetTag("db.operation.name", operation);
            _ = activity.SetTag("messaging.destination.name", route);
        }

        return activity;
    }

    internal static void Finish(Activity? activity, string outcome, Exception? exception = null)
    {
        if (activity is null)
        {
            return;
        }

        _ = activity.SetTag("outcome", outcome);

        if (exception is not null)
        {
            _ = activity.SetTag("error.type", exception.GetType().Name);
            activity.SetStatus(ActivityStatusCode.Error, exception.GetType().Name);
        }
    }
}
