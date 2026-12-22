using System.Diagnostics;
using System.Globalization;

namespace Cntryl.Fitz.Observability;

/// <summary>
/// One observed client operation: its span, its duration, and what it waited for inside the client.
/// </summary>
/// <remarks>
/// Created only while something is listening. Call sites test <see cref="OperationInfo.IsEnabled"/>
/// first and take their ordinary path otherwise, so an unobserved operation allocates nothing.
/// Span attributes and metric tags carry the route scheme or a registered template, never an
/// exception message, key, value, or body.
/// </remarks>
sealed class FitzOperation : IDisposable
{
    static readonly AsyncLocal<FitzOperation?> Ambient = new();

    readonly OperationInfo _info;
    readonly FitzObservabilityOptions? _options;
    readonly string? _route;
    readonly string _destination;
    readonly FitzOperation? _previous;
    readonly long _started = Stopwatch.GetTimestamp();
    readonly DateTimeOffset _startedAt = DateTimeOffset.UtcNow;
    readonly bool _deferred;
    Activity? _activity;
    string _outcome = "canceled";
    string? _errorType;
    bool _failed;
    bool _discarded;
    bool _disposed;
    TimeSpan _gateWait;
    int _retries;
    int? _bodySize;

    FitzOperation(OperationInfo info, FitzObservabilityOptions? options, string? route, bool deferred)
    {
        _info = info;
        _options = options;
        _route = route;
        _destination = Destination(info, options, route);
        _deferred = deferred;
        _previous = Ambient.Value;
    }

    /// <summary>The operation the current asynchronous flow is performing, if it is observed.</summary>
    internal static FitzOperation? Current => Ambient.Value;

    /// <summary>
    /// The operation the current flow is performing, if it is <paramref name="info"/> and observed.
    /// Lets code beneath an operation report on it without carrying a reference that costs memory
    /// when nothing is listening.
    /// </summary>
    internal static FitzOperation? Performing(OperationInfo info) =>
        Ambient.Value is { _disposed: false } operation && ReferenceEquals(operation._info, info) ? operation : null;

    /// <summary>Starts observing an operation.</summary>
    /// <param name="info">The operation.</param>
    /// <param name="options">The client's observability options.</param>
    /// <param name="route">The route or pattern operated on, when there is exactly one.</param>
    /// <param name="parent">The remote parent of a delivered message.</param>
    /// <param name="deferred">
    /// Whether the span is created only when the operation completes, so that <see cref="Discard"/>
    /// leaves no span behind. Used for long polls.
    /// </param>
    internal static FitzOperation Start(
        OperationInfo info,
        FitzObservabilityOptions? options,
        string? route,
        ActivityContext parent = default,
        bool deferred = false
    )
    {
        var operation = new FitzOperation(info, options, route, deferred);

        if (!deferred)
            operation._activity = operation.StartActivity(parent, default);

        Ambient.Value = operation;
        return operation;
    }

    /// <summary>Makes this operation current again in a later segment of an asynchronous iterator.</summary>
    internal void Enter()
    {
        Ambient.Value = this;

        if (_activity is not null)
            Activity.Current = _activity;
    }

    internal void Succeed(string outcome = "success")
    {
        if (!_failed)
            _outcome = outcome;
    }

    internal void Fail(Exception error)
    {
        _failed = true;

        if (error is OperationCanceledException)
        {
            _outcome = "canceled";
            _errorType = "canceled";
            return;
        }

        var (code, symbol) = ErrorCode(error);
        _outcome = IsConflict(code) ? "conflict" : "error";
        _errorType = code?.ToString(CultureInfo.InvariantCulture) ?? symbol ?? error.GetType().Name;
    }

    /// <summary>Records a failure known only by its Fitz error code.</summary>
    internal void Fail(uint code)
    {
        _failed = true;
        _outcome = "error";
        _errorType = code.ToString(CultureInfo.InvariantCulture);
    }

    /// <summary>Ends the operation without a span, as for a long poll that found nothing.</summary>
    internal void Discard(string outcome)
    {
        Succeed(outcome);
        _discarded = true;
    }

    internal void AddGateWait(TimeSpan wait) => _gateWait += wait;

    internal void AddRetry() => _retries++;

    internal void SetBodySize(int size) => _bodySize = size;

    public void Dispose()
    {
        if (_disposed)
            return;

        _disposed = true;

        if (_deferred && !_discarded)
            _activity = StartActivity(default, _startedAt);

        RecordMetrics();
        FinishActivity();
        _activity?.Dispose();
        Ambient.Value = _previous;
    }

    /// <summary>Observes an operation that produces a value.</summary>
    internal static async Task<TResult> RunAsync<TState, TResult>(
        OperationInfo info,
        FitzObservabilityOptions? options,
        string? route,
        TState state,
        Func<TState, Task<TResult>> body
    )
    {
        using var operation = Start(info, options, route);

        try
        {
            var result = await body(state).ConfigureAwait(false);
            operation.Succeed();
            return result;
        }
        catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
        {
            operation.Fail(error);
            throw;
        }
    }

    /// <summary>Observes an operation that produces no value.</summary>
    internal static async Task RunAsync<TState>(
        OperationInfo info,
        FitzObservabilityOptions? options,
        string? route,
        TState state,
        Func<TState, Task> body
    )
    {
        using var operation = Start(info, options, route);

        try
        {
            await body(state).ConfigureAwait(false);
            operation.Succeed();
        }
        catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
        {
            operation.Fail(error);
            throw;
        }
    }

    /// <summary>Marks the receipt of a delivered message as a child of its sender's span.</summary>
    internal static void RecordDelivery(
        OperationInfo info,
        FitzObservabilityOptions? options,
        string route,
        ActivityContext parent
    )
    {
        if (!FitzDiagnostics.ActivitySource.HasListeners())
            return;

        // Nothing is measured: the receipt is a point in the trace, not a request with a duration.
        var previous = Activity.Current;
        var destination = Destination(info, options, route);

        using (var activity = FitzDiagnostics.ActivitySource.StartActivity(info.Kind, parent, name: $"{info.Name} {destination}"))
        {
            if (activity is { IsAllDataRequested: true })
                SetAttributes(activity, info, options, route, destination);
        }

        Activity.Current = previous;
    }

    static string Destination(OperationInfo info, FitzObservabilityOptions? options, string? route)
    {
        if (route is not null && options?.RouteTemplates is { } templates)
        {
            for (var index = 0; index < templates.Count; index++)
            {
                if (RouteValidation.MatchesPattern(route, templates[index]))
                    return templates[index];
            }
        }

        return info.Domain;
    }

    static (uint? Code, string? Symbol) ErrorCode(Exception error) => error switch
    {
        KvException kv => (kv.DomainCode, Known(kv.Code)),
        QueueException queue => (queue.DomainCode, Known(queue.Code)),
        StreamException stream => (stream.DomainCode, Known(stream.Code)),
        LeaseException lease => (lease.DomainCode, Known(lease.Code)),
        RpcException rpc => (rpc.DomainCode, Known(rpc.Code)),
        NoticeException notice => (notice.DomainCode, Known(notice.Code)),
        ScheduleException schedule => (schedule.DomainCode, Known(schedule.Code)),
        _ => (null, null),
    };

    static string? Known(string code) => code == "UNKNOWN" ? null : code;

    // KEY_EXISTS is the outcome of a lost insert-if-absent; the others of a lost optimistic write.
    const uint KvKeyExists = 1055;

    static bool IsConflict(uint? code) =>
        code is FitzErrorCodes.KvIsolationConflict or KvKeyExists or FitzErrorCodes.StreamConcurrencyConflict;

    Activity? StartActivity(ActivityContext parent, DateTimeOffset startTime)
    {
        if (!FitzDiagnostics.ActivitySource.HasListeners())
            return null;

        var name = ReferenceEquals(_destination, _info.Domain) ? _info.SpanName : $"{_info.Name} {_destination}";
        return FitzDiagnostics.ActivitySource.StartActivity(_info.Kind, parent, startTime: startTime, name: name);
    }

    static void SetAttributes(
        Activity activity,
        OperationInfo info,
        FitzObservabilityOptions? options,
        string? route,
        string destination
    )
    {
        if (info.IsMessaging)
        {
            _ = activity.SetTag("messaging.system", "fitz");
            _ = activity.SetTag("messaging.destination.name", destination);
            _ = activity.SetTag("messaging.operation.name", info.Name);

            if (info.MessagingType is not null)
                _ = activity.SetTag("messaging.operation.type", info.MessagingType);
        }
        else
        {
            if (info.Domain == "kv")
            {
                _ = activity.SetTag("db.system.name", "fitz");
                _ = activity.SetTag("db.operation.name", info.Name);
            }
            else
            {
                _ = activity.SetTag("fitz.operation.name", info.Name);
            }

            _ = activity.SetTag("fitz.route.template", destination);
        }

        if (options?.IncludeRouteInSpans == true && route is not null)
            _ = activity.SetTag("fitz.route", route);
    }

    void FinishActivity()
    {
        if (_activity is not { } activity)
            return;

        if (activity.IsAllDataRequested)
            SetAttributes(activity, _info, _options, _route, _destination);

        _ = activity.SetTag("outcome", _outcome);

        if (_errorType is not null)
        {
            _ = activity.SetTag("error.type", _errorType);

            if (_outcome != "canceled")
                _ = activity.SetStatus(ActivityStatusCode.Error, _errorType);
        }

        if (_gateWait > TimeSpan.Zero)
            _ = activity.SetTag("fitz.request_gate.wait", _gateWait.TotalSeconds);

        if (_retries > 0)
            _ = activity.SetTag("fitz.request.retry_count", _retries);

        if (_bodySize is { } size)
            _ = activity.SetTag("messaging.message.body.size", size);
    }

    void RecordMetrics()
    {
        var tags = new TagList
        {
            { "outcome", _outcome },
        };

        if (_info.IsMessaging)
        {
            tags.Add("messaging.system", "fitz");
            tags.Add("messaging.destination.name", _destination);
            tags.Add("messaging.operation.name", _info.Name);

            if (_info.MessagingType is not null)
                tags.Add("messaging.operation.type", _info.MessagingType);
        }
        else
        {
            tags.Add(_info.Domain == "kv" ? "db.operation.name" : "fitz.operation.name", _info.Name);
            tags.Add("fitz.route.template", _destination);
        }

        if (_errorType is not null)
            tags.Add("error.type", _errorType);

        _info.Duration.Record(Stopwatch.GetElapsedTime(_started).TotalSeconds, tags);

        if (_info.MessagingType == "send")
            FitzDiagnostics.MessagingSent.Add(1, tags);

        if (_info.Domain == "kv" && _outcome == "conflict")
            FitzDiagnostics.KvConflict.Add(1, tags);
    }
}
