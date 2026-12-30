using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Collections.ObjectModel;
using System.Diagnostics;
using Cntryl.Fitz.DependencyInjection;
using Cntryl.Fitz.Protocol;
using OpenTelemetry;
using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;

namespace Cntryl.Fitz.Core.Tests.Unit;

/// <summary>A broker peer that answers every request with the reply scripted for its type.</summary>
sealed class ScriptedBroker : ITransport
{
    readonly TestQueuedTransport _inner = new() { AutoHello = false };
    readonly uint[] _capabilities;
    int _sent;

    internal ScriptedBroker(bool traceContext = false) =>
        _capabilities = traceContext ? [1, 2, 3, 5] : [1, 2, 3];

    /// <summary>Replies by message type; a type with no script gets a bare success status.</summary>
    internal ConcurrentDictionary<ushort, Func<byte[]?>> Replies { get; } = new();

    internal ConcurrentQueue<Frame> Requests { get; } = new();

    public Uri Url { get; } = new("ws://broker.test:4090/ws");

    public Task ConnectAsync(CancellationToken ct = default) => _inner.ConnectAsync(ct);

    public async Task SendAsync(ReadOnlyMemory<byte> data, CancellationToken ct = default)
    {
        var frame = FrameCodec.DecodeStrict(data.ToArray());
        await _inner.SendAsync(data, ct);
        Interlocked.Increment(ref _sent);

        if (frame.MessageType == MessageTypes.Connect)
        {
            _inner.QueueIncomingFrame(Hello());
            return;
        }

        Requests.Enqueue(frame);

        if (frame.CorrelationId == 0 || frame.MessageType is MessageTypes.RpcRequest or MessageTypes.RpcCancel)
            return;

        var reply = Replies.TryGetValue(frame.MessageType, out var script) ? script() : [0];

        if (reply is not null)
            Answer(frame, reply);
    }

    internal void Answer(Frame request, byte[] reply) =>
        _inner.QueueIncomingFrame(FrameCodec.Encode(
            request.MessageType, reply, FrameCodec.ResponseFinalFlag, request.CorrelationId));

    internal void Deliver(ushort messageType, byte[] core, byte[]? traceValue = null, ulong correlationId = 0) =>
        _inner.QueueIncomingFrame(traceValue is null
            ? FrameCodec.Encode(messageType, core, correlationId: correlationId)
            : FrameCodec.Encode(messageType, ExtensionCodec.Encode(core, 1, traceValue), ExtensionCodec.PresentFlag, correlationId));

    internal void Drop() => _inner.QueueClosed();

    public ValueTask<PooledFrame> ReceiveAsync(CancellationToken ct = default) => _inner.ReceiveAsync(ct);

    public Task CloseAsync(CancellationToken ct = default) => Task.CompletedTask;

    public ValueTask DisposeAsync() => _inner.DisposeAsync();

    byte[] Hello()
    {
        var core = new byte[22];
        BinaryPrimitives.WriteUInt16BigEndian(core, 3);
        BinaryPrimitives.WriteUInt32BigEndian(core.AsSpan(6), 1024 * 1024);
        BinaryPrimitives.WriteUInt32BigEndian(core.AsSpan(10), 64);
        BinaryPrimitives.WriteUInt64BigEndian(core.AsSpan(14), 1);
        using var list = new BinaryBufferWriter();
        list.WriteU16((ushort)_capabilities.Length);

        foreach (var capability in _capabilities)
            list.WriteU32(capability);

        return FrameCodec.Encode(MessageTypes.Hello, ExtensionCodec.Encode(core, 1, list.WrittenSpan), ExtensionCodec.PresentFlag);
    }

    internal delegate void WritePayload(ref BinaryBufferWriter writer);

    internal static byte[] Bytes(WritePayload write)
    {
        var writer = new BinaryBufferWriter();

        try
        {
            write(ref writer);
            return writer.Build();
        }
        finally
        {
            writer.Dispose();
        }
    }

    internal static byte[] TraceValue(string traceParent, string traceState = "") => Bytes((ref BinaryBufferWriter writer) =>
    {
        writer.WriteString(traceParent);
        writer.WriteString(traceState);
    });
}

/// <summary>In-memory OpenTelemetry exporters subscribed through AddFitzInstrumentation.</summary>
sealed class TelemetryCapture : IDisposable
{
    internal const string ApplicationSource = "Cntryl.Fitz.Tests.Application";
    internal static readonly ActivitySource Application = new(ApplicationSource);

    readonly TracerProvider _tracer;
    readonly MeterProvider _meter;
    readonly ExportedSpans _spans = [];
    readonly List<Metric> _metrics = [];

    internal TelemetryCapture()
    {
        _tracer = Sdk.CreateTracerProviderBuilder()
            .AddFitzInstrumentation()
            .AddSource(ApplicationSource)
            .AddInMemoryExporter(_spans)
            .Build();
        _meter = Sdk.CreateMeterProviderBuilder()
            .AddFitzInstrumentation()
            .AddInMemoryExporter(_metrics, options => options.TemporalityPreference = MetricReaderTemporalityPreference.Delta)
            .Build();
    }

    internal IReadOnlyList<Activity> Spans => [.. _spans.Snapshot().Where(span => span.Source.Name == "Cntryl.Fitz")];

    internal Activity Single(string name) => Assert.Single(Spans, span => span.DisplayName == name);

    /// <summary>Exports and returns every metric point's instrument name and tags.</summary>
    internal List<(string Instrument, Dictionary<string, object?> Tags)> Points()
    {
        _meter.ForceFlush();
        var points = new List<(string, Dictionary<string, object?>)>();

        foreach (var metric in _metrics)
        {
            foreach (ref readonly var point in metric.GetMetricPoints())
            {
                var tags = new Dictionary<string, object?>(StringComparer.Ordinal);

                foreach (var tag in point.Tags)
                    tags[tag.Key] = tag.Value;

                points.Add((metric.Name, tags));
            }
        }

        return points;
    }

    internal static object? Tag(Activity span, string name) => span.GetTagItem(name);

    public void Dispose()
    {
        _tracer.Dispose();
        _meter.Dispose();
    }
}

// The exporter adds on whichever thread ends a span while a test is reading.
sealed class ExportedSpans : Collection<Activity>
{
    readonly Lock _gate = new();

    internal Activity[] Snapshot()
    {
        lock (_gate)
            return [.. this];
    }

    protected override void InsertItem(int index, Activity item)
    {
        lock (_gate)
            base.InsertItem(Count, item);
    }
}
