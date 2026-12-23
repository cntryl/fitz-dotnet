using System.Collections.Concurrent;

namespace Cntryl.Fitz.Core.Tests.Unit;

/// <summary>Keeps every measurement that reaches a client's configured meter.</summary>
sealed class MeterRecorder : IFitzMeter
{
    readonly ConcurrentQueue<Measurement> _measurements = new();

    /// <summary>Runs after a gauge has been recorded.</summary>
    internal Action<string, double>? OnGauge { get; init; }

    internal IReadOnlyList<Measurement> Named(string name) => [.. _measurements.Where(measurement => measurement.Name == name)];

    internal IReadOnlyList<string?> Attribute(string name, string attribute) =>
        [.. Named(name).Select(measurement => measurement.Attributes?.GetValueOrDefault(attribute) as string)];

    public void Counter(string name, long value, IReadOnlyDictionary<string, object?>? attributes = null) =>
        _measurements.Enqueue(new Measurement(name, value, attributes));

    public void Histogram(string name, double value, IReadOnlyDictionary<string, object?>? attributes = null) =>
        _measurements.Enqueue(new Measurement(name, value, attributes));

    public void Gauge(string name, double value, IReadOnlyDictionary<string, object?>? attributes = null)
    {
        _measurements.Enqueue(new Measurement(name, value, attributes));
        OnGauge?.Invoke(name, value);
    }

    internal sealed record Measurement(string Name, double Value, IReadOnlyDictionary<string, object?>? Attributes);
}
