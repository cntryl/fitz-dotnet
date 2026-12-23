using System.Diagnostics.Metrics;
using Cntryl.Fitz.Connection;
using Cntryl.Fitz.DependencyInjection;
using Cntryl.Fitz.Observability;
using OpenTelemetry;
using OpenTelemetry.Metrics;

namespace Cntryl.Fitz.Core.Tests.Unit;

/// <summary>Measurements must tell fast calls from slow ones, and one busy domain from another.</summary>
[Collection("Telemetry")]
public sealed class MeasurementResolutionTests
{
    const string ActiveHandlers = "fitz.async_handlers.active";
    const string MarkerTag = "test.marker";
    static readonly TimeSpan Limit = TimeSpan.FromSeconds(5);

    [Fact]
    public void ShouldSeparateFastFromSlowCallsGivenNoViewsWhenDurationsAreExported()
    {
        // Arrange
        Histogram<double>[] durations =
        [
            FitzDiagnostics.MessagingDuration, FitzDiagnostics.KvDuration, FitzDiagnostics.StreamDuration,
            FitzDiagnostics.LeaseDuration, FitzDiagnostics.RpcDuration, FitzDiagnostics.ScheduleDuration,
        ];
        var exported = new List<Metric>();
        using var provider = Sdk.CreateMeterProviderBuilder().AddFitzInstrumentation().AddInMemoryExporter(exported).Build();
        var marker = new KeyValuePair<string, object?>(MarkerTag, Guid.NewGuid().ToString());

        // Act
        foreach (var duration in durations)
        {
            duration.Record(0.01, marker);
            duration.Record(1, marker);
        }

        provider.ForceFlush();
        var usedBuckets = durations
            .Select(duration => exported.Where(metric => metric.Name == duration.Name).Sum(metric => CountUsedBuckets(metric, marker.Value)))
            .ToArray();

        // Assert
        Assert.Equal([2, 2, 2, 2, 2, 2], usedBuckets);
    }

    [Fact]
    public async Task ShouldKeepBusyDomainGivenOtherDomainWhenItsHandlerFinishes()
    {
        // Arrange
        var idle = HeldSendTransport.Signal();
        var meter = new MeterRecorder
        {
            OnGauge = (name, value) =>
            {
                if (name == ActiveHandlers && value == 0)
                    idle.TrySetResult();
            },
        };
        await using var transport = new TestQueuedTransport();
        await using var connection = new FitzConnection(
            new ClientConfig(transport.Url) { Observability = new FitzObservabilityOptions(Meter: meter) }, () => transport);
        var release = HeldSendTransport.Signal();
        Assert.True(connection.TryDispatchAsyncHandler("rpc", async _ => await release.Task));

        // Act
        Assert.True(connection.TryDispatchAsyncHandler("stream", static _ => ValueTask.CompletedTask));
        await idle.Task.WaitAsync(Limit);
        var active = meter.Named(ActiveHandlers);
        release.SetResult();

        // Assert
        Assert.Equal(1, Assert.Single(active, measurement => Domain(measurement) == "rpc").Value);
        Assert.Contains(active, measurement => Domain(measurement) == "stream" && measurement.Value == 0);
    }

    static string? Domain(MeterRecorder.Measurement measurement) => measurement.Attributes?.GetValueOrDefault("domain") as string;

    // Counts only this test's measurements: the instruments are shared by the whole process.
    static int CountUsedBuckets(Metric metric, object? marker)
    {
        var used = 0;

        foreach (ref readonly var point in metric.GetMetricPoints())
        {
            var isMarked = false;

            foreach (var tag in point.Tags)
                isMarked |= tag.Key == MarkerTag && Equals(tag.Value, marker);

            if (!isMarked)
                continue;

            foreach (var bucket in point.GetHistogramBuckets())
            {
                if (bucket.BucketCount > 0)
                    used++;
            }
        }

        return used;
    }
}
