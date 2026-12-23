using System.Collections.Concurrent;
using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class RequestMetricsTests
{
    [Fact]
    public async Task ShouldReportQueueDepthGivenSaturatedAdmissionWhenRequestIsRejected()
    {
        // Arrange
        await using var transport = new TestQueuedTransport();
        var meter = new RecordingMeter();
        await using var connection = new FitzConnection(new ClientConfig(transport.Url)
        {
            MaxInFlightRequests = 1,
            MaxRequestQueueSize = 1,
            Observability = new FitzObservabilityOptions(Meter: meter),
        }, () => transport);
        await connection.ConnectAsync();

        // Act
        var first = connection.RequestAsync(MessageTypes.KvGet, ReadOnlyMemory<byte>.Empty).AsTask();
        var second = connection.RequestAsync(MessageTypes.StreamRead, ReadOnlyMemory<byte>.Empty).AsTask();
        await Assert.ThrowsAsync<RequestQueueFullException>(
            () => connection.RequestAsync(MessageTypes.KvPut, ReadOnlyMemory<byte>.Empty).AsTask());
        transport.QueueResponse(MessageTypes.KvGet, [0]);
        transport.QueueResponse(MessageTypes.StreamRead, [1]);
        await Task.WhenAll(first, second);

        // Assert
        Assert.Contains(meter.Gauges, sample => sample == ("fitz.request_gate.in_flight", 1));
        Assert.Contains(meter.Gauges, sample => sample == ("fitz.request_gate.queued", 1));
        Assert.Equal(0, meter.Gauges.Last(sample => sample.Name == "fitz.request_gate.in_flight").Value);
        Assert.Equal(0, meter.Gauges.Last(sample => sample.Name == "fitz.request_gate.queued").Value);
        Assert.Contains(meter.Counters, sample => sample.Name == "fitz.request_gate.full" && sample.Value == 1);
        Assert.Equal(3, meter.Counters.Count(sample => sample.Name == "fitz.request.count"));
        Assert.Contains(meter.Counters, sample => sample == ("fitz.request.count", 1, "kv", "get", "success"));
        Assert.Contains(meter.Counters, sample => sample == ("fitz.request.count", 1, "kv", "put", "gate_rejected"));
        Assert.Contains(meter.Counters, sample => sample == ("fitz.request.count", 1, "stream", "read", "broker_error"));
        Assert.Equal(3, meter.Durations.Count);
    }

    [Fact]
    public async Task ShouldPublishLatestQueueDepthGivenReentrantMeterWhenRequestIsQueued()
    {
        // Arrange
        await using var transport = new TestQueuedTransport();
        var meter = new RecordingMeter();
        await using var connection = new FitzConnection(new ClientConfig(transport.Url)
        {
            MaxInFlightRequests = 1,
            MaxRequestQueueSize = 1,
            Observability = new FitzObservabilityOptions(Meter: meter),
        }, () => transport);
        await connection.ConnectAsync();
        Task? queued = null;
        meter.OnGauge = (name, value) =>
        {
            if (name == "fitz.request_gate.in_flight" && value == 1 && meter.OnGauge is not null)
            {
                meter.OnGauge = null;
                queued = connection.RequestAsync(MessageTypes.StreamRead, ReadOnlyMemory<byte>.Empty).AsTask();
            }
        };

        // Act
        var active = connection.RequestAsync(MessageTypes.KvGet, ReadOnlyMemory<byte>.Empty).AsTask();
        var depth = meter.Gauges.Last(sample => sample.Name == "fitz.request_gate.queued").Value;
        transport.QueueResponse(MessageTypes.KvGet, [0]);
        transport.QueueResponse(MessageTypes.StreamRead, [0]);
        await Task.WhenAll(active, queued!);

        // Assert
        Assert.Equal(1, depth);
    }

    [Fact]
    public async Task ShouldCountRequestGivenNoConnectionWhenReplyWouldOpenSomething()
    {
        // Arrange
        await using var transport = new TestQueuedTransport();
        var meter = new MeterRecorder();
        await using var client = new FitzClient(new ClientConfig(transport.Url)
        {
            TransportFactory = _ => transport,
            Reconnect = new ReconnectOptions(false),
            Observability = new FitzObservabilityOptions(Meter: meter),
        });

        // Act
        await Assert.ThrowsAsync<ConnectionException>(() => client.Lease.AcquireAsync("lease://prod/app/leader", TimeSpan.FromMinutes(1)));
        await Assert.ThrowsAsync<ConnectionException>(() => client.Kv.BeginAsync("kv://prod/app/rows"));
        await Assert.ThrowsAsync<ConnectionException>(() => client.Stream.BeginAsync("stream://prod/app/events"));
        await Assert.ThrowsAsync<ConnectionException>(() => client.Queue.ReserveAsync("queue://prod/app/jobs", TimeSpan.FromMinutes(1)));

        // Assert
        Assert.Equal(["acquire", "begin", "begin", "reserve"], meter.Attribute("fitz.request.count", "operation"));
        Assert.All(meter.Attribute("fitz.request.count", "outcome"), static outcome => Assert.Equal("not_sent", outcome));
        Assert.Equal(4, meter.Named("fitz.request.duration").Count);
    }

    [Fact]
    public async Task ShouldCountDroppedNotificationGivenNoSubscriptionWhenFrameArrives()
    {
        // Arrange
        await using var transport = new TestQueuedTransport();
        var meter = new RecordingMeter();
        await using var connection = new FitzConnection(new ClientConfig(transport.Url)
        {
            Observability = new FitzObservabilityOptions(Meter: meter),
        }, () => transport);
        await connection.ConnectAsync();

        // Act
        transport.QueueIncomingFrame(FrameCodec.Encode(MessageTypes.NoticeNotify, []));
        transport.QueueResponse(MessageTypes.KvGet, [0]);
        await connection.RequestAsync(MessageTypes.KvGet, ReadOnlyMemory<byte>.Empty);

        // Assert
        Assert.Contains(meter.Counters, sample =>
            sample == ("fitz.subscription.notification.received", 1, "notice", "notify", "received"));
        Assert.Contains(meter.Counters, sample =>
            sample == ("fitz.subscription.notification.dropped", 1, "notice", "notify", "no_handler"));
    }

    sealed class RecordingMeter : IFitzMeter
    {
        internal ConcurrentQueue<(string Name, long Value, string? Domain, string? Operation, string? Outcome)> Counters { get; } = new();
        internal ConcurrentQueue<(string Name, double Value)> Gauges { get; } = new();
        internal ConcurrentQueue<double> Durations { get; } = new();
        internal Action<string, double>? OnGauge { get; set; }

        public void Counter(string name, long value, IReadOnlyDictionary<string, object?>? attributes = null) =>
            Counters.Enqueue((name, value, attributes?["domain"] as string, attributes?["operation"] as string, attributes?["outcome"] as string));

        public void Histogram(string name, double value, IReadOnlyDictionary<string, object?>? attributes = null) =>
            Durations.Enqueue(value);

        public void Gauge(string name, double value, IReadOnlyDictionary<string, object?>? attributes = null)
        {
            Gauges.Enqueue((name, value));
            OnGauge?.Invoke(name, value);
        }
    }
}
