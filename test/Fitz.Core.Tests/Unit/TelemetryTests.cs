using System.Diagnostics;
using Cntryl.Fitz.Domains.Stream;
using Cntryl.Fitz.Observability;
using Cntryl.Fitz.Protocol;
using static Cntryl.Fitz.Core.Tests.Unit.ScriptedBroker;
using static Cntryl.Fitz.Core.Tests.Unit.TelemetryCapture;

namespace Cntryl.Fitz.Core.Tests.Unit;

// ActivitySource and Meter are process-wide, so these tests run while no other test does.
[CollectionDefinition("Telemetry", DisableParallelization = true)]
[Collection("Telemetry")]
public sealed class TelemetryTests
{
    const string Secret = "s3cr3t";

    static async Task<FitzClient> ConnectAsync(ScriptedBroker broker, FitzObservabilityOptions? observability = null, int? maxInFlight = null)
    {
        var config = new ClientConfig(broker.Url)
        {
            TransportFactory = _ => broker,
            Reconnect = new ReconnectOptions(Enabled: false),
            Observability = observability,
        };

        if (maxInFlight is { } limit)
            config = config with { MaxInFlightRequests = limit };

        var client = new FitzClient(config);
        await client.ConnectAsync();
        return client;
    }

    static ScriptedBroker DomainBroker(bool traceContext = false)
    {
        var broker = new ScriptedBroker(traceContext);
        broker.Replies[MessageTypes.KvBegin] = () => Bytes((ref BinaryBufferWriter writer) => { writer.WriteU8(0); writer.WriteU64(7); });
        broker.Replies[MessageTypes.StreamBegin] = () => Bytes((ref BinaryBufferWriter writer) => { writer.WriteU8(0); writer.WriteU64(9); writer.WriteU32(0); });
        broker.Replies[MessageTypes.StreamAppend] = () => Bytes((ref BinaryBufferWriter writer) => { writer.WriteU8(0); writer.WriteU32(8); writer.WriteU64(1); });
        broker.Replies[MessageTypes.LeaseAcquire] = () => Bytes((ref BinaryBufferWriter writer) => { writer.WriteU8(0); writer.WriteU8(0); writer.WriteU64(3); });
        broker.Replies[MessageTypes.QueueEnqueue] = () => Bytes((ref BinaryBufferWriter writer) => { writer.WriteU8(0); writer.WriteU64(11); });
        return broker;
    }

    static byte[] Reserved(params byte[][] bodies) => Bytes((ref BinaryBufferWriter writer) =>
    {
        writer.WriteU8(0);
        writer.WriteU32((uint)bodies.Length);

        foreach (var body in bodies)
        {
            writer.WriteU64(1);
            writer.WriteU64(2);
            writer.WriteLengthPrefixed(body);
        }
    });

    static byte[] Failure(uint code, string message) => Bytes((ref BinaryBufferWriter writer) =>
    {
        writer.WriteU8(1);
        writer.WriteU16((ushort)code);
        writer.WriteU8(0);
        writer.WriteU8(0);
        writer.WriteString(message);
    });

    [Theory]
    [InlineData("put kv", "fitz.kv.operation.duration")]
    [InlineData("append stream", "fitz.stream.operation.duration")]
    [InlineData("acquire lease", "fitz.lease.operation.duration")]
    [InlineData("create schedule", "fitz.schedule.operation.duration")]
    [InlineData("send queue", "messaging.client.operation.duration")]
    [InlineData("send notice", "messaging.client.operation.duration")]
    [InlineData("call rpc", "fitz.rpc.operation.duration")]
    public async Task ShouldExportOneSpanAndDurationGivenOneCallWhenEachDomainIsUsed(string spanName, string instrument)
    {
        // Arrange
        await using var broker = DomainBroker();
        await using var client = await ConnectAsync(broker);
        using var telemetry = new TelemetryCapture();

        ArgumentNullException.ThrowIfNull(spanName);

        // Act
        switch (spanName)
        {
            case "put kv":
                await using (var transaction = await client.Kv.BeginAsync("kv://acme/users/profile"))
                {
                    await transaction.PutAsync("k"u8.ToArray(), "v"u8.ToArray());
                }

                break;
            case "append stream":
                await using (var session = await client.Stream.BeginAsync("stream://acme/orders/events"))
                {
                    await session.AppendAsync(0, "body"u8.ToArray());
                }

                break;
            case "acquire lease":
                _ = await client.Lease.AcquireAsync("lease://acme/jobs/leader", TimeSpan.FromSeconds(30));
                break;
            case "create schedule":
                await client.Schedule.CreateAsync("schedule://acme/jobs/nightly/run", "* * * * *", ScheduleDeliveryMode.Once, "p"u8.ToArray());
                break;
            case "send queue":
                await client.Queue.EnqueueAsync("queue://acme/orders/created", "body"u8.ToArray());
                break;
            case "send notice":
                await client.Notice.PublishAsync("notice://acme/orders/created", "body"u8.ToArray());
                break;
            default:
                await CallRpcAsync(client, broker);
                break;
        }

        // Assert
        var span = telemetry.Single(spanName);
        var operation = spanName.Split(' ')[0];
        Assert.Equal("success", Tag(span, "outcome"));
        Assert.True(span.Duration > TimeSpan.Zero);
        Assert.Equal(spanName == "send queue" || spanName == "send notice" ? ActivityKind.Producer : ActivityKind.Client, span.Kind);
        Assert.Single(telemetry.Points(), point => point.Instrument == instrument &&
            point.Tags.ContainsValue(operation) && (string?)point.Tags["outcome"] == "success");
    }

    static async Task CallRpcAsync(FitzClient client, ScriptedBroker broker)
    {
        var reading = Task.Run(async () =>
        {
            await foreach (var _ in client.Rpc.CallStreamingAsync("rpc://acme/math/add", "1"u8.ToArray()))
            {
            }
        });
        var request = await NextRequestAsync(broker, MessageTypes.RpcRequest);
        var core = ExtensionCodec.Decode(request).Core.ToArray();
        broker.Deliver(MessageTypes.RpcResponse, Bytes((ref BinaryBufferWriter writer) =>
        {
            writer.WriteBytes(core.AsSpan(0, 16));
            writer.WriteU64(0);
            writer.WriteU8(1);
            writer.WriteLengthPrefixed("2"u8);
        }));
        await reading.WaitAsync(TimeSpan.FromSeconds(5));
    }

    static async Task<Frame> NextRequestAsync(ScriptedBroker broker, ushort messageType)
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));

        while (true)
        {
            var matches = broker.Requests.Where(frame => frame.MessageType == messageType).ToArray();

            if (matches.Length > 0)
                return matches[^1];

            await Task.Delay(5, deadline.Token);
        }
    }

    [Fact]
    public async Task ShouldExportSpanPerRequestGivenQueueItemsWhenReservedAndSettled()
    {
        // Arrange
        await using var broker = DomainBroker();
        broker.Replies[MessageTypes.QueueReserve] = () => Reserved("a"u8.ToArray(), "b"u8.ToArray());
        await using var client = await ConnectAsync(broker);
        using var telemetry = new TelemetryCapture();

        // Act
        var items = await client.Queue.ReserveAsync("queue://acme/orders/created", TimeSpan.FromSeconds(30), batchSize: 2);
        await items[0].ExtendAsync(TimeSpan.FromSeconds(30));
        await items[0].CompleteAsync();
        await items[1].NackAsync();

        // Assert
        Assert.Equal(["receive queue", "extend queue", "complete queue", "nack queue"], telemetry.Spans.Select(span => span.DisplayName));
        Assert.All(telemetry.Spans, span => Assert.Equal("success", Tag(span, "outcome")));
        Assert.Equal("settle", Tag(telemetry.Single("complete queue"), "messaging.operation.type"));
    }

    [Fact]
    public async Task ShouldExportNoSpanGivenIdleLongPollWhenNothingIsReserved()
    {
        // Arrange
        await using var broker = DomainBroker();
        broker.Replies[MessageTypes.QueueReserve] = () => Reserved();
        await using var client = await ConnectAsync(broker);
        using var telemetry = new TelemetryCapture();

        // Act
        for (var poll = 0; poll < 3; poll++)
            _ = await client.Queue.ReserveAsync("queue://acme/orders/created", TimeSpan.FromSeconds(30), wait: TimeSpan.FromSeconds(1));

        // Assert
        Assert.Empty(telemetry.Spans);
        Assert.Contains(telemetry.Points(), point => (string?)point.Tags.GetValueOrDefault("outcome") == "empty");
    }

    [Fact]
    public async Task ShouldExportReceiveSpanGivenLongPollWhenAnItemArrives()
    {
        // Arrange
        await using var broker = DomainBroker();
        broker.Replies[MessageTypes.QueueReserve] = () => Reserved("a"u8.ToArray());
        await using var client = await ConnectAsync(broker);
        using var telemetry = new TelemetryCapture();
        using var request = Application.StartActivity("request");

        // Act
        _ = await client.Queue.ReserveAsync("queue://acme/orders/created", TimeSpan.FromSeconds(30), wait: TimeSpan.FromSeconds(1));

        // Assert
        var span = telemetry.Single("receive queue");
        Assert.Equal(request!.SpanId, span.ParentSpanId);
        Assert.Same(request, Activity.Current);
    }

    [Fact]
    public async Task ShouldExportNoSpanGivenPeriodicReconciliationWhenObservingLeases()
    {
        // Arrange
        await using var broker = DomainBroker();
        broker.Replies[MessageTypes.LeaseSubscribe] = () => Bytes((ref BinaryBufferWriter writer) => { writer.WriteU8(0); writer.WriteU64(5); });
        broker.Replies[MessageTypes.LeaseList] = () => Bytes((ref BinaryBufferWriter writer) => { writer.WriteU8(0); writer.WriteU32(0); writer.WriteU8(0); });
        await using var client = await ConnectAsync(broker);
        using var telemetry = new TelemetryCapture();

        // Act
        await using var observer = await client.Lease.ObserveAsync("lease://acme/jobs/*", new LeaseObserveOptions
        {
            ReconciliationInterval = TimeSpan.FromMilliseconds(20),
        });
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));

        while (broker.Requests.Count(frame => frame.MessageType == MessageTypes.LeaseList) < 4)
            await Task.Delay(10, deadline.Token);

        // Assert
        Assert.Single(telemetry.Spans, span => span.DisplayName == "list lease");
    }

    [Theory]
    [InlineData(1053u)]
    [InlineData(1055u)]
    public async Task ShouldReportConflictOutcomeGivenLostCompareAndSetWhenCommitting(uint code)
    {
        // Arrange
        await using var broker = DomainBroker();
        broker.Replies[MessageTypes.KvCommit] = () => Failure(code, "lost " + Secret);
        await using var client = await ConnectAsync(broker);
        using var telemetry = new TelemetryCapture();
        await using var transaction = await client.Kv.BeginAsync("kv://acme/users/profile");

        // Act
        var error = await Record.ExceptionAsync(() => transaction.CommitAsync(KvDurability.Sync));

        // Assert
        Assert.IsType<KvException>(error);
        var span = telemetry.Single("commit kv");
        Assert.Equal("conflict", Tag(span, "outcome"));
        Assert.Equal(code.ToString(System.Globalization.CultureInfo.InvariantCulture), Tag(span, "error.type"));
        Assert.Equal(ActivityStatusCode.Error, span.Status);
        Assert.Single(telemetry.Points(), point => point.Instrument == "fitz.kv.conflict");
    }

    [Fact]
    public async Task ShouldRecordDurationAndErrorCodeGivenFailedEnqueueWhenPublishing()
    {
        // Arrange
        await using var broker = DomainBroker();
        broker.Replies[MessageTypes.QueueEnqueue] = () => Failure(FitzErrorCodes.QueueFull, "full " + Secret);
        await using var client = await ConnectAsync(broker);
        using var telemetry = new TelemetryCapture();

        // Act
        var error = await Record.ExceptionAsync(() => client.Queue.EnqueueAsync("queue://acme/orders/created", "body"u8.ToArray()));

        // Assert
        Assert.IsType<QueueException>(error);
        Assert.Equal("4005", Tag(telemetry.Single("send queue"), "error.type"));
        var points = telemetry.Points();

        foreach (var instrument in new[] { "messaging.client.operation.duration", "messaging.client.sent.messages" })
        {
            var point = Assert.Single(points, point => point.Instrument == instrument);
            Assert.Equal("4005", point.Tags["error.type"]);
            Assert.Equal("error", point.Tags["outcome"]);
        }
    }

    [Fact]
    public async Task ShouldShowGateWaitOnSpanGivenFullRequestGateWhenWaiting()
    {
        // Arrange
        await using var broker = DomainBroker();
        broker.Replies[MessageTypes.ScheduleCancel] = () => null;
        await using var client = await ConnectAsync(broker, maxInFlight: 2);
        using var telemetry = new TelemetryCapture();
        using var cancellation = new CancellationTokenSource();
        var holding = client.Schedule.CancelAsync("schedule://acme/jobs/nightly/run", cancellation.Token);
        var held = await NextRequestAsync(broker, MessageTypes.ScheduleCancel);

        // Act
        var waiting = client.Queue.EnqueueAsync("queue://acme/orders/created", "body"u8.ToArray());
        await Task.Delay(100);
        await cancellation.CancelAsync();
        broker.Answer(held, [0]);
        _ = await waiting.WaitAsync(TimeSpan.FromSeconds(5));
        _ = await Record.ExceptionAsync(() => holding);

        // Assert
        Assert.True(Assert.IsType<double>(Tag(telemetry.Single("send queue"), "fitz.request_gate.wait")) >= 0.05);
        var canceled = telemetry.Single("cancel schedule");
        Assert.Equal("canceled", Tag(canceled, "outcome"));
        Assert.Null(Tag(canceled, "fitz.request_gate.wait"));
    }

    [Fact]
    public async Task ShouldShowRetryCountOnSpanGivenLostConnectionWhenReading()
    {
        // Arrange
        await using var first = DomainBroker();
        await using var second = DomainBroker();
        first.Replies[MessageTypes.LeaseQuery] = () =>
        {
            first.Drop();
            return null;
        };
        second.Replies[MessageTypes.LeaseQuery] = () => Bytes((ref BinaryBufferWriter writer) => { writer.WriteU8(0); writer.WriteU8(0); writer.WriteU32(0); });
        var sessions = 0;
        await using var client = new FitzClient(new ClientConfig(first.Url)
        {
            TransportFactory = _ => ++sessions == 1 ? first : second,
            Reconnect = new ReconnectOptions(true, Backoff: TimeSpan.FromMilliseconds(5), MaxBackoff: TimeSpan.FromMilliseconds(5)),
            Retry = new RetryOptions(Enabled: true, MaxAttempts: 2, Backoff: TimeSpan.FromMilliseconds(100)),
        });
        await client.ConnectAsync();
        using var telemetry = new TelemetryCapture();

        // Act
        _ = await client.Lease.QueryAsync("lease://acme/jobs/leader");

        // Assert
        Assert.Equal(1, Tag(telemetry.Single("query lease"), "fitz.request.retry_count"));
    }

    [Fact]
    public async Task ShouldNameByTemplateGivenRegisteredTemplateWhenRouteMatches()
    {
        // Arrange
        await using var broker = DomainBroker();
        await using var client = await ConnectAsync(broker, new FitzObservabilityOptions
        {
            RouteTemplates = ["queue://*/orders/*"],
            IncludeRouteInSpans = true,
        });
        using var telemetry = new TelemetryCapture();

        // Act
        await client.Queue.EnqueueAsync("queue://acme/orders/created", "body"u8.ToArray());

        // Assert
        var span = telemetry.Single("send queue://*/orders/*");
        Assert.Equal("queue://*/orders/*", Tag(span, "messaging.destination.name"));
        Assert.Equal("queue://acme/orders/created", Tag(span, "fitz.route"));
        Assert.All(telemetry.Points(), point => Assert.DoesNotContain("queue://acme/orders/created", point.Tags.Values));
    }

    [Fact]
    public async Task ShouldNameByTemplateGivenRegisteredTemplateWhenStreamSessionIsUsed()
    {
        // Arrange
        await using var broker = DomainBroker();
        broker.Replies[MessageTypes.StreamCommit] = () => new byte[5];
        await using var client = await ConnectAsync(broker, new FitzObservabilityOptions
        {
            RouteTemplates = ["stream://*/orders/*"],
            IncludeRouteInSpans = true,
        });
        using var telemetry = new TelemetryCapture();

        // Act
        await using (var session = await client.Stream.BeginAsync("stream://acme/orders/created", "metadata"u8.ToArray()))
        {
            await session.AppendAsync(0, "body"u8.ToArray());
            await session.CommitAsync(StreamCommitMode.Sync);
        }

        // Assert
        Assert.All(["begin", "append", "commit"], operation =>
        {
            var span = telemetry.Single($"{operation} stream://*/orders/*");
            Assert.Equal("stream://*/orders/*", Tag(span, "fitz.route.template"));
            Assert.Equal("stream://acme/orders/created", Tag(span, "fitz.route"));
        });
    }

    [Theory]
    [InlineData(false, false, false)]
    [InlineData(true, false, true)]
    [InlineData(false, true, true)]
    public async Task ShouldKeepRouteOnlyGivenOptionsThatUseItWhenStreamSessionBegins(bool includeRoute, bool template, bool expected)
    {
        // Arrange
        await using var broker = DomainBroker();
        await using var client = await ConnectAsync(broker, new FitzObservabilityOptions
        {
            RouteTemplates = template ? ["stream://*/orders/*"] : [],
            IncludeRouteInSpans = includeRoute,
        });

        // Act
        await using var session = await client.Stream.BeginAsync("stream://acme/orders/created");

        // Assert
        Assert.Equal(expected, session is RoutedStreamSession);
    }

    [Fact]
    public async Task ShouldOmitKeysValuesBodiesAndRoutesGivenDefaultOptionsWhenOperationsSucceedOrFail()
    {
        // Arrange
        await using var broker = DomainBroker();
        broker.Replies[MessageTypes.KvCommit] = () => Failure(1053, $"lost kv://{Secret}/{Secret}/{Secret}");
        broker.Replies[MessageTypes.QueueReserve] = () => Reserved(System.Text.Encoding.UTF8.GetBytes(Secret));
        await using var client = await ConnectAsync(broker);
        using var telemetry = new TelemetryCapture();
        var secret = System.Text.Encoding.UTF8.GetBytes(Secret);

        // Act
        await using (var transaction = await client.Kv.BeginAsync($"kv://{Secret}/{Secret}/{Secret}"))
        {
            await transaction.PutAsync(secret, secret);
            _ = await transaction.GetAsync(secret);
            _ = await Record.ExceptionAsync(() => transaction.CommitAsync(KvDurability.Sync));
        }

        await using (var session = await client.Stream.BeginAsync($"stream://{Secret}/{Secret}/{Secret}", secret))
        {
            await session.AppendAsync(0, secret, secret, Secret);
        }

        await client.Queue.EnqueueAsync($"queue://{Secret}/{Secret}/{Secret}", secret);
        var items = await client.Queue.ReserveAsync($"queue://{Secret}/{Secret}/{Secret}", TimeSpan.FromSeconds(30));
        await items[0].CompleteAsync();
        await client.Notice.PublishAsync($"notice://{Secret}/{Secret}/{Secret}", secret);
        _ = await client.Lease.AcquireAsync($"lease://{Secret}/{Secret}/{Secret}", TimeSpan.FromSeconds(30));
        await client.Schedule.CreateAsync($"schedule://{Secret}/{Secret}/{Secret}/{Secret}", "* * * * *", ScheduleDeliveryMode.Once, secret);
        _ = await Record.ExceptionAsync(() => client.Kv.BeginAsync($"not-a-route-{Secret}"));

        // Assert
        Assert.True(telemetry.Spans.Count >= 12);

        foreach (var span in telemetry.Spans)
        {
            Assert.DoesNotContain(Secret, span.DisplayName, StringComparison.Ordinal);
            Assert.DoesNotContain(Secret, span.StatusDescription ?? string.Empty, StringComparison.Ordinal);
            Assert.DoesNotContain(span.TagObjects, tag => tag.Value?.ToString()?.Contains(Secret, StringComparison.Ordinal) == true);
            Assert.Empty(span.Events);
            Assert.Empty(span.Baggage);
        }

        Assert.All(telemetry.Points(), point => Assert.DoesNotContain(point.Tags,
            tag => tag.Value?.ToString()?.Contains(Secret, StringComparison.Ordinal) == true));
    }

    [Fact]
    public async Task ShouldSendContextOfOperationSpanGivenNegotiatedCapabilityWhenRequesting()
    {
        // Arrange
        await using var broker = DomainBroker(traceContext: true);
        await using var client = await ConnectAsync(broker);
        using var telemetry = new TelemetryCapture();
        using var request = Application.StartActivity("request");
        request!.TraceStateString = "vendor=1";

        // Act
        await client.Queue.EnqueueAsync("queue://acme/orders/created", "body"u8.ToArray(), new QueueEnqueueOptions { TimeToLive = TimeSpan.FromHours(2) });
        await client.Queue.EnqueueAsync("queue://acme/orders/created", "body"u8.ToArray());
        await client.Notice.PublishAsync("notice://acme/orders/created", "body"u8.ToArray());

        // Assert
        var sends = telemetry.Spans.Where(span => span.DisplayName == "send queue").ToArray();
        var frames = broker.Requests.ToArray();
        var withTtl = Fields(frames[0]);
        Assert.Equal([1, 2], withTtl.Select(field => (int)field.Id));
        Assert.Equal(TraceValue(sends[0].Id!, "vendor=1"), withTtl[1].Value);
        var withoutTtl = Assert.Single(Fields(frames[1]));
        Assert.Equal(2, withoutTtl.Id);
        Assert.Equal(TraceValue(sends[1].Id!, "vendor=1"), withoutTtl.Value);
        var notice = Assert.Single(Fields(frames[2]));
        Assert.Equal(1, notice.Id);
        Assert.Equal(TraceValue(telemetry.Single("send notice").Id!, "vendor=1"), notice.Value);
        Assert.All(sends, send => Assert.Equal(request.SpanId, send.ParentSpanId));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ShouldSendNothingExtraGivenUnnegotiatedCapabilityOrNoContextWhenRequesting(bool negotiated)
    {
        // Arrange
        await using var broker = DomainBroker(traceContext: negotiated);
        await using var client = await ConnectAsync(broker);
        using var telemetry = negotiated ? null : new TelemetryCapture();
        Activity.Current = null;

        // Act
        await client.Queue.EnqueueAsync("queue://acme/orders/created", "body"u8.ToArray());

        // Assert
        var frame = Assert.Single(broker.Requests);
        Assert.Equal(0, frame.Flags);
        Assert.Equal(Bytes((ref BinaryBufferWriter writer) =>
        {
            writer.WriteString("queue://acme/orders/created");
            writer.WriteLengthPrefixed("body"u8);
            writer.WriteU8(0);
        }), frame.Payload.ToArray());
    }

    [Fact]
    public async Task ShouldSkipContextGivenValueOverTheLimitWhenRequesting()
    {
        // Arrange
        await using var broker = DomainBroker(traceContext: true);
        await using var client = await ConnectAsync(broker);
        using var telemetry = new TelemetryCapture();
        using var request = Application.StartActivity("request");
        request!.TraceStateString = "vendor=" + new string('x', 1024);

        // Act
        await client.Queue.EnqueueAsync("queue://acme/orders/created", "body"u8.ToArray());

        // Assert
        Assert.Equal(0, Assert.Single(broker.Requests).Flags);
    }

    [Fact]
    public async Task ShouldParentOnPublisherGivenDeliveredNoticeContextWhenReceiving()
    {
        // Arrange
        const string parent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
        await using var broker = DomainBroker(traceContext: true);
        broker.Replies[MessageTypes.NoticeSubscribe] = () => Bytes((ref BinaryBufferWriter writer) => { writer.WriteU8(0); writer.WriteU8(1); writer.WriteU64(5); });
        await using var client = await ConnectAsync(broker);
        using var telemetry = new TelemetryCapture();
        await using var subscription = await client.Notice.SubscribeAsync("notice://acme/orders/created");
        var notify = Bytes((ref BinaryBufferWriter writer) =>
        {
            writer.WriteU64(5);
            writer.WriteString("notice://acme/orders/created");
            writer.WriteLengthPrefixed("body"u8);
        });

        // Act
        broker.Deliver(MessageTypes.NoticeNotify, notify, TraceValue(parent, "vendor=1"));
        broker.Deliver(MessageTypes.NoticeNotify, notify, "not a trace context"u8.ToArray());
        broker.Deliver(MessageTypes.NoticeNotify, notify);
        var messages = new List<NoticeMessage>();
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));

        await foreach (var message in subscription.WithCancellation(deadline.Token))
        {
            messages.Add(message);

            if (messages.Count == 3)
                break;
        }

        // Assert
        Assert.Equal(ActivityContext.Parse(parent, "vendor=1").TraceId, messages[0].TraceContext!.Value.TraceId);
        Assert.Null(messages[1].TraceContext);
        Assert.Null(messages[2].TraceContext);
        var receive = telemetry.Single("receive notice");
        Assert.Equal("b7ad6b7169203331", receive.ParentSpanId.ToHexString());
        Assert.Equal(ActivityKind.Consumer, receive.Kind);
    }

    [Fact]
    public async Task ShouldIgnoreDeliveredContextGivenUnnegotiatedCapabilityWhenReceiving()
    {
        // Arrange
        await using var broker = DomainBroker();
        broker.Replies[MessageTypes.NoticeSubscribe] = () => Bytes((ref BinaryBufferWriter writer) => { writer.WriteU8(0); writer.WriteU8(1); writer.WriteU64(5); });
        await using var client = await ConnectAsync(broker);
        using var telemetry = new TelemetryCapture();
        await using var subscription = await client.Notice.SubscribeAsync("notice://acme/orders/created");

        // Act
        broker.Deliver(MessageTypes.NoticeNotify, Bytes((ref BinaryBufferWriter writer) =>
        {
            writer.WriteU64(5);
            writer.WriteString("notice://acme/orders/created");
            writer.WriteLengthPrefixed("body"u8);
        }), TraceValue("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"));
        await using var messages = subscription.GetAsyncEnumerator();
        Assert.True(await messages.MoveNextAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)));

        // Assert
        Assert.Null(messages.Current.TraceContext);
        Assert.DoesNotContain(telemetry.Spans, span => span.DisplayName == "receive notice");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ShouldRunWorkerUnderProcessSpanGivenDeliveredRequestWhenHandling(bool handlerFails)
    {
        // Arrange
        const string parent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
        await using var broker = DomainBroker(traceContext: true);
        broker.Replies[MessageTypes.RpcSubscribeWorker] = () => Bytes((ref BinaryBufferWriter writer) => { writer.WriteU8(0); writer.WriteU32(0); });
        await using var client = await ConnectAsync(broker);
        using var telemetry = new TelemetryCapture();
        var seen = new TaskCompletionSource<ActivitySpanId>(TaskCreationOptions.RunContinuationsAsynchronously);
        await client.Rpc.RegisterWorkerAsync("rpc://acme/math/add", async (request, response, ct) =>
        {
            seen.TrySetResult(Activity.Current!.SpanId);

            if (handlerFails)
                throw new InvalidOperationException(Secret);

            await response.SendAsync(request.Body, isEnd: true, ct);
        });

        // Act
        var id = Guid.NewGuid().ToByteArray();
        broker.Deliver(MessageTypes.RpcRequest, Bytes((ref BinaryBufferWriter writer) =>
        {
            writer.WriteBytes(id);
            writer.WriteString("rpc://acme/math/add");
            writer.WriteLengthPrefixed("1"u8);
            writer.WriteU8(0);
        }), TraceValue(parent));
        var handlerSpan = await seen.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var response = await NextRequestAsync(broker, MessageTypes.RpcResponse);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));

        while (!telemetry.Spans.Any(span => span.DisplayName == "process rpc"))
            await Task.Delay(5, deadline.Token);

        // Assert
        var process = telemetry.Single("process rpc");
        Assert.Equal(handlerSpan, process.SpanId);
        Assert.Equal("b7ad6b7169203331", process.ParentSpanId.ToHexString());
        Assert.Equal(ActivityKind.Server, process.Kind);
        Assert.Equal(handlerFails ? "error" : "success", Tag(process, "outcome"));
        Assert.Equal(TraceValue(process.Id!), Assert.Single(Fields(response)).Value);
        Assert.Equal("register_worker rpc", telemetry.Spans[0].DisplayName);
    }

    [Fact]
    public async Task ShouldRecordErrorGivenRpcTimeoutWhenCalling()
    {
        // Arrange
        await using var broker = DomainBroker(traceContext: true);
        await using var client = await ConnectAsync(broker);
        using var telemetry = new TelemetryCapture();
        using var request = Application.StartActivity("request");

        // Act
        var error = await Record.ExceptionAsync(async () =>
        {
            await foreach (var _ in client.Rpc.CallStreamingAsync("rpc://acme/math/add", "1"u8.ToArray(), TimeSpan.FromMilliseconds(100)))
            {
            }
        });

        // Assert
        Assert.NotNull(error);
        var span = telemetry.Single("call rpc");
        Assert.NotNull(Tag(span, "error.type"));
        Assert.Equal(request!.SpanId, span.ParentSpanId);
        Assert.Same(request, Activity.Current);
        var cancel = await NextRequestAsync(broker, MessageTypes.RpcCancel);
        Assert.Equal(TraceValue(span.Id!), Assert.Single(Fields(cancel)).Value);
    }

    [Theory]
    [InlineData("tcp", null)]
    [InlineData("ws", "websocket")]
    public async Task ShouldUseNetworkConventionsGivenBuiltInTransportWhenConnecting(string scheme, string? protocol)
    {
        // Arrange
        using var telemetry = new TelemetryCapture();
        var config = new ClientConfig(new Uri($"{scheme}://127.0.0.1:1"))
        {
            Reconnect = new ReconnectOptions(Enabled: false),
        };
        await using var client = new FitzClient(config);

        // Act
        _ = await Record.ExceptionAsync(() => client.ConnectAsync());

        // Assert
        var span = telemetry.Single("fitz.connect");
        Assert.Equal("tcp", Tag(span, "network.transport"));
        Assert.Equal(protocol, Tag(span, "network.protocol.name"));
        Assert.Equal(1, Tag(span, "server.port"));
        Assert.Equal("127.0.0.1", Tag(span, "server.address"));
        Assert.Equal(span.StatusDescription, Tag(span, "error.type"));
        Assert.False(string.IsNullOrEmpty(span.Source.Version));
    }

    [Fact]
    public void ShouldAllocateNothingGivenNoListenerWhenCheckingEveryOperation()
    {
        // Arrange
        OperationInfo[] operations =
        [
            Operations.KvPut, Operations.StreamAppend, Operations.LeaseRenew, Operations.RpcCall,
            Operations.ScheduleCreate, Operations.QueueSend, Operations.NoticeSend,
        ];
        _ = Probe(operations);

        // Act
        var before = GC.GetAllocatedBytesForCurrentThread();
        var enabled = Probe(operations);
        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;

        // Assert
        Assert.False(enabled);
        Assert.Equal(0, allocated);
    }

    static bool Probe(OperationInfo[] operations)
    {
        var enabled = false;

        for (var round = 0; round < 1000; round++)
        {
            foreach (var operation in operations)
                enabled |= operation.IsEnabled;

            enabled |= FitzOperation.Current is not null;
            enabled |= FitzOperation.Performing(Operations.RpcCall) is not null;
        }

        return enabled;
    }

    static List<(ushort Id, byte[] Value)> Fields(Frame frame)
    {
        Assert.NotEqual(0, frame.Flags & ExtensionCodec.PresentFlag);
        var payload = frame.Payload.Span;
        var cursor = 4 + (int)System.Buffers.Binary.BinaryPrimitives.ReadUInt32BigEndian(payload);
        var fields = new List<(ushort, byte[])>();

        while (cursor < payload.Length)
        {
            var id = System.Buffers.Binary.BinaryPrimitives.ReadUInt16BigEndian(payload[cursor..]);
            var length = (int)System.Buffers.Binary.BinaryPrimitives.ReadUInt32BigEndian(payload[(cursor + 2)..]);
            fields.Add((id, payload.Slice(cursor + 6, length).ToArray()));
            cursor += 6 + length;
        }

        return fields;
    }
}
