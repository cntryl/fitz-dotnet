using System.Diagnostics;
using Cntryl.Fitz.Protocol;
using static Cntryl.Fitz.Core.Tests.Unit.ScriptedBroker;
using static Cntryl.Fitz.Core.Tests.Unit.TelemetryCapture;

namespace Cntryl.Fitz.Core.Tests.Unit;

// ActivitySource is process-wide, so these run with the other telemetry tests, while no other test does.
[Collection("Telemetry")]
public sealed class BackgroundLoopTraceTests
{
    [Fact]
    public async Task ShouldStartNewTraceGivenConnectInsideSpanWhenReconnecting()
    {
        // Arrange
        using var telemetry = new TelemetryCapture();
        await using var first = new ScriptedBroker();
        await using var second = new ScriptedBroker();
        await using var third = new ScriptedBroker();
        var attempts = 0;
        var lifecycle = new LifecycleProbe();
        await using var client = new FitzClient(new ClientConfig(first.Url)
        {
            TransportFactory = _ => Interlocked.Increment(ref attempts) switch { 1 => first, 2 => second, _ => third },
            Reconnect = new ReconnectOptions(true, Backoff: TimeSpan.Zero, MaxBackoff: TimeSpan.Zero),
            Observability = lifecycle.Observability,
        });

        using (Application.StartActivity("request"))
            await client.ConnectAsync();

        // Act
        first.Drop();
        await lifecycle.WaitForAsync("reconnect_succeeded");
        second.Drop();
        await lifecycle.WaitForAsync("reconnect_succeeded", occurrence: 2);

        // Closing waits for the reconnect loop, which ends the last span.
        await client.CloseAsync();

        // Assert
        var reconnects = telemetry.Spans.Where(span => span.DisplayName == "fitz.reconnect").ToArray();
        Assert.Equal(2, reconnects.Length);
        Assert.All(reconnects, span => Assert.Null(span.ParentId));
        Assert.NotEqual(reconnects[0].TraceId, reconnects[1].TraceId);
    }

    [Fact]
    public async Task ShouldNotSeeCreatingSpanGivenClientCreatedInsideSpanWhenWorkerHandles()
    {
        // Arrange
        await using var broker = new ScriptedBroker();
        broker.Replies[MessageTypes.RpcSubscribeWorker] = () => Bytes((ref BinaryBufferWriter writer) => { writer.WriteU8(0); writer.WriteU32(0); });
        var seen = new TaskCompletionSource<Activity?>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var creator = new Activity("creator");
        creator.Start();
        await using var client = new FitzClient(new ClientConfig(broker.Url)
        {
            TransportFactory = _ => broker,
            Reconnect = new ReconnectOptions(Enabled: false),
        });
        await client.ConnectAsync();
        await using var worker = await client.Rpc.RegisterWorkerAsync("rpc://acme/math/add", (_, _, _) =>
        {
            seen.TrySetResult(Activity.Current);
            return ValueTask.CompletedTask;
        });

        // Act
        broker.Deliver(MessageTypes.RpcRequest, Bytes((ref BinaryBufferWriter writer) =>
        {
            writer.WriteBytes(Guid.NewGuid().ToByteArray());
            writer.WriteString("rpc://acme/math/add");
            writer.WriteLengthPrefixed("1"u8);
            writer.WriteU8(0);
        }));
        var current = await seen.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Assert
        Assert.Null(current);
        Assert.Same(creator, Activity.Current);
    }
}
