using System.Collections.Concurrent;

namespace Cntryl.Fitz.Core.Tests.Unit;

public sealed class RpcWorkerConcurrencyTests
{
    const string OtherRoute = "rpc://prod/app/other";

    [Fact]
    public async Task ShouldRunEveryHandlerGivenDefaultOptionsWhenWorkerAllowsMoreThanProcessorCount()
    {
        // Arrange
        await using var transport = new RpcLoopbackTransport();
        await using var client = await ConnectAsync(transport);
        var calls = Environment.ProcessorCount + 4;
        var started = 0;
        var allStarted = Signal();
        await using var worker = await client.Rpc.RegisterWorkerAsync(RpcWorkerHarness.Route, async (_, response, ct) =>
        {
            if (Interlocked.Increment(ref started) == calls)
                allStarted.TrySetResult();

            await allStarted.Task.WaitAsync(ct);
            await response.SendAsync(ReadOnlyMemory<byte>.Empty, isEnd: true, ct);
        }, new RpcWorkerOptions { MaxConcurrency = (uint)calls });

        // Act
        var error = await Record.ExceptionAsync(() => CallManyAsync(client, calls));

        // Assert
        Assert.Null(error);
        Assert.Equal(calls, started);
    }

    [Fact]
    public async Task ShouldCompleteNestedCallsGivenDefaultOptionsWhenEveryProcessorHasACall()
    {
        // Arrange
        await using var transport = new RpcLoopbackTransport();
        await using var client = await ConnectAsync(transport);
        var calls = Environment.ProcessorCount;
        var options = new RpcWorkerOptions { MaxConcurrency = (uint)calls };
        var started = 0;
        var allStarted = Signal();
        await using var inner = await client.Rpc.RegisterWorkerAsync(
            OtherRoute, static (request, response, ct) => response.SendAsync(request.Body, isEnd: true, ct), options);
        await using var outer = await client.Rpc.RegisterWorkerAsync(RpcWorkerHarness.Route, async (request, response, ct) =>
        {
            if (Interlocked.Increment(ref started) == calls)
                allStarted.TrySetResult();

            await allStarted.Task.WaitAsync(ct);

            await foreach (var frame in client.Rpc.CallStreamingAsync(OtherRoute, request.Body, ct))
                await response.SendAsync(frame.Body, ct: ct);

            await response.SendAsync(ReadOnlyMemory<byte>.Empty, isEnd: true, ct);
        }, options);

        // Act
        var error = await Record.ExceptionAsync(() => CallManyAsync(client, calls));

        // Assert
        Assert.Null(error);
    }

    [Fact]
    public async Task ShouldRefuseCallGivenConfiguredHandlerLimitWhenLimitIsReached()
    {
        // Arrange
        await using var transport = new RpcLoopbackTransport();
        await using var client = await ConnectAsync(transport, new AsyncHandlerOptions(MaxConcurrency: 1, QueueCapacity: 0));
        var started = Signal();
        var release = Signal();
        await using var worker = await RegisterHeldWorkerAsync(client, started, release, maxConcurrency: 4);
        var running = CallAsync(client);
        await started.Task.WaitAsync(RpcWorkerHarness.Patience);

        // Act
        var error = await Record.ExceptionAsync(() => CallAsync(client).WaitAsync(RpcWorkerHarness.Patience));
        release.SetResult();
        await running.WaitAsync(RpcWorkerHarness.Patience);

        // Assert
        Assert.Equal(FitzErrorCodes.RpcBackpressure, Assert.IsType<RpcException>(error).DomainCode);
    }

    [Fact]
    public async Task ShouldReportSaturationGivenDefaultOptionsWhenWorkerQueueIsFull()
    {
        // Arrange
        var meter = new CounterNames();
        await using var transport = new RpcLoopbackTransport();
        await using var client = await ConnectAsync(transport, meter: meter);
        var started = Signal();
        var release = Signal();
        await using var worker = await RegisterHeldWorkerAsync(client, started, release, maxConcurrency: 1);
        var running = CallAsync(client);
        await started.Task.WaitAsync(RpcWorkerHarness.Patience);

        // Act: one more call may wait for the worker, so one of these two is refused.
        Task[] excess = [CallAsync(client), CallAsync(client)];
        var refused = await Task.WhenAny(excess).WaitAsync(RpcWorkerHarness.Patience);
        var error = await Record.ExceptionAsync(() => refused);
        var saturated = meter.Names.Count(static name => name == "fitz.async_handlers.saturated");
        release.SetResult();
        await Task.WhenAll([running, .. excess.Where(call => call != refused)]).WaitAsync(RpcWorkerHarness.Patience);

        // Assert
        Assert.Equal(FitzErrorCodes.RpcBackpressure, Assert.IsType<RpcException>(error).DomainCode);
        Assert.Equal(1, saturated);
    }

    static async Task<FitzClient> ConnectAsync(RpcLoopbackTransport transport, AsyncHandlerOptions? handlers = null, IFitzMeter? meter = null)
    {
        var client = new FitzClient(new ClientConfig(transport.Url)
        {
            TransportFactory = _ => transport,
            Reconnect = new ReconnectOptions(Enabled: false),
            AsyncHandlers = handlers,
            Observability = new FitzObservabilityOptions(Meter: meter),
        });
        await client.ConnectAsync();
        return client;
    }

    static Task<RpcWorkerRegistration> RegisterHeldWorkerAsync(
        FitzClient client,
        TaskCompletionSource started,
        TaskCompletionSource release,
        uint maxConcurrency
    ) =>
        client.Rpc.RegisterWorkerAsync(RpcWorkerHarness.Route, async (_, response, ct) =>
        {
            started.TrySetResult();
            await release.Task.WaitAsync(ct);
            await response.SendAsync(ReadOnlyMemory<byte>.Empty, isEnd: true, ct);
        }, new RpcWorkerOptions { MaxConcurrency = maxConcurrency });

    static Task CallManyAsync(FitzClient client, int calls) =>
        Task.WhenAll(Enumerable.Range(0, calls).Select(_ => CallAsync(client))).WaitAsync(RpcWorkerHarness.Patience);

    static async Task CallAsync(FitzClient client)
    {
        await foreach (var _ in client.Rpc.CallStreamingAsync(RpcWorkerHarness.Route, "work"u8.ToArray()))
        { }
    }

    static TaskCompletionSource Signal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Records the name of every counter the client adds to.</summary>
    sealed class CounterNames : IFitzMeter
    {
        internal ConcurrentQueue<string> Names { get; } = new();

        public void Counter(string name, long value, IReadOnlyDictionary<string, object?>? attributes = null) => Names.Enqueue(name);

        public void Histogram(string name, double value, IReadOnlyDictionary<string, object?>? attributes = null)
        {
        }

        public void Gauge(string name, double value, IReadOnlyDictionary<string, object?>? attributes = null)
        {
        }
    }
}
