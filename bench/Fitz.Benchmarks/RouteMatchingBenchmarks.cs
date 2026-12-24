using System.Diagnostics;
using BenchmarkDotNet.Attributes;
using Cntryl.Fitz.Domains.Rpc;
using Cntryl.Fitz.Observability;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Benchmarks;

/// <summary>
/// Cost of selecting the most specific RPC worker and the first matching trace template.
/// Both operations must scan the patterns without allocating a new set of segments for each.
/// </summary>
[SimpleJob]
[MemoryDiagnoser]
[PlainExporter]
public class RouteMatchingBenchmarks : IDisposable
{
    const string Route = "rpc://prod/app/v1/work";
    readonly ActivityListener _listener = new()
    {
        ShouldListenTo = static source => source.Name == FitzDiagnostics.InstrumentationName,
        Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
    };
    RpcClient _client = null!;
    Action<ReadOnlyMemory<byte>> _onRequest = null!;
    byte[] _request = null!;
    FitzObservabilityOptions _options = null!;

    /// <summary>Number of wildcard patterns, with the matching pattern last.</summary>
    [Params(1, 64)]
    public int Patterns { get; set; }

    /// <summary>Registers real workers and prepares an inbound request outside the measurement.</summary>
    [GlobalSetup]
    public async Task Setup()
    {
        var templates = new string[Patterns];
        _client = new RpcClient(
            request: static (_, _, _) => ValueTask.FromResult<ReadOnlyMemory<byte>>(new byte[5]),
            send: static (_, _, _) => ValueTask.CompletedTask,
            registerNotificationHandler: (type, handler) =>
            {
                if (type == MessageTypes.RpcRequest)
                    _onRequest = handler;

                return CancellationToken.None.Register(static () => { });
            });

        var handled = false;

        for (var i = 0; i < Patterns; i++)
        {
            templates[i] = i == Patterns - 1 ? "rpc://*/app/**/work" : $"rpc://*/app/**/work{i}";
            await _client.RegisterWorkerAsync(templates[i], (_, writer, ct) =>
            {
                handled = true;
                return writer.SendAsync(ReadOnlyMemory<byte>.Empty, isEnd: true, ct);
            }).ConfigureAwait(false);
        }

        using var request = RpcWire.EncodeRequest(new byte[RpcWire.CorrelationIdLength], Route, [], null);
        _request = request.Build();
        DispatchWorker();

        if (!handled)
            throw new InvalidOperationException("The worker did not handle the request.");

        _options = new FitzObservabilityOptions { RouteTemplates = templates };
        ActivitySource.AddActivityListener(_listener);
    }

    /// <summary>Dispatches a request through the worker host with an immediately completing handler.</summary>
    [Benchmark]
    public void DispatchWorker() => _onRequest(_request);

    /// <summary>Starts and finishes a span with a matching route template.</summary>
    [Benchmark]
    public void TraceOperation()
    {
        using var operation = FitzOperation.Start(Operations.RpcCall, _options, Route);
        operation.Succeed();
    }

    /// <summary>Removes the activity listener and releases the workers.</summary>
    [GlobalCleanup]
    public void Cleanup() => Dispose();

    /// <inheritdoc />
    public void Dispose()
    {
        Dispose(true);
        GC.SuppressFinalize(this);
    }

    /// <summary>Releases managed resources during cleanup.</summary>
    /// <param name="disposing">Whether to release managed resources.</param>
    protected virtual void Dispose(bool disposing)
    {
        if (disposing)
        {
            _listener.Dispose();
            _client.Dispose();
        }
    }
}
