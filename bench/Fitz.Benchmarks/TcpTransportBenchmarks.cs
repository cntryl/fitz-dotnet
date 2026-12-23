using BenchmarkDotNet.Attributes;
using Cntryl.Fitz.Connection;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Benchmarks;

/// <summary>
/// Small frames over <see cref="TcpTransport"/> and a real loopback socket, reported per frame.
/// Defends two targets: more concurrent senders must not cost one system call each, and a single
/// sender's round trip must not get slower for it.
/// </summary>
[SimpleJob]
[MemoryDiagnoser]
[ThreadingDiagnoser]
[PlainExporter]
public class TcpTransportBenchmarks : IAsyncDisposable
{
    const int FramesPerInvoke = 1024;

    LoopbackTcpBroker _frameBroker = null!;
    LoopbackTcpBroker _requestBroker = null!;
    TcpTransport _transport = null!;
    FitzConnection _connection = null!;
    byte[] _payload = null!;
    byte[] _frame = null!;

    [Params(1, 8, 64)]
    public int Concurrency { get; set; }

    [GlobalSetup]
    public async Task Setup()
    {
        _payload = new byte[64];
        _frame = FrameCodec.Encode(MessageTypes.KvGet, _payload, correlationId: 1);

        _frameBroker = new LoopbackTcpBroker();
        _transport = CreateTransport(_frameBroker.Url);
        await _transport.ConnectAsync().ConfigureAwait(false);

        _requestBroker = new LoopbackTcpBroker();
        var config = new ClientConfig(_requestBroker.Url)
        {
            Retry = new RetryOptions(Enabled: false),
            Reconnect = new ReconnectOptions(Enabled: false),
            MaxInFlightRequests = 1024,
            MaxRequestQueueSize = 8192,
        };
        _connection = new FitzConnection(config, () => CreateTransport(_requestBroker.Url));
        await _connection.ConnectAsync().ConfigureAwait(false);
    }

    [GlobalCleanup]
    public async Task Cleanup() => await DisposeAsync().ConfigureAwait(false);

    public async ValueTask DisposeAsync()
    {
        await _transport.DisposeAsync().ConfigureAwait(false);
        await _connection.DisposeAsync().ConfigureAwait(false);
        await _frameBroker.DisposeAsync().ConfigureAwait(false);
        await _requestBroker.DisposeAsync().ConfigureAwait(false);
        GC.SuppressFinalize(this);
    }

    /// <summary>The transport alone: sends one frame per concurrent sender, then reads the answers.</summary>
    [Benchmark(OperationsPerInvoke = FramesPerInvoke)]
    public async Task EchoFrames()
    {
        var sends = new Task[Concurrency];

        for (var sent = 0; sent < FramesPerInvoke; sent += Concurrency)
        {
            for (var i = 0; i < sends.Length; i++)
            {
                sends[i] = _transport.SendAsync(_frame);
            }

            for (var i = 0; i < sends.Length; i++)
            {
                using var response = await _transport.ReceiveAsync().ConfigureAwait(false);
            }

            await Task.WhenAll(sends).ConfigureAwait(false);
        }
    }

    /// <summary>The whole client: each concurrent caller sends its next request when its last one is answered.</summary>
    [Benchmark(OperationsPerInvoke = FramesPerInvoke)]
    public async Task Requests()
    {
        var callers = new Task[Concurrency];

        for (var i = 0; i < callers.Length; i++)
        {
            callers[i] = SendRequestsAsync(FramesPerInvoke / Concurrency);
        }

        await Task.WhenAll(callers).ConfigureAwait(false);
    }

    async Task SendRequestsAsync(int count)
    {
        for (var i = 0; i < count; i++)
        {
            await _connection.RequestAsync(MessageTypes.KvGet, _payload).ConfigureAwait(false);
        }
    }

    static TcpTransport CreateTransport(Uri url) => new(url, TimeSpan.FromSeconds(30), FrameCodec.MaxTransportFrameSize);
}
