using BenchmarkDotNet.Attributes;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Benchmarks;

/// <summary>
/// Allocation per GET on an open transaction with default client options over a loopback TCP socket.
/// The small value exposes per-request overhead. Large values should cost about one value-sized
/// allocation, including the copy out of the pooled frame.
/// </summary>
[SimpleJob]
[MemoryDiagnoser]
[PlainExporter]
public class KvGetBenchmarks : IAsyncDisposable
{
    static readonly byte[] Key = "key"u8.ToArray();
    LoopbackTcpBroker _broker = null!;
    FitzClient _client = null!;
    IKvTransaction _transaction = null!;

    /// <summary>Value size in bytes. A full frame includes the status, found flag and length.</summary>
    [Params(64, 100_000, FitzLimits.MaxFrameSize - FrameCodec.MaxHeaderSize - 6)]
    public int ValueSize { get; set; }

    /// <summary>Prepares the broker's replies and opens the transaction outside the measurement.</summary>
    [GlobalSetup]
    public async Task Setup()
    {
        using var writer = new BinaryBufferWriter();
        writer.WriteU8(0);
        writer.WriteU64(1);
        var begin = writer.Build();
        var rollback = new byte[1];
        using var response = new BinaryBufferWriter();
        response.WriteU8(0);
        response.WriteU8(1);
        response.WriteLengthPrefixed(new byte[ValueSize]);
        var get = response.Build();
        _broker = new LoopbackTcpBroker(type => type switch
        {
            MessageTypes.KvBegin => begin,
            MessageTypes.KvGet => get,
            _ => rollback,
        });
        _client = new FitzClient(new ClientConfig(_broker.Url));
        await _client.ConnectAsync().ConfigureAwait(false);
        _transaction = await _client.Kv.BeginAsync("kv://bench/hotpath/resource", KvMode.ReadOnly).ConfigureAwait(false);

        if ((await Get().ConfigureAwait(false)).Value is not KvFound { Value.Length: var size } || size != ValueSize)
            throw new InvalidOperationException("The broker returned an unexpected value.");
    }

    /// <summary>Gets one value through the public transaction API.</summary>
    [Benchmark]
    public Task<KvGetResult> Get() => _transaction.GetAsync(Key);

    /// <summary>Closes the transaction and the loopback connection.</summary>
    [GlobalCleanup]
    public Task CleanupAsync() => DisposeAsync().AsTask();

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        await _transaction.DisposeAsync().ConfigureAwait(false);
        await _client.DisposeAsync().ConfigureAwait(false);
        await _broker.DisposeAsync().ConfigureAwait(false);
        GC.SuppressFinalize(this);
    }
}
