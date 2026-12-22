using BenchmarkDotNet.Attributes;
using Cntryl.Fitz.Domains.Kv;
using Cntryl.Fitz.Domains.Lease;
using Cntryl.Fitz.Domains.Notice;
using Cntryl.Fitz.Domains.Queue;
using Cntryl.Fitz.Domains.Rpc;
using Cntryl.Fitz.Domains.Stream;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Benchmarks;

/// <summary>
/// Allocation per operation in every domain with no activity or meter listener. Compare the
/// <c>Allocated</c> column between revisions: instrumentation must not add to it.
/// </summary>
[SimpleJob]
[MemoryDiagnoser]
[PlainExporter]
public class UnobservedOperationBenchmarks : IAsyncDisposable
{
    static readonly byte[] Payload = "payload"u8.ToArray();
    static readonly byte[] Ok = [0];
    static readonly byte[] Begun = [0, 0, 0, 0, 0, 0, 0, 0, 1];
    static readonly byte[] StreamBegun = [0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0];
    static readonly byte[] Appended = [0, 0, 0, 0, 8, 0, 0, 0, 0, 0, 0, 0, 1];
    static readonly byte[] Committed = [0, 0, 0, 0, 0];
    static readonly byte[] Acquired = [0, 0, 0, 0, 0, 0, 0, 0, 0, 1];
    static readonly byte[] Renewed = [0, 0, 0, 0, 0, 0, 0, 0, 1];
    static readonly byte[] Reserved = [0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0];

    KvClient _kv = null!;
    StreamClient _stream = null!;
    QueueClient _queue = null!;
    LeaseClient _lease = null!;
    NoticeClient _notice = null!;
    RpcClient _rpc = null!;
    Action<byte[]> _rpcResponse = null!;

    [GlobalSetup]
    public void Setup()
    {
        _kv = new KvClient((type, _, _) => Task.FromResult(type == MessageTypes.KvBegin ? Begun : Ok));
        _stream = new StreamClient((type, _, _) => Task.FromResult(type switch
        {
            MessageTypes.StreamBegin => StreamBegun,
            MessageTypes.StreamAppend => Appended,
            _ => Committed,
        }));
        _queue = new QueueClient((type, _, _) => Task.FromResult(type == MessageTypes.QueueReserve ? Reserved : Ok));
        _lease = new LeaseClient((type, _, _) => Task.FromResult(type switch
        {
            MessageTypes.LeaseAcquire => Acquired,
            MessageTypes.LeaseRenew => Renewed,
            _ => Ok,
        }));
        _notice = new NoticeClient((_, _, _) => Task.CompletedTask);
        _rpc = new RpcClient(
            (_, _, _) => Task.FromResult(Ok),
            (type, payload, _) =>
            {
                if (type == MessageTypes.RpcRequest)
                    _rpcResponse(Response(payload));

                return Task.CompletedTask;
            },
            (type, handler) =>
            {
                if (type == MessageTypes.RpcResponse)
                    _rpcResponse = handler;

                return new Registration();
            });
    }

    [GlobalCleanup]
    public Task CleanupAsync() => DisposeAsync().AsTask();

    public async ValueTask DisposeAsync()
    {
        await _kv.DisposeAsync().ConfigureAwait(false);
        await _stream.DisposeAsync().ConfigureAwait(false);
        await _queue.DisposeAsync().ConfigureAwait(false);
        await _lease.DisposeAsync().ConfigureAwait(false);
        await _notice.DisposeAsync().ConfigureAwait(false);
        _rpc.Dispose();
        GC.SuppressFinalize(this);
    }

    [Benchmark]
    public async Task KvBeginPutCommit()
    {
        var transaction = await _kv.BeginAsync("kv://bench/hotpath/resource").ConfigureAwait(false);
        await transaction.PutAsync(Payload, Payload).ConfigureAwait(false);
        await transaction.CommitAsync(KvDurability.Sync).ConfigureAwait(false);
    }

    [Benchmark]
    public async Task StreamBeginAppendCommit()
    {
        var session = await _stream.BeginAsync("stream://bench/hotpath/resource").ConfigureAwait(false);
        _ = await session.AppendAsync(0, Payload).ConfigureAwait(false);
        await session.CommitAsync(StreamCommitMode.Sync).ConfigureAwait(false);
    }

    [Benchmark]
    public async Task QueueReserveComplete()
    {
        var items = await _queue.ReserveAsync("queue://bench/hotpath/resource", TimeSpan.FromSeconds(30)).ConfigureAwait(false);
        await items[0].CompleteAsync().ConfigureAwait(false);
    }

    [Benchmark]
    public async Task LeaseAcquireRenewRelease()
    {
        var lease = await _lease.AcquireAsync("lease://bench/hotpath/resource", TimeSpan.FromSeconds(30)).ConfigureAwait(false);
        await lease.ExtendAsync(TimeSpan.FromSeconds(30)).ConfigureAwait(false);
        await lease.ReleaseAsync().ConfigureAwait(false);
    }

    [Benchmark]
    public async Task NoticePublish() => await _notice.PublishAsync("notice://bench/hotpath/resource", Payload).ConfigureAwait(false);

    [Benchmark]
    public async Task RpcCall()
    {
        await foreach (var _ in _rpc.CallStreamingAsync("rpc://bench/hotpath/resource", Payload).ConfigureAwait(false))
        {
        }
    }

    // A final response frame: the request's correlation id, sequence 0, stream end, empty body.
    static byte[] Response(byte[] request)
    {
        var response = new byte[16 + 8 + 1 + 4];
        request.AsSpan(0, 16).CopyTo(response);
        response[24] = 1;
        return response;
    }

    sealed class Registration : IDisposable
    {
        public void Dispose()
        {
        }
    }
}
