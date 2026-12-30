using Cntryl.Fitz;
using Cntryl.Fitz.DependencyInjection;
using Cntryl.Fitz.Extensions;
using Cntryl.Fitz.Testing;
using Microsoft.Extensions.DependencyInjection;

var services = new ServiceCollection();
var config = new ClientConfig(new Uri("ws://localhost:4190/ws")) { ServiceName = "package-consumer" };
services.AddFitzClient(config);
var client = new FitzClient(config);
await using var clientLifetime = client.ConfigureAwait(false);
var call = client.Rpc.CallStreamingAsync("rpc://example/app/work", ReadOnlyMemory<byte>.Empty);
await call.GetAsyncEnumerator().DisposeAsync().ConfigureAwait(false);
if (await call.Cancellation.ConfigureAwait(false) != RpcCancellationOutcome.RequestNotSent)
    throw new InvalidOperationException("Disposing an unstarted RPC must report RequestNotSent.");

Console.WriteLine(typeof(FitzClient).FullName);
Console.WriteLine(typeof(IKvClient).FullName);
Console.WriteLine(typeof(ServiceCollectionExtensions).FullName);
Console.WriteLine(typeof(KvDirectoryOptions).FullName);
Console.WriteLine(typeof(InMemoryKvClient).FullName);

foreach (var assembly in new[] { typeof(FitzClient).Assembly, typeof(IKvClient).Assembly, typeof(ServiceCollectionExtensions).Assembly, typeof(KvDirectoryOptions).Assembly, typeof(InMemoryKvClient).Assembly })
{
    var name = assembly.GetName();

    if (name.Version != new Version(1, 0, 0, 0))
    {
        throw new InvalidOperationException($"{name.Name} assembly version must remain 1.0.0.0; found {name.Version}.");
    }
}

var inMemoryKv = new InMemoryKvClient(new InMemoryKvClientOptions { ScanPageSize = 1 });
var transaction = await inMemoryKv.BeginAsync("kv://consumer/package/smoke").ConfigureAwait(false);

await using (transaction.ConfigureAwait(false))
{
    await transaction.PutAsync("key"u8.ToArray(), "value"u8.ToArray()).ConfigureAwait(false);
    await transaction.CommitAsync(KvDurability.Sync).ConfigureAwait(false);
}

if (!inMemoryKv.Snapshot("kv://consumer/package/smoke").Single().Value.Span.SequenceEqual("value"u8))
{
    throw new InvalidOperationException("The packed in-memory KV client did not commit its value.");
}

uint[] rpcErrorCodes =
[
    FitzErrorCodes.RpcTimeout,
    FitzErrorCodes.RpcWorkerNotFound,
    FitzErrorCodes.RpcBackpressure,
    FitzErrorCodes.RpcRouteNotRegistered,
    FitzErrorCodes.RpcCorrelationNotFound,
    FitzErrorCodes.RpcInvalidSequence,
    FitzErrorCodes.RpcDuplicateCorrelation,
    FitzErrorCodes.RpcWrongWorker,
    FitzErrorCodes.RpcUnauthorized,
    FitzErrorCodes.RpcBackendError,
    FitzErrorCodes.RpcInvalidRoute,
    FitzErrorCodes.RpcInvalidSubscriptionPattern,
    FitzErrorCodes.RpcSubscriptionLimit,
];

if (!rpcErrorCodes.SequenceEqual(new uint[] { 6007, 6050, 6005, 6051, 6052, 6053, 6054, 6055, 6001, 6006, 6002, 6003, 6004 }))
{
    throw new InvalidOperationException("RPC error code constants must match the Wire 3 catalog.");
}

uint[] streamWriteContentionCodes =
[
    FitzErrorCodes.StreamConcurrencyConflict,
    FitzErrorCodes.StreamSessionAlreadyActive,
];

if (!streamWriteContentionCodes.SequenceEqual(new uint[] { 2050, 2051 }))
{
    throw new InvalidOperationException("Stream write-contention error code constants must match the Wire 3 catalog.");
}


static async Task CompilePreviewApiAsync(
    INoticeClient notice,
    IScheduleClient schedule,
    CancellationToken ct
)
{
    var subscription = await notice.SubscribeAsync(
        "notice://example/app/*",
        ct).ConfigureAwait(false);
    await using var configuredSubscription = ((IAsyncDisposable)subscription).ConfigureAwait(false);

    await foreach (var notification in subscription
        .WithCancellation(ct)
        .ConfigureAwait(false))
    {
        Console.WriteLine(notification.Route);
        break;
    }

    var result = await schedule.ListAsync(ct: ct).ConfigureAwait(false);
    Console.WriteLine($"{result.Entries.Count}/{result.HasMore}");
}

Func<INoticeClient, IScheduleClient, CancellationToken, Task> previewApi = CompilePreviewApiAsync;
GC.KeepAlive(previewApi);

static async Task CompileStreamSelectorsAsync(
    IStreamClient stream,
    CancellationToken ct
)
{
    await foreach (var batch in stream.ReadAsync("stream://example/app/*", 0, StreamReadMode.Replay,
        new StreamReadOptions { BatchSize = 20 }, ct).ConfigureAwait(false))
    {
        Console.WriteLine(batch.NextOffset);

        foreach (var record in batch.Records)
        {
            Console.WriteLine(record.Route);
        }
    }
}

Func<IStreamClient, CancellationToken, Task> streamSelectors = CompileStreamSelectorsAsync;
GC.KeepAlive(streamSelectors);

static async Task<ulong> CompileManagedLeaseAuthorityAsync(
    ILeaseClient lease,
    CancellationToken ct
)
{
    var fencingToken = await lease.WithLeaseAsync(
        "lease://example/app/leader",
        TimeSpan.FromSeconds(30),
        static (authority, callbackCancellationToken) =>
        {
            callbackCancellationToken.ThrowIfCancellationRequested();
            var exactFencingToken = authority.FencingToken;
            return ValueTask.FromResult(exactFencingToken);
        },
        ct: ct).ConfigureAwait(false);

    await lease.WithLeaseAsync(
        "lease://example/app/legacy",
        TimeSpan.FromSeconds(30),
        static _ => ValueTask.CompletedTask,
        ct: ct).ConfigureAwait(false);
    return fencingToken;
}

Func<ILeaseClient, CancellationToken, Task<ulong>> managedLeaseApi = CompileManagedLeaseAuthorityAsync;
GC.KeepAlive(managedLeaseApi);
