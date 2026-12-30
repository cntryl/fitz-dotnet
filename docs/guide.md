# Using the Fitz .NET client

A task-oriented guide for applications consuming `Cntryl.Fitz.Core`. For the wire protocol itself,
see the Fitz server repository under `docs/clients`; this document covers only what the .NET
client asks of you.

## Contents

- [Install and connect](#install-and-connect)
- [Routes](#routes)
- [Cancellation and disposal](#cancellation-and-disposal)
- [Durations](#durations)
- [Errors and retry](#errors-and-retry)
- [Subscriptions](#subscriptions)
- [Reconnect](#reconnect)
- [The seven domains](#the-seven-domains)
- [Dependency injection and hosting](#dependency-injection-and-hosting)
- [Observability](#observability)
- [Trimming and Native AOT](#trimming-and-native-aot)

## Install and connect

```bash
dotnet add package Cntryl.Fitz.Core
dotnet add package Cntryl.Fitz.Abstractions
dotnet add package Cntryl.Fitz.DependencyInjection   # only if you use IServiceCollection
```

`Cntryl.Fitz.Core` carries the Roslyn analyzers and their code fixes, so the route and
handle-lifetime diagnostics are on as soon as it is installed.

The entire public surface is in one namespace, so one using directive covers everything except
the DI helpers:

```csharp
using Cntryl.Fitz;

await using var client = new FitzClient(
    new ClientConfig(new Uri("ws://127.0.0.1:4190/ws"))
    {
        TokenProvider = _ => ValueTask.FromResult("your-jwt-token"),
    });

await client.ConnectAsync(ct);
```

`ConnectAsync` makes one attempt and throws on failure. At process startup, where the broker
may not be up yet, use `ConnectWhenReadyAsync`, which retries transient failures with bounded
backoff and leaves authentication rejections terminal:

```csharp
await client.ConnectWhenReadyAsync(
    new ConnectWhenReadyOptions(Timeout: TimeSpan.FromSeconds(30)), ct);
```

If it gives up, it throws `TimeoutException` with the last underlying failure as the inner
exception — check `InnerException` before assuming the broker was merely slow.

`ClientConfig` is validated eagerly, so a bad configuration throws at construction rather than
on first use. `ClientTransport.Auto` (the default) picks WebSocket or TCP from the URL scheme.

A frame can be at most 1 MiB, or less if `MaxFrameSize` or the broker sets a lower limit. The
client connects to a broker configured to allow larger messages, but a broker response over the
client's limit is refused and ends the connection.

To control client deadlines, retries, and built-in transport timeouts, pass a `TimeProvider` to
`new FitzClient(config, timeProvider)` or register it as a `TimeProvider` service for DI.
The default is `TimeProvider.System`. Native socket keepalive and WebSocket heartbeats run
in the platform transport. A custom `TransportFactory` supplies its own transport timing.

### Client buffer limits

Each client defaults to 64 MiB of outstanding SDK buffer capacity in each direction.
Set `ClientConfig.MaxBufferedSendBytes` and `MaxBufferedReceiveBytes` for your workload.
The budgets carry across reconnects and cover serialization, queued writes, staged
notifications, and buffered replies. Each frame allowance is `MaxFrameSize + 128` bytes.
The send limit must allow at least six and the receive limit at least four. Fixed socket scratch,
idle pool capacity, and values an application retains after delivery contribute separately to process memory.

When send admission is full, the SDK throws `RequestQueueFullException` and
`FitzRequestOutcome.WasNotSent` is true. This includes fire-and-forget sends and
concurrent operations on one KV transaction. A saturated subscription or RPC
response queue reports backpressure to its consumer. An exhausted shared
dispatch queue or an undeliverable correlated reply ends the affected session.

When the receive budget runs out, the SDK first empties the handles and RPC response streams
that hold the most unread data, starting with those that have already ended. Their unread
messages are discarded and their readers get `SubscriptionBackpressureException`, so one stalled
consumer does not starve the rest of the connection. Reclaiming an active RPC response stream
also requests cancellation of its call.

The final error of an RPC worker call waits for room in a full send queue, for at most `Timeout`.
Broker cancellation ends this wait so the worker can acknowledge cleanup.

## Routes

Every domain addresses resources by route, a URI of the form `scheme://realm/area/name`:

```
kv://prod/billing/invoices
queue://prod/billing/outbox
lease://prod/billing/leader
```

Subscriptions take patterns instead, where `*` matches one segment and `**` matches the rest:

```
kv://prod/billing/*
stream://**
```

Routes are validated client-side before anything reaches the broker; an invalid one throws
`ArgumentException`. The shipped Roslyn
analyzer (`Cntryl.Fitz.Analyzers`, shipped inside the `Cntryl.Fitz.Core` package)
checks literal routes at compile time, so a malformed route or a pattern passed where a
concrete route is required is a build error rather than a runtime one. It is build-time only
and never ships into your application.

## Cancellation and disposal

Every asynchronous operation takes a `CancellationToken` named `ct`, always last. The
exception is `DisposeAsync`, which takes none because `IAsyncDisposable` defines it that way.
Caller cancellation surfaces as `OperationCanceledException`, never as a Fitz exception.

Handles are `IAsyncDisposable` and must be awaited with `await using`, not `using`:

```csharp
await using var tx = await client.Kv.BeginAsync(route, ct: ct);
```

`FitzClient.CloseAsync` and `DisposeAsync` await the same shutdown. A cancellation token passed to
`CloseAsync` bounds the caller’s wait while cleanup continues.

## Durations

Every duration in the API is a `TimeSpan` — there are no `*Secs` or `*Ms` parameters. The Fitz
wire carries whole seconds for lease TTLs, reservation leases, and waits, so a duration with
finer precision than the wire can represent is **rejected rather than rounded**:

```csharp
await lease.ExtendAsync(TimeSpan.FromSeconds(30));      // fine
await lease.ExtendAsync(TimeSpan.FromMilliseconds(1500)); // ArgumentOutOfRangeException
```

Rounding 1500 ms down to one second would hand back a shorter hold than you asked for, and
that difference only surfaces under contention. The analyzer evaluates `TimeSpan.FromSeconds`
and friends at compile time, so a bad literal is a build error rather than a runtime one.

## Errors and retry

Most client exceptions derive from `FitzException`. The per-domain types — `KvException`,
`QueueException`, `RpcException`, `LeaseException`, `StreamException`, `NoticeException`,
`ScheduleException` — carry the broker's structured error code, so classify on the code and
never on message text:

```csharp
catch (RpcException ex) when (ex.DomainCode == FitzErrorCodes.RpcTimeout)
{
    // the worker did not answer in time
}
```

`FitzErrorCodes` exposes named constants for the broker codes the SDK classifies. Other
structured domain codes remain available on an exception's `DomainCode`; never match error text.
Transport and lifecycle problems surface as `ConnectionException`, `AuthenticationException`,
`RequestTimeoutException`, `RequestQueueFullException`, or `ProtocolException`.

Subscription delivery failures, `SubscriptionBackpressureException` and
`AsyncHandlerOverflowException`, are `FitzException`s too.

Invalid arguments are not broker errors: a malformed route or pattern throws
`ArgumentException` with `ParamName` set, and a duration the wire cannot carry throws
`ArgumentOutOfRangeException`. Using a closed `FitzClient` throws `ObjectDisposedException`.
None of these are retryable.

The client retries internally, and only where retrying is safe: replayable reads are retried
with jittered exponential backoff under a single deadline shared by all attempts, while
session-bound mutations and authentication stay terminal. Configure it with `RetryOptions`, or
disable it and decide yourself:

```csharp
if (Retryability.IsRetryable(ex)) { /* your own policy */ }
```

A `RequestQueueFullException` means the request never reached the broker. Treat it as local
backpressure and slow down. Use `FitzRequestOutcome.WasNotSent(error)` for any confirmed
pre-send failure, including a connection that closed before transmission or a disposed client.
A false result leaves the transmission outcome open. After a write begins, losing the
connection or timing out can leave the application outcome unknown.

`ClientConfig.Timeout` covers a request from its wait for an in-flight slot until its response.
A request still waiting for a slot or for its turn to send when the time is up is never sent.

## Subscriptions

Every `SubscribeAsync` returns a handle that is both an async sequence and a lifetime:

```csharp
await using var subscription = await client.Notice.SubscribeAsync("notice://prod/app/*", ct);

await foreach (var message in subscription.WithCancellation(ct))
{
    Handle(message);
}
```

Delivery is bounded. Each handle has its own buffer, so a slow consumer cannot stall the
connection or other handles — but it can overflow its own buffer, which surfaces as
`SubscriptionBackpressureException` and terminates that subscription rather than silently
dropping records. Size the buffer with `AsyncHandlerOptions.SubscriptionBufferCapacity`.

A stream read in `Follow` mode is notified on the callback queue that `MaxConcurrency` and
`QueueCapacity` size. If that queue is full, the read ends with `AsyncHandlerOverflowException`.

Notifications received while a subscription is being activated are buffered up to
`SubscriptionBufferCapacity`; overflow faults that handle with
`SubscriptionBackpressureException`. If the shared transport notification queue fills,
all active subscription handles fault with `SubscriptionBackpressureException` and the
connection is reset. Create new subscriptions after this terminal delivery failure;
reconnection cannot recover notifications that were lost.

When the broker refuses a registration, check `FitzException.IsRegistrationLimit` on the
existing domain exception. Its `DomainCode` identifies the domain's limit error. The broker
can use the same code for multiple quotas, such as Stream's count and byte budgets. Free
registrations or revise your subscription strategy before retrying. See the
[broker resource limits](https://github.com/cntryl/fitz/blob/main/docs/operations/resource-limits.md).

`subscription.Completion` completes when the subscription ends, and faults with the reason if
it ended abnormally. Await it if you need to observe that.

Disposing a handle always ends it: a reconnect never restores it, even if it was disposed while
the client was offline. Disposal waits at most five seconds for the broker. If the broker does
not end the subscription, the SDK resets the connection so that nothing is left behind. If the
connection is too busy to send the request, or is still being restored, the SDK keeps trying in the
background instead, and subscribing to the same pattern again waits for it, for at most `Timeout`. An
explicit `UnsubscribeAsync` that fails leaves the handle subscribed, so you can retry it.

If `Notice.UnsubscribeAllAsync` is canceled or times out after its request was sent, the broker
may already have dropped every notice subscription. The SDK then resets the connection, and the
handles that are still open are restored on the new session.

## Reconnect

Reconnection is automatic and configured with `ReconnectOptions`. Active subscriptions and RPC
worker registrations are restored afterward; if restoration fails, the session is failed and
retried rather than reported healthy.

Handles obtained before a disconnect do not survive it. A `IKvTransaction`, `ILease`, or
`IStreamSession` is session-bound: after a reconnect it is invalid, and using it throws. Acquire
a new one. To react directly:

```csharp
client.State        // Disconnected, Connecting, Connected, Authenticating, Authenticated, Reconnecting, Closed
client.IsConnected  // true only in Authenticated
```

Fitz has no application-level heartbeat frame. Silent transport loss is detected by TCP
keepalive and WebSocket PING/PONG, configured through `HeartbeatOptions`.

Canceling a request does not close the connection. A frame that has started to write still goes
out, so the broker may act on it. A write that does not finish within `ClientConfig.Timeout`
closes the connection: a partial frame cannot be followed safely by another frame.
Canceled and timed-out correlated requests retain only bounded late-response identifiers.
If 1,024 unanswered cancellations accumulate, the connection resets rather than forgetting
identifiers that a late broker response may still use.

Canceling or timing out `BeginAsync` ends only your wait. If the broker still opens the KV
transaction or Stream session, the client rolls it back on that session as soon as the reply
arrives. A begin that was canceled before it was sent is never sent.

A request holds an in-flight slot for as long as the broker counts it. An RPC call holds one
until its final response or its cancellation result. A request canceled or timed out after it
was sent holds one until its late response. All slots are free again when the session ends.
If the broker leaves abandoned requests unanswered and no similar request gets a slot for a
whole `ClientConfig.Timeout`, the client resets the connection to get those slots back.

Keep `MaxInFlightRequests` above 2 for a client that makes RPC calls or waits for leases or queue
messages. At 2 or less, one of those holds the only slot that is not kept for lease renewals, so
every other request on the client waits until it ends.

Some brokers do not free the slot of a running RPC call that is canceled
([cntryl/fitz#607](https://github.com/cntryl/fitz/issues/607)). A client that cancels many calls on
one connection then reaches the broker's limit, and reconnects.

Overlapping RPC worker patterns use available matching handler capacity. When broker and
local capacity become available in different orders, admitted calls wait locally within a
bounded queue; their cancellation and remaining budget still apply during that wait.

## The seven domains

### KV — transactional key/value

```csharp
await using var tx = await client.Kv.BeginAsync(
    "kv://prod/billing/invoices", KvMode.ReadWrite, ct);

await tx.PutAsync(key, value, ct);
if (await tx.GetAsync(key, ct) is KvFound { Value: var stored }) { Use(stored); }

await tx.CommitAsync(KvDurability.Sync, ct);
```

`GetAsync` returns a `KvGetResult`, which is either a `KvFound` carrying the value or `KvNotFound`.
Read it with a pattern, as above, or with a `switch` over both cases, which the compiler checks
for completeness. Avoid the bare form `result is KvFound found`: code analysis rule CA1508 does
not understand union patterns yet and reports it as always true.

Commit persistence is explicit and has no default: `Sync` waits for durability, `Buffered`
does not. Without a `CommitAsync` the transaction rolls back on disposal. `ScanAsync` returns
a `KvScanResult` whose `HasMore` tells you to continue from the last key.

#### Testing KV consumers

`Cntryl.Fitz.Testing` supplies an `IKvClient` implementation without bringing in an
assertion framework or test host. It is route-isolated and transactional, clones all byte
buffers, supports read-your-writes, commit, rollback, read-only enforcement, optimistic
conflicts, bounded or unbounded mutation subscriptions, configurable scan page caps,
deterministic fault injection, reset-safe transactions, and operation history.

```csharp
using Cntryl.Fitz.Testing;

var kv = new InMemoryKvClient(new InMemoryKvClientOptions { ScanPageSize = 2 });
kv.Seed("kv://tenant/app/teams", "team/a"u8.ToArray(), payload);

var service = new TeamDirectory(kv);
var page = await service.ListAsync(/* ... */);

Assert.Contains(kv.Operations, operation => operation.Operation == KvTestOperation.Scan);
```

Failures match the real client's: the same codes, error class and effect, so `Retryability.IsRetryable`
gives the production answer, and they arrive on the returned task. `ExpireOpenTransactions` simulates
the broker dropping idle transactions. `DisconnectOpenTransactions` simulates a lost connection, which
also closes the handles your code holds. A `GetBatchAsync` call is recorded as one
`KvTestOperation.GetBatch`, with its lookups in `BatchRequests`.

Production and test transactions can use `ScanAllAsync` to own continuation safely in
either direction. It rejects an empty page whose `HasMore` flag is set. Use `Cntryl.LexKey` to construct typed keys and range bounds, then pass
`LexKey.AsMemory()` directly to Fitz without copying.

#### Indexed KV directories

`Cntryl.Fitz.Extensions` turns declared query shapes into bounded primary-key or covering-index
scans. The application declares its indexes and maps external sort or filter input to them.
Fitz owns atomic index maintenance, bounds, keyset continuation, and generation migration.

```csharp
var byName = new KvDirectoryIndex<Team>(
    "by_name", generation: 1,
    static team => [team.Name.ToUpperInvariant()]);

var teams = new KvDirectory<Team, Guid>(
    "teams",
    TeamJsonContext.Default.Team,
    static team => team.Id,
    static id => [id],
    [byName]);

await teams.InsertAsync(transaction, team, ct); // no read
var page = await teams.QueryAsync(client, route,
    byName.Query().Take(50).After(cursor), ct);

// Use a caller-owned transaction to see its staged writes.
var same = await teams.QueryAsync(transaction, byName.Query().Take(50).After(cursor), ct);

// Page the existing primary rows directly when identity order is the required order.
var primaryPage = await teams.QueryPrimaryAsync(transaction, limit: 50, cursor: primaryCursor, ct);
```

Record operations and queries accept a caller-owned `IKvTransaction`. The `(client, route)`
query forms open a short read-only transaction. `GetAsync(client, route, id)` sends one batch
read, or opens a short transaction if the broker does not support batch reads. Cursors are bound
to the route the query ran on, taken from `IKvTransaction.Route`, so a cursor from one route is
rejected on another.

`WithPrefix` restricts a query to the rows whose index key begins with the given parts. Parts match
as a whole: `byTenant.Query().WithPrefix(["acme"])` returns the rows of `acme` and not those of
`acme2`. A string or byte-array part that contains a zero byte cannot be told apart from several
parts, because a zero byte separates the parts of a stored key.

Primary-key pages are ascending and bounded, and use their own route-bound opaque cursors.
They read the primary rows already maintained by the directory, including historical rows, so
they require no secondary index, backfill, migration marker, or request-path write.

A cursor carries the last key of its page, so every primary key and index key must fit one. With the
default `KvDirectoryOptions.MaximumCursorBytes` of 2,048, a key can be 2,027 bytes long. A write with a
longer key fails before it sends anything; raise the option if your keys are longer.

`UpsertAsync` reads the previous primary record so it can remove old index rows. Hot paths that
already know the previous value use `ReplaceAsync(previous, current)` instead. Both write every
current row and delete only the index rows whose key is gone.

To add an index generation, deploy a schema containing both generations (ordinary writes then dual-write), backfill
the new generation in bounded batches, switch application reads, deploy a schema that no longer
writes the old generation, and finally delete the old range.

For tests using `InMemoryKvClient`, each subscription defaults to 256 buffered
notifications. Operation history retains up to 4,096 records and 16 MiB of
estimated storage. Configure it with `OperationHistoryCapacity` and
`MaxOperationHistoryBytes`. `DroppedOperationCount` reports history records that
were evicted or skipped.

### Queue — work distribution

```csharp
await client.Queue.EnqueueAsync("queue://prod/billing/outbox", body, ct: ct);

var items = await client.Queue.ReserveAsync(
    "queue://prod/billing/outbox", TimeSpan.FromSeconds(30), batchSize: 10, ct: ct);

foreach (var item in items)
{
    await Process(item.Body);
    await item.CompleteAsync(ct);
}
```

A reserved item not completed within its lease returns to the queue. Call `ExtendAsync` if
processing legitimately runs long.

Canceling a waiting `ReserveAsync` ends only your wait. The broker still holds that request until
it has a message or the wait runs out, and it counts against `MaxInFlightRequests` until then.
The client returns any message that arrives afterwards with NACK, so another consumer can reserve
it at once. It has still used one delivery attempt. If the broker did not negotiate NACK, the
message stays hidden until its lease expires.

The queue wire carries no delivery-attempt count, so the client does not expose one. Do not
build redelivery logic that depends on counting attempts.

#### Queue backpressure and acknowledgement retries

Queue capacity error `4005` means the request was rejected before admission.
Use bounded backoff and a cancellation or deadline budget. For a rejected ACK,
keep the existing reservation and retry its completion while the lease remains
valid. Retrying the ACK only requires the reservation handle. Successful completion
closes the reservation.

A timeout, disconnect, cancellation after sending, or error `4007` can leave the
outcome unknown. Do not blindly replay enqueue, reserve, or completion in those
cases. Reconnection invalidates old reservation handles. Treat retryability as one
input to the application's retry policy.

### Notice — fire-and-forget pub/sub

```csharp
await client.Notice.PublishAsync("notice://prod/app/deployed", body, ct);
```

No delivery guarantee and no persistence: subscribers connected at publish time receive it.

### RPC — request/response with streaming

The first `MoveNextAsync` sends the request. Each call supports one enumeration.
Disposing the enumerator before that move reports `RequestNotSent` through `call.Cancellation`.
Breaking out after dispatch requests cancellation on the sending session. An uncertain write reports `Unconfirmed`. `CallStreamingAsync(route, body,
timeout, ct)` adds an end-to-end budget, capped at one day. Worker
`RpcRequest.RemainingTime` accounts for time since transport receipt, including
time waiting in the local dispatcher. The handler token is cancelled by broker
cancellation, local budget expiry, or connection loss.

When the budget runs out, whoever notices first ends the call. The caller gets an
`OperationCanceledException` from its own clock, or an `RpcException` with
`FitzErrorCodes.RpcTimeout` from the worker or the broker. Handle both as a timeout.

For an A → B → C chain, B passes both the remaining budget and its handler token:

```csharp
await using var worker = await client.Rpc.RegisterWorkerAsync(
    "rpc://prod/app/b", async (request, writer, handlerToken) =>
    {
        await foreach (var frame in client.Rpc.CallStreamingAsync(
            "rpc://prod/app/c", request.Body, request.RemainingTime, handlerToken))
        {
            await writer.SendAsync(frame.Body, ct: handlerToken);
        }
        // Release invocation-owned resources before the handler returns.
        await writer.SendAsync(ReadOnlyMemory<byte>.Empty, isEnd: true, handlerToken);
    });
```

Disposing or cancelling a response enumerator requests remote cancellation when
negotiated. The call's `Cancellation` task reports the broker outcome. `Forwarded`
confirms delivery of a cancellation signal to a worker; it does not prove that
work or side effects stopped. Older brokers receive unchanged bytes and return
`Unsupported` for remote cancellation. Disposal removes downstream token links
without cancelling unrelated invocations.

A terminal response does not acknowledge worker cleanup. The SDK sends a
negotiated cleanup acknowledgment after the handler and its `finally` blocks
complete and the local worker credit is released. Broker cancellation discards
a buffered invocation's payload and acknowledges cleanup before a deferred
callback runs. Active handlers acknowledge after their cleanup completes.
Cancellation does not imply
rollback or safe retry after dispatch. A worker that ignores cancellation can
lose its session when the broker's configured grace expires; other active work
on that session can then be indeterminate.

`RpcCancellationChainTests` uses real SDK handlers for both cancellation and
inherited deadline expiration. Set `FITZ_RPC_CHAIN_ADDR` to a TCP or WebSocket
candidate broker endpoint, and `FITZ_BROKER_JWT_HMAC_SECRET` for authenticated
scenarios. These checks do not publish packages or create release tags.

The full conformance suite restarts its broker for reconnect acceptance. A
native candidate runner can set `FITZ_BROKER_RESTART_EXECUTABLE` plus
`FITZ_BROKER_RESTART_ANON_ARGUMENTS` and `FITZ_BROKER_RESTART_AUTH_ARGUMENTS`.
The executable must restart the same isolated broker instances addressed by
the test endpoint settings. The default runner uses this repository's Docker
Compose services. The test fixture invokes the configured executable directly,
without a shell, and waits for the selected endpoint to become ready again.

```csharp
await foreach (var frame in client.Rpc.CallStreamingAsync("rpc://prod/app/resize", body, ct))
{
    Accumulate(frame.Body);
}
```

Serving:

```csharp
await using var worker = await client.Rpc.RegisterWorkerAsync(
    "rpc://prod/app/*",
    async (request, response, ct) =>
    {
        await response.SendAsync(Handle(request.Body), isEnd: true, ct);
    },
    ct: ct);
```

A response is a stream: send as many frames as you like, and mark the last with `isEnd: true`.
The caller buffers `AsyncHandlerOptions.SubscriptionBufferCapacity` frames per call, 256 by
default. If it falls further behind, the call fails with `SubscriptionBackpressureException`.
If the handler finishes without marking one, the SDK ends the call with an error: `RpcTimeout`
(6007) when the call's budget or `AsyncHandlerOptions.Timeout` ran out, `RpcBackendError` (6006)
otherwise. A handler that throws is reported the same way, and also as `RpcTimeout` when it throws
the `RpcTimeout` of a call it made. A call the broker cancelled needs no final frame.

A worker handles one call at a time unless `RpcWorkerOptions.MaxConcurrency` allows more. That is
the only limit by default, whatever the processor count, so a handler may call another worker on
the same client. A configured `AsyncHandlerOptions.MaxConcurrency` also applies, across all RPC
workers on the client. Leave room in it for nested calls.

Worker registrations are restored across reconnects until they are unregistered or disposed.
Disposal always ends the registration, even while the broker cannot be reached. A failed
`UnregisterAsync` leaves the worker registered and can be repeated.

### Lease — distributed mutual exclusion

Prefer the managed form, which owns acquisition, renewal, cancellation, and release:

```csharp
await client.Lease.WithLeaseAsync(
    "lease://prod/billing/leader", TimeSpan.FromSeconds(30),
    async (authority, leaseCt) =>
    {
        while (!leaseCt.IsCancellationRequested)
        {
            await DoLeaderWork(authority.FencingToken, leaseCt);
        }
    },
    ct: ct);
```

The callback token is cancelled the moment the client observes a disconnect or any other loss
of lease ownership — honour it promptly. `authority.FencingToken` is the monotonic token from
the successful acquire; pass it to any downstream system that needs to reject a stale holder.

If the process was suspended for a whole TTL, the callback is cancelled as soon as it resumes,
without asking the broker. Cancelling your own token cancels the callback at once, then releases
the lease. If a renewal is in flight, `WithLeaseAsync` first waits for its answer, for at most five
seconds, because only a lease that is known to be held is released.

Canceling a waiting acquire ends only your wait. If the broker grants the lease anyway, the client
releases it as soon as the grant arrives.

Each acquisition is its own owner. Two callers that share one client therefore exclude each
other just as two processes do: the second fails with `FitzErrorCodes.LeaseHeld`, or takes its
own place in the broker's queue if it waits. The cost is that a client cannot take back a lease
it failed to release. After a failed release, or an `ILease` that was dropped without one, the
same client waits for the old lease to expire, like any other client. The owner values that
`QueryAsync` and `ListAsync` report name one acquisition, not a client or a process.

Lease renew and release take priority over other operations waiting on the same connection.
The SDK reserves one active slot and one waiting slot for them when the respective limit is
greater than one. Acquire does not use them, so waiting acquires cannot block a renewal. A
single-slot configuration can prioritize queued renewals when space is available, and an
active write runs to completion. WebSocket heartbeats and TCP
keepalive use the transport directly. A local queue rejection does not invalidate a lease
handle. Managed leases retry a local queue rejection when enough time remains for another
full attempt. If the acquired grant is already due for renewal, the callback waits for
successful confirmation.

Requests that the broker may hold, such as a queue reserve, a lease acquire, or an RPC call,
leave one more slot free for short requests when the limit is greater than two. Queue complete, nack, and
extend also go ahead of other waiting requests. RPC worker replies and notices published
without an acknowledgement need no slot, because the broker does not count them.

Implementing `ILeaseClient` yourself (a test double, say) means writing the two
authority-aware `WithLeaseAsync` overloads; the cancellation-only pair is supplied by the
interface and discards the fence. No member throws `NotSupportedException`.

`AcquireAsync` returns a low-level `ILease` if you need to manage the lifetime yourself. To wait
out contention rather than failing immediately, pass `LeaseExecutionOptions`. Note that it is a
class with init-only properties, not a positional record like the other options types, so it
takes an object initializer:

```csharp
var options = new LeaseExecutionOptions { WaitForAvailability = true, Wait = TimeSpan.FromSeconds(30) };
```

Lease observation defaults to 4 MiB of pending route storage and 64 MiB for each snapshot
under construction or published. Tune these with `LeaseObserveOptions.MaxPendingRouteBytes`
and `MaxSnapshotBytes`. If route tracking fills, the observer keeps the last complete
`View` with `IsReady` false while it reconciles. An oversized initial inventory throws
`LeaseException` with code `INVENTORY_LIMIT_EXCEEDED`. An active observer retains its
last complete view and retries. After route tracking filled, `Updates` reports every difference
between the old and the new view. `Updates` drops older entries first when it runs short of room.
If shared receive pressure takes the latest pending change, `Updates` ends with
`SubscriptionBackpressureException` and `View` stays current.

### Stream — ordered, offset-addressed records

```csharp
await foreach (var batch in client.Stream.ReadAsync(route, fromOffset: 0, StreamReadMode.Replay, ct: ct))
{
    foreach (var record in batch.Records)
        Handle(record.Body.Span, record.Offset);
    await SaveCheckpointAsync(batch.NextOffset, ct);
}
```

Appending is transactional through a session:

```csharp
await using var session = await client.Stream.BeginAsync(route, ct: ct);
await session.AppendAsync(expectedOffset, body, ct: ct);
await session.CommitAsync(StreamCommitMode.Sync, ct);
```

Use `Buffered` when losing recently accepted commits after a broker crash is acceptable. `Sync`
waits for the broker's synchronous write policy before returning.

`AppendAsync` takes the offset you expect to write at; a mismatch is an optimistic-concurrency
failure, reported as `StreamException` with `DomainCode ==
FitzErrorCodes.StreamConcurrencyConflict`. `BeginAsync` reports
`FitzErrorCodes.StreamSessionAlreadyActive` when an append session currently owns the resource
stream. These are distinct structured write-contention conditions; classify on the
code, never on the message.

`Replay` yields the first caught-up batch and completes. `Follow` subscribes before reading
and resumes at the last yielded `NextOffset` after commits and successful reconnections.
Use `StreamReadOptions` to set `BatchSize` (default 100), `Filter`, and `MaxBytes`.

One `Replay` reads one snapshot of the stream. If the client reconnects between two batches, the
replay continues at the last yielded `NextOffset` with a newer snapshot. Nothing is skipped or
repeated, but events committed after the replay started can be included.

Both modes read one batch ahead while you process the current one, so a reader can hold two
batches. An error on the batch read ahead is raised when you ask for that batch. Leaving the loop
early cancels the pending read.

Each batch includes its requested `FromOffset` and its `NextOffset` on the selector’s axis.
Process empty and filtered-only batches too. `Items` contains the delivered events and
filtered markers, including the broker’s reason when supplied. `Records` contains the
visible events in order.


For filtered reads, the SDK can register the filter once and reuse a compact
handle throughout the connection when the broker negotiates capability 7.
Inline READ covers older brokers and filters that cannot be admitted to the cache.
After a broker rejects a registration for quota, reads with that filter use inline READ
while the rejection is cached for up to 30 seconds.
The per-client cache defaults to 256 entries and 16 MiB of retained filter data.
Set `ClientConfig.MaxStreamReadFilterCacheEntries` and
`MaxStreamReadFilterCacheBytes` alongside the broker’s filter limits for larger workloads.
An entry limit of zero selects inline READ for all filters.

### Schedule — cron-driven delivery

```csharp
var id = await client.Schedule.CreateAsync(
    "schedule://prod/billing/reports/nightly", "0 2 * * *", ScheduleDeliveryMode.Once, payload, ct);
```

`Broadcast` delivers each firing to every current subscriber; `Once` delivers it to exactly
one. `ListAsync(continuation, limit)` pages through schedules: pass each page's
`Continuation` to the next call until `HasMore` is false.

Use `await foreach` with `client.Schedule.EnumerateBySelectorAsync(selector, ct)`
to read one matching page at a time. `ListBySelectorAsync` collects up to 10,000
matches and 64 MiB of estimated result storage, then throws
`ScheduleException` with code `LIST_RESULT_LIMIT_EXCEEDED` if more matches remain.

## Dependency injection and hosting

```csharp
services.AddFitzClient(new ClientConfig(new Uri("ws://127.0.0.1:4190/ws")));
```

This registers `ClientConfig`, `FitzClient`, and an `IHostedService` that connects on start
with `ConnectWhenReadyAsync` (set `FitzClientHostingOptions.Startup` to change that) and closes
on stop, all through explicit factories rather than container type activation, so nothing
reflects over your types at startup. Inject `FitzClient` (or `IFitzClient`) wherever you need
it; it is a singleton and safe to use concurrently. Registering a second unkeyed client throws;
use `AddKeyedFitzClient` for more than one.

## Observability

The core takes no logging dependency. Supply your own through `FitzObservabilityOptions`:

```csharp
new ClientConfig(url)
{
    Observability = new FitzObservabilityOptions(
        Logger: myLogger,      // IFitzLogger
        Tracer: myTracer,      // IFitzTracer
        Meter: myMeter,        // IFitzMeter
        OnLifecycleEvent: e => ...),
};
```

Lifecycle events cover connect, authentication rejection, connection loss, reconnect, retry,
timeout, and queue saturation. Instrumentation is guarded, so a throwing logger cannot corrupt
connection state. The client also emits standard `System.Diagnostics` activities.

`IFitzMeter` receives the following measurements.

| Instrument | Measurement |
| --- | --- |
| `fitz.request.count` | Completed wire attempts, including rejection before send. |
| `fitz.request.duration` | Seconds per wire attempt, including admission and the response wait when applicable. |
| `fitz.request_gate.in_flight` and `fitz.request_gate.queued` | Active and queued request counts sampled at admission and completion. |
| `fitz.request_gate.waiting_for_connection` | Waiters held before the connection is ready. |
| `fitz.request_gate.full` | Requests shed by either connection admission queue. |
| `fitz.async_handlers.active` and `fitz.async_handlers.queued` | Running and queued handlers of one domain, with a `domain` attribute. |
| `fitz.subscription.notification.received` | Subscription notification frames received from the broker. |
| `fitz.subscription.notification.dropped` | Frames discarded during dispatch or activation, and failed local deliveries. One frame can fan out to several handles. |

Request and notification attributes use fixed `domain`, `operation`, and `outcome` values.
Correlated attempts report the broker's response status. One-way and streaming RPC sends report
`sent` after their outbound write. The latter measurement covers dispatch time through the
write and each retry counts as its own attempt. Routes and payloads are excluded from attributes.

### Operation spans and metrics

Subscribe your OpenTelemetry providers to the client's `ActivitySource` and `Meter`, both named
`Cntryl.Fitz` and versioned with the package. `AddFitzInstrumentation` is in
`Cntryl.Fitz.DependencyInjection`; without that package, call `AddSource("Cntryl.Fitz")` and
`AddMeter("Cntryl.Fitz")`.

```csharp
using var tracerProvider = Sdk.CreateTracerProviderBuilder()
    .AddFitzInstrumentation()
    .Build();

using var meterProvider = Sdk.CreateMeterProviderBuilder()
    .AddFitzInstrumentation()
    .Build();
```

Every operation produces one span and one duration measurement, whether it succeeds or fails.
Duration instruments record seconds and advise buckets from 1 ms to 60 s, so no view is needed.
Span names are `{operation} {destination}`.

| Domain | Operations | Duration instrument |
| --- | --- | --- |
| `kv` | `begin`, `get`, `get_batch`, `put`, `insert`, `delete`, `delete_range`, `scan`, `commit`, `rollback`, `drop`, `subscribe`, `unsubscribe` | `fitz.kv.operation.duration` |
| `stream` | `begin`, `append`, `commit`, `rollback`, `read` (per page), `last`, `get_metadata`, `drop`, `subscribe`, `unsubscribe` | `fitz.stream.operation.duration` |
| `lease` | `acquire`, `renew`, `release`, `query`, `list`, `subscribe`, `unsubscribe` | `fitz.lease.operation.duration` |
| `rpc` | `call` (the whole response stream), `process` (a worker's handler), `register_worker`, `unregister_worker` | `fitz.rpc.operation.duration` |
| `schedule` | `create`, `create_batch`, `list`, `cancel`, `subscribe`, `unsubscribe` | `fitz.schedule.operation.duration` |
| `queue` | `send`, `receive`, `extend`, `complete`, `nack`, `subscribe`, `unsubscribe` | `messaging.client.operation.duration` |
| `notice` | `send`, `receive` (span only), `subscribe`, `unsubscribe`, `unsubscribe_all` | `messaging.client.operation.duration` |

`send` also counts `messaging.client.sent.messages`, including failed sends, and a KV conflict
counts `fitz.kv.conflict`.

| Attribute | On | Value |
| --- | --- | --- |
| `outcome` | spans and metrics | `success`, `error`, `conflict`, `canceled`, or `empty` (a reserve that found nothing) |
| `error.type` | spans and metrics, failures only | The Fitz error code, such as `1053`; a client-side code or exception type name where there is none |
| `messaging.system`, `messaging.destination.name`, `messaging.operation.name`, `messaging.operation.type` | queue and notice | |
| `db.system.name`, `db.operation.name` | KV | |
| `fitz.operation.name` | stream, lease, RPC, schedule | |
| `fitz.route.template` | all but queue and notice | |
| `fitz.request_gate.wait` | spans | Seconds spent waiting for a request slot, when the request waited |
| `fitz.request.retry_count` | spans | Automatic retries, when there were any |
| `messaging.message.body.size` | `send` spans | Bytes |

A conflict is `1053` (isolation), `1055` (insert of an existing key), or `2050` (stream offset).

A queue `receive` with a `wait` creates its span only when it returns items or fails, so an idle
worker leaves no spans; each empty poll is still measured with outcome `empty`. The periodic
reconciliation of a lease observer creates no spans. Subscriptions create a span when they
subscribe and unsubscribe, not while idle.

### Names, routes, and privacy

Keys, values, bodies, exception messages, and concrete routes are never recorded by default.
The destination in span names and metric tags is the route scheme, such as `queue`. Register
templates to distinguish routes without creating a series per identifier:

```csharp
Observability = new FitzObservabilityOptions
{
    RouteTemplates = ["queue://*/orders/*", "kv://*/users/*"],
    IncludeRouteInSpans = false, // true adds the concrete route to spans as fitz.route
};
```

Operations without a single route (`get_batch`, `create_batch`, schedule `list`,
`unsubscribe_all`) are always named by scheme.

### Trace context

When the broker negotiates the `trace_context` capability (ID 5), each request carries the W3C
`traceparent` and `tracestate` of the current activity, which is the operation's span when the
source is subscribed. A queue `receive` with a `wait` carries the caller's context, because its
span does not exist yet. Nothing extra is sent to a broker without the capability, or when the
value would exceed 1,024 bytes. Baggage is not propagated.

On delivery:

- An RPC worker's handler runs inside a `process rpc` span whose parent is the caller, when the
  source is subscribed.
- A notice carries the publisher's context in `NoticeMessage.TraceContext`, and its receipt is
  recorded as a `receive notice` span under it. Messages are consumed by your own loop, so start
  your processing activity with that parent, or link to each context when processing a batch.

Queue `receive` and stream `read` and commit notifications do not carry trace context yet: the
broker would have to store it with each message. A consumer of those cannot be joined to its
producer's trace.

If you supply a custom `ITransport` via `ClientConfig.TransportFactory`, override
`ITransport.TransportName` with a constant so it is labelled in telemetry; it defaults to
`"custom"` rather than inspecting the runtime type.

## Trimming and Native AOT

All three runtime packages are trim-safe and Native-AOT-safe with no configuration on your
side. They use no reflection on any code path and declare no dynamic-access contracts. See
[aot-and-reflection.md](aot-and-reflection.md) for how that is enforced and what to avoid if
you contribute.
