# Changelog

## Unreleased

- Bound SDK send and receive buffers to 64 MiB each by default, with connection options for both limits.
- Release Stream sequence state on local withdrawal and detach paused RPC calls on disconnect. Accepted RPC replies remain readable.
- Stream large schedule selector results with `EnumerateBySelectorAsync`. Bound collected schedule results, lease inventories, and in-memory KV test history.
- When the receive buffer is full, discard the unread messages of the consumers that hold the most instead of failing healthy subscriptions.
- Lease observers become ready again while leases keep changing after route tracking filled, and `Updates` reports what changed meanwhile. It ends with `SubscriptionBackpressureException` if the latest change cannot be buffered.
- An RPC worker's final error waits for room in a full send queue. Broker cancellation ends the wait so cleanup can be acknowledged.

## 4.7.3

- Reuse negotiated Stream READ filter registrations across replay and follow. The client bounds each session cache and uses inline filters when registration is unavailable. (#175)

- Reduce allocations in request framing, Stream reply decoding, and Schedule requests. Reject oversized frames before allocating them. (#176)

## 4.7.2

### Performance

- TCP reads can supply several frames at once. When a write finishes, the transport combines
  waiting frames from the same session into one write of up to 64 KiB. (#129)
- KV reads and queue reservations reuse private response buffers for single values and large
  items. A small item from a multi-item response keeps only its own bytes. (#158)
- Uncontended transaction operations can enter the semaphore without linking cancellation
  tokens. (#159)
- RPC workers calculate pattern specificity once at registration. Worker selection and trace
  templates match route segments without allocating strings. Queued notifications copy their
  payload outside the lock shared with requests. (#160)

## 4.7.1

### Breaking changes

- FITZ003, an error by default, reports discarded subscriptions in every domain, and discarded
  handles when the call ends in `.ConfigureAwait(...)`. Code that drops these handles stops building
  until it keeps them. To phase it in, set `dotnet_diagnostic.FITZ003.severity = warning`. (#162)
- Invalid constant addresses passed to `ILeaseClient.SubscribeAsync` (FITZ002) and
  `INoticeClient.PublishWithAckAsync` (FITZ001) fail the build. The client already rejected them at
  run time. (#161)
- Every lease acquisition is its own owner, so callers that share a client exclude each other. A
  client can no longer take back a lease it failed to release; it waits for the lease to expire.
  `LeaseInfo.Owner` and `LeaseListItem.OwnerId` now change with every acquisition. (#121)
- A connection that closes before HELLO fails with `ConnectionException` instead of
  `AuthenticationException`, and the client can connect again. `TokenProvider` is called before the
  transport opens. (#124)
- RPC calls and one-way sends report a transport that fails during the send as `ConnectionException`,
  as requests already did. They used to throw the transport's own exception, such as `IOException`,
  `SocketException` or `WebSocketException`, which is now the inner exception. (#140)
- `KvDirectoryQuery.WithPrefix` matches whole key parts: a prefix of `acme` no longer returns rows of
  `acme2`. A cursor from an earlier version that stopped on such a row is rejected as
  `InvalidCursor`. (#127)
- Directory writes and backfills reject a primary or index key that is too long for a page cursor
  (2,027 bytes by default; raise `KvDirectoryOptions.MaximumCursorBytes`). (#156)

### Behavior changes

Leases

- A lease that the broker grants after its caller canceled or timed out is released at once. If the
  broker does not answer a waiting acquire at all, it now fails after the wait plus `Timeout`, or
  plus five seconds if that is shorter, instead of after `Timeout` alone. (#121)
- `WithLeaseAsync` releases the lease when the caller cancels during a renewal, which can delay its
  return by up to five seconds. It cancels the callback at once when the process was suspended for a
  whole TTL. (#150)
- A reconnect no longer waits for lease observers to list their inventory, and an observer's
  `IsReady` becomes false as soon as the connection is lost. The client can be connected while an
  observer is not ready yet. (#126, #149)

Connection

- A token rejected during a reconnect ends reconnection and closes the client, as documented. The
  client used to keep retrying. (#125)
- Cancelling a request no longer closes the connection it shares, and returns at once instead of
  waiting for a stalled write. A frame that has started to write still goes out, so the broker may
  act on it. Requests cancelled before they were sent no longer count towards the 1,024 late
  responses that reset the connection. (#134)
- `ClientConfig.Timeout` also covers the wait for a request slot and for the connection to be free to
  write. A request that times out there is never sent, and `FitzRequestOutcome.WasNotSent` is true for
  it. An RPC call's wait to write is limited by its own budget and cancellation instead. (#133)
- A request holds its in-flight slot for as long as the broker counts it: an RPC call until it ends,
  and a canceled or timed-out request until its late response. With the broker's limit of 64, at most
  62 RPC calls are open at once and more calls wait. If late responses stay overdue and block new
  requests for a whole `Timeout`, the client reconnects. Brokers affected by cntryl/fitz#607 do not
  free the slot of a running call that is canceled, so many cancellations on one connection still
  end in a refused request and a reconnect. (#131)
- Lease renew and release keep the reserved request slot, and lease acquire no longer has priority.
  Queue complete, nack and extend go ahead of other waiting requests, and requests that the broker may
  hold leave a slot free for short ones. One-way sends no longer wait for a slot. (#132)
- Broken WebSocket and TCP connections count as retryable and are reported as `transport_error`. A
  payload over the frame limit is reported as not sent. (#140)
- Closing a transport takes at most two seconds, even when the peer does not answer or a write has
  stalled. Sends still queued when a transport is disposed fail at once as not sent. (#136)
- On Linux, a TCP connection notices a peer that vanishes while a request is in flight, after about
  `Heartbeat.Interval` plus `Heartbeat.Timeout`. Infinite or very large heartbeat values no longer
  throw or give the strictest keepalive. (#137)
- Each `fitz.reconnect` span starts its own trace, and background loops no longer inherit the
  caller's `Activity` or other `AsyncLocal` values. (#139)

Telemetry

- Duration histograms advise buckets from 1 ms to 60 s, and `fitz.async_handlers.active` and
  `fitz.async_handlers.queued` have a `domain` attribute. Dashboards that use the old buckets or the
  gauges without a domain need a change. (#165)
- Retried reads that run out of time are counted as `timeout` instead of `canceled`. (#133)

RPC

- A worker handler that runs out of time, or returns without a final frame, fails the call with
  `RpcTimeout` or `RpcBackendError` instead of leaving the caller waiting. A handler that fails
  because a call it made ended with `RpcTimeout`, or after its own call ran out of time, reports
  `RpcTimeout` too. When a call's own `timeout` ends, the
  caller can now get that `RpcException` instead of an `OperationCanceledException`. (#122)
- RPC handlers are limited by each worker's `MaxConcurrency` by default, not by the processor count.
  Set `AsyncHandlerOptions.MaxConcurrency` to keep a limit per client. (#144)
- `AsyncHandlerOptions.SubscriptionBufferCapacity` also sizes the response buffer of each RPC
  call. (#145)

Subscriptions and workers

- Disposing a subscription or an RPC worker registration, or a delivery failure on a subscription,
  always ends it. A reconnect no longer restores it, and a worker's pattern can be registered again.
  If the broker refuses an unsubscribe or does not confirm that a worker is gone, the client resets
  the connection, which also ends its leases and open transactions. If the connection is too busy to
  send the request, or is still being restored, the client keeps trying in the background instead.
  Until then the broker keeps the subscription, and using the same pattern again waits for it, for at
  most `Timeout`. (#141, #169)
- `INoticeClient.UnsubscribeAllAsync` resets the connection when it is canceled or times out after
  its request was sent, so that open handles are restored instead of going silent. It waits at most
  `Timeout` for earlier subscription changes to finish. (#143)
- Each subscription handle holds exactly `SubscriptionBufferCapacity` notifications; a burst could
  briefly hold about twice that. A slow callback or a small `QueueCapacity` no longer faults
  subscription handles. (#147)

KV, Stream and Queue

- Canceling or timing out a KV or Stream `BeginAsync` no longer leaves a transaction or session open
  on the broker: a late success is rolled back. (#120)
- Messages handed to a `ReserveAsync` call that was canceled or timed out are returned with NACK
  instead of staying hidden until their lease expires. Each has used one delivery attempt. (#152)
- Queue TTL and `GetBatchAsync` wait for a ready session before they decide whether the broker
  supports the feature. (#151)
- A stream replay continues after a reconnect with a newer snapshot from the last yielded offset. It
  used to send a cursor that the new broker process does not accept. (#153)

`KvDirectory` and `InMemoryKvClient`

- `InMemoryKvClient` fails like the real client: broker errors carry their class and effect, so
  conflicts are retryable; failures arrive on the returned task; `Completion` faults on overflow and
  ends on `Reset`; and routes follow the shared grammar. (#164)

### Additions

- `InMemoryKvClient.DisconnectOpenTransactions()`, `KvTestOperation.GetBatch` and
  `KvTestOperationRecord.BatchRequests`, to test connection loss and batch reads. (#164)
- An `RpcWorkerRegistration` constructor that takes a release callback. (#141)

### Fixes

- `WithLeaseAsync` renews a lease that the broker reports as already held before it runs the
  callback. (#119)
- Lease observers no longer lose changes that arrive during a LIST, or whose LIST fails, until the
  next reconciliation. They accept any positive `ReconciliationInterval`. (#149, #150)
- `ConnectAsync` can recover after a failed manual attempt or a throwing `TransportFactory`, and a
  late failure no longer closes a newer session. (#130)
- `ConnectWhenReadyAsync` retries after a HELLO timeout within its own deadline, and an infinite
  `MaxBackoff` means no cap. (#135)
- The client connects to brokers that allow messages over 1 MiB. Its own maximum stays 1 MiB. (#138)
- A cancelled or timed-out `RegisterWorkerAsync` is withdrawn from the broker, and a call that
  matches no local worker gets `RpcRouteNotRegistered` instead of no reply. (#123)
- An RPC call whose final frame arrived before the connection closed completes normally instead of
  throwing `ConnectionException`. (#142, #167)
- A `TokenProvider` that throws `AuthenticationException`, or a `ProtocolException` with a rejection
  code, fails only that connection attempt. It used to close the client for good or end reconnection,
  as if the broker had refused the connection. (#168)
- `CloseAsync` waits, for up to `Timeout` (30 seconds if that is infinite), for a `ConnectAsync`
  attempt that is still running. Once the client is closing, `TokenProvider` is not called and no
  transport is opened. A connection callback that closes the client during a reconnect no longer
  waits for itself. (#170)
- Closing the client no longer faults a subscription with `AsyncHandlerOverflowException`, and
  `Completion` always completes when a subscription ends. (#146)
- Stream gap reports are no longer lost when a restarted broker reuses subscription ids. (#154)
- `KvDirectory.UpsertAsync` and `ReplaceAsync` work with `byte[]` identities, and a backfill no longer
  commits a page and then fails to return its cursor. (#156)
- FITZ001 no longer rejects area and realm selectors passed to `IStreamClient.MetadataAsync`; an
  invalid one is reported as FITZ002. (#161)
- The FITZ003 code fix no longer rewrites the statement around an expression-bodied lambda, compiles
  in switch sections and next to nested scopes that use the same name, and handles
  `_ = await x;`. (#163)

### Performance

- Successful RPC calls no longer throw and catch an exception while decoding the final frame. (#128)
- A reconnect no longer waits for the lost transport to finish closing, and restores subscriptions
  and RPC workers in parallel. (#136, #148)
- Stream replay and follow read one batch ahead while the current one is processed. (#157)
- `KvDirectory` replaces and upserts delete only index rows whose key is gone, and
  `GetAsync(client, route, id)` takes one request when the broker supports batch reads. (#155)
- A partial KV batch read no longer sends all remaining keys again, a schedule selector stops listing
  once no later schedule can match, and lease observers list 500 leases per page. (#150, #160)

## 4.7.0

- Emit a span and a duration metric for every KV, stream, lease, RPC, schedule, queue and notice
  operation, including failures, with the Fitz error code in `error.type`, a `conflict` outcome,
  and request-gate wait and retry count on the span.
- Send W3C trace context when the broker negotiates `trace_context` (capability 5), and receive
  it on notices (`NoticeMessage.TraceContext`) and RPC worker requests.
- Add `AddFitzInstrumentation()` to `Cntryl.Fitz.DependencyInjection`, which now depends on
  `OpenTelemetry.Api`.
- Add `FitzObservabilityOptions.RouteTemplates` and `IncludeRouteInSpans`. Version the
  `ActivitySource` and `Meter`.
- **Behavior change:** queue and notice span names and `messaging.destination.name` are now the
  route scheme or a registered template, not the concrete route (`send queue`, not
  `send queue://realm/area/resource`). `error.type` is now the Fitz error code, not the exception
  type name, and `messaging.client.sent.messages` also counts failed sends.
- **Behavior change:** on `fitz.connect` and `fitz.reconnect`, `network.transport` is `tcp` (with
  `network.protocol.name` `websocket` where it applies) instead of the transport class name, and
  is omitted for a custom transport. `server.port` is added, and the error status is the
  exception type rather than its message. `IFitzTracer` receives the same attributes.
- `FitzClient.CapabilityIds` can now include 5.

## 4.6.0

- Reserve connection admission capacity for lease acquire, renew, and release. Managed leases
  retry local queue rejections while their renewal window still allows another attempt.
- Expose confirmed pre-send request failures through `FitzRequestOutcome.WasNotSent`.
- Classify broker registration limits across all subscription and worker domains.
- Report operation outcomes, request duration, admission depth, and subscription delivery to
  the optional `IFitzMeter` hook.
- Account for time spent awaiting a lease grant before starting the managed callback and
  scheduling renewals.
- Reuse an authenticated session when an explicit connection attempt races with automatic
  reconnect.

## 4.5.3

- Add messaging tracing spans for queue, notice, and schedule operations.
- Add the black cat NuGet package icon.

## 4.5.2

- Document the `Cntryl.Fitz` OpenTelemetry activity source and meter registration,
  and the W3C trace propagation and privacy expectations.

## 4.5.1

- Expose concrete Stream area and realm watermarks, area and realm pattern heads,
  and the broker offsets assigned to each commit notification.
- Detect possible Stream notification gaps from selector sequences and restored
  subscriptions, with a typed signal on the next delivered commit event.
- Add batched KV reads across resources, using the broker's family snapshot when
  capability 3 is negotiated and read-only transactions as a compatibility fallback.
- Expose broker registration capacities advertised during HELLO and report
  negotiated KV batch and Stream gap-sequence capabilities.
- Start managed lease renewal before invoking callbacks, so synchronous callback
  work cannot delay the renewal loop.

## 4.5.0

- Add scoped `Kv.DropAsync` and `Stream.DropAsync` with explicit Buffered or Sync
  persistence. Reconcile the selected scope after an indeterminate result before
  retrying. Discard checkpoints for Stream offsets reset by DROP.
- Fix `Stream.PeekAsync` decoding of populated broker responses.

## 4.4.0

### Breaking changes

- Use `await using` for `FitzClient`. Concurrent calls to `DisposeAsync()` and
  `CloseAsync(ct)` await the same shutdown. Cancelling a close wait lets cleanup finish in the background.
- Construct `ClientConfig` with its endpoint and set optional settings with an object initializer.
  Direct clients and dependency injection accept the same configuration.
- Rename RPC `CallAsync` to `CallStreamingAsync`. The first `MoveNextAsync()` sends the request.
  Each call permits one enumeration. Disposing before dispatch reports `RequestNotSent`.
  An uncertain write reports `Unconfirmed`.
- Replace record reads and `ReadPageAsync` with `ReadAsync(route, fromOffset, mode, options?, ct)`.
  Choose `StreamReadMode.Replay` for a finite snapshot or `Follow` to resume after catch-up and
  reconnection. Each batch exposes all tagged `Items`, visible `Records`, and the next offset to
  checkpoint. The SDK manages global snapshot continuation internally.

### Fixes and improvements

- Add a runnable workload identity example for AWS STS, Microsoft Entra managed identity, and Kubernetes projected ServiceAccount tokens.

- Supply a `TimeProvider` when constructing a Fitz client or register it in the DI container.
  Client deadlines, built-in transport timeouts, and RPC worker cleanup use that clock.

- Stream subscriptions on one connection share setup for identical selectors and pipeline
  distinct selectors during setup and reconnect. Each async reader has its own bounded buffer.
- Subscription notifications and acknowledgements stay with the session that received them.
  Reconnect discards queued frames from the ended session and publishes notifications after
  the replacement is committed.

## 4.2.0 (2026-11-13)

This release deliberately breaks the public API to remove Wire 2 leftovers and make the
surface more idiomatic. The package stays on 4.x.

### Breaking changes

- Renames `Client` to `FitzClient` and `IClient` to `IFitzClient`.
- Removes `ClientConfig.AuthSettleDelay`, which has had no effect since Wire 3.
- Replaces `IQueueClient.EnqueueWithOptionsAsync` with an `EnqueueAsync(route, body, QueueEnqueueOptions, ct)`
  overload. `QueueEnqueueOptions.TtlHours` becomes `TimeToLive`, a `TimeSpan` that must be a positive
  whole number of hours.
- `QueueAvailabilityEvent` exposes typed `Ready`, `Delayed`, and `InFlight` counts instead of raw `Payload` bytes.
- Removes `QueueItem.Attempt`, `IQueueReservedItem.Attempt`, and `QueueItem.AttemptUnavailable`; the wire
  never reported an attempt count.
- Collapses Schedule listing into one cursor API: `ListAsync(continuation, limit)` returns
  `ScheduleListPage(Entries, HasMore, Continuation)`. `ListV2Async`, `ScheduleCursorPage`, the offset
  parameter, and `ScheduleListPage.TotalCount` are removed.
- `LeaseListItem.AcquiredAt` is a `DateTimeOffset` parsed from the broker's RFC 3339 timestamp. An
  unparseable value fails the page with `LIST_INVALID_RESPONSE`.
- `IKvTransaction.Route` is a required member instead of a default that throws.
- `KvGetResult` is a C# 15 union of `KvFound(Value)` and `KvNotFound`, replacing the record with a `Found` flag
  and a nullable `Value`. Read it with `result is KvFound { Value: var bytes }` or a `switch` over both cases.
- Invalid client-side routes and patterns throw `ArgumentException` (with `ParamName`) instead of a domain
  exception carrying `INVALID_ROUTE`. Broker-reported route errors are unchanged.
- A closed `FitzClient` throws `ObjectDisposedException` instead of a retryable `ConnectionException`.
- `FitzException` moves to `Cntryl.Fitz.Abstractions` (same namespace); `ErrorClass` and `ErrorEffect` are
  init-only. `SubscriptionBackpressureException` and `AsyncHandlerOverflowException` now derive from
  `FitzException`.
- `ILeaseClient.AcquireAsync` and `LeaseExecutionOptions.Wait` reject waits above the broker's 30-second cap
  with `ArgumentOutOfRangeException`. `IQueueClient.ReserveAsync` rejects batches above 1,024.
- `KvDirectory`: `Page<T>` becomes `KvDirectoryPage<T>`, `DeleteAsync` becomes `DeleteByIdAsync`, and
  directories are built with `KvDirectory.Define(...)`.
- Dependency injection: `AddFitzClient` connects with `ConnectWhenReadyAsync` by default (configurable through
  `FitzClientHostingOptions.Startup`) and throws when a client is registered twice.
- Analyzers FITZ001–FITZ004 report errors instead of warnings.
- Every domain reads broker responses the same way. A response with an unknown status byte now fails with
  `{OPERATION}_INVALID_RESPONSE` (was `{OPERATION}_FAILED` for Lease, Notice, Schedule, Stream, and RPC), and a
  failed `ENQUEUE` message reads `ENQUEUE failed: …` like every other operation.

### Fixes and improvements

- Subscription changes during reconnect wait outside the restoration gate and send on the validated session.
- RPC cancellation sends are bounded and stay on the session that sent the call. RPC worker replies and cleanup
  acknowledgements also stay on their originating session.
- Concurrent `CloseAsync` calls share the same shutdown. Each caller can cancel its own wait.
- Request admission discards canceled waiters immediately and preserves FIFO order for live requests.
- The CONNECT build identifier is generated at compile time.

- Lease acquisition follows Wire 3: a queued ACQUIRE is one correlated request whose grant, timeout, or error
  arrives on the final frame. The multiplexer stops the response timeout once a non-final frame arrives.
- `WithLeaseAsync` cancels the callback's token when the connection drops, even while the callback is busy
  with synchronous work, and retries a renewal the broker definitely rejected while the lease still has slack.
- An explicit RPC call budget is no longer cut short by the default response timeout.
- Ordered `SemaphoreSlim` shutdown for subscription handles, worker registrations, KV transactions, stream
  sessions, lease handles, and domain clients: disposal drains in-flight operations before releasing resources.
- Records malformed or undeliverable notifications on the `fitz.notification.dropped` counter.
- Rejects missing or repeated cursors while listing schedules by selector, instead of paging forever.
- Reads stream commit offsets from top-level response properties only.
- Releases the socket when a TCP connect fails partway.
- Request retry and reconnect share one jittered exponential backoff.
- `ConnectWhenReadyAsync` always reports an elapsed deadline as `TimeoutException`. It could surface as
  `OperationCanceledException` when the deadline's timer fired a moment before the clock reached it. A zero
  timeout makes exactly one attempt.
- Disconnect listeners and session-token cancellation callbacks no longer run while the connection lock is
  held, so a callback can call back into the client. A reconnect attempt waits for the lost session's teardown
  to finish, and a session is reported authenticated only while its transport is still the current one.
- Removes all analyzer suppressions from shipped code.
- Stream, Schedule, Lease, and Notice now count malformed NOTIFY frames on `fitz.notification.dropped`
  instead of dropping them silently.
- Internal: one subscription table serves all six notification domains, one response-envelope reader
  serves every domain, session-bound handles share one disconnect latch, and connection telemetry and
  listener registries move out of `FitzConnection`. RPC splits into a caller, a worker host, and a wire
  codec; managed lease execution moves into its own scope type.
- A duplicate inbound RPC correlation id is ignored instead of throwing inside notification dispatch.
- Internal: locks are `System.Threading.Lock` and one-shot state such as "disposed" is a `bool` updated
  with `Interlocked`, instead of `object` monitors and `int` flags.
- `RpcRequest` takes an optional `TimeProvider` that counts down `RemainingTime`, and every subscription
  handle (`SubscriptionHandle`, and the KV, Queue, Stream, Schedule, Lease, and Notice subscriptions) takes one
  that bounds its five-second unsubscribe on disposal. The system clock remains the default.
- Internal: the connection, multiplexer, domain clients, and their sessions keep time through one injected
  `TimeProvider`, so retry and reconnect backoff, request and handler timeouts, lease renewal and inventory
  timing, RPC budgets and the cancellation window, and session cleanup budgets are tested on a manual clock
  without real delays.

## 4.1.2 (unreleased)

- Decodes Queue availability notifications using the broker's three fixed-width counters; `Payload` contains the 24 counter bytes in wire order.
- Buffers early notifications while the first subscription installs its routing state across KV, Queue, Stream, Notice, Schedule, and Lease.
- Faults subscription handles with `SubscriptionBackpressureException` and resets the connection when the shared notification queue overflows. Applications must create new subscriptions after that terminal delivery failure.
- Prevents notifications queued by an old transport session from being dispatched after reconnect.
- Isolates activation overflow by subscription ID, rejects subscription publication after disposal, and releases enumeration ownership even when an enumerator is disposed before its first read.
- Aborts interrupted TCP frame writes, isolates throwing cancellation callbacks during teardown, and reclaims canceled admission waiters.
- Bounds canceled-request correlation history to 1,024 identifier-only tombstones; exceeding that limit resets the session instead of retaining unbounded request objects or evicting late-response identities.
- Schedules overlapping RPC workers against available local capacity with bounded, cancellable waits and elapsed-budget accounting. Calls observe the lifetime of their actual sending session.
- Binds new transaction, stream-session, lease, and reserved-item handles to the session that returned them. Uncertain lease renewal closes the low-level handle.

## 4.1.1 (unreleased)

- Enables .NET 11 runtime-async compilation across projects.

## 4.1.0 (unreleased)

- Targets .NET 11 and adopts `Fitz.slnx`.
- Updates NuGet dependencies and applies Cntryl conventions across all projects.
- Centralizes project settings and streamlines documentation.
- Requires Fitz 0.4.0 / Wire 3, including negotiated Queue TTL and NACK support.

See [Wire 3 migration](docs/wire3-migration.md) for broker compatibility and Queue behavior.
Earlier release notes are available in [Git history](https://github.com/cntryl/fitz-dotnet/commits/main/CHANGELOG.md).
