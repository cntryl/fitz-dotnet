# Changelog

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
