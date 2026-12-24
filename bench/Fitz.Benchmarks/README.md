# Fitz .NET Performance Benchmarks

BenchmarkDotNet microbenchmarks for the Fitz .NET client hot paths.

Every benchmark here measures Fitz code. Benchmarks that timed runtime primitives rather than
this client (an `ArrayPool` vs `new byte[]` comparison, a bare `ConcurrentDictionary` standing in
for the multiplexer) were removed — they reported healthy numbers for code the client never runs,
and those numbers were being read as multiplexer results.

## Running

Release mode is mandatory:

```bash
dotnet run --project bench/Fitz.Benchmarks.Runner/Fitz.Benchmarks.Runner.csproj -c Release -- --filter '*'
```

Run one class:

```bash
dotnet run --project bench/Fitz.Benchmarks.Runner/Fitz.Benchmarks.Runner.csproj -c Release -- \
  --filter '*EndToEndRequestBenchmarks*'
```

The defaults in this repo's committed reports were once `IterationCount=1, WarmupCount=1`, which is
not a measurement. Pass at least `--warmupCount 3 --iterationCount 10`, and prefer more for
anything reported outside a local investigation.

## Classes

### EndToEndRequestBenchmarks

The real `FitzConnection` request path over an in-memory transport: encode, request gate,
multiplexer, send, receive loop, frame decode, correlated dispatch, completion.

`RoundTripMs` adds simulated network latency; at `0` every nanosecond is client-side work.

Compare `ConcurrentRequests` with `SequentialRequests`: every Wire 3 request carries its own
correlation identifier, so N concurrent requests complete in about one round trip rather than N.

### TcpTransportBenchmarks

`TcpTransport` over a real loopback socket, against an in-process server that reads and writes in
bulk. The other benchmarks use `LoopbackTransport`, which has no send queue, copy or system call,
so they cannot show what writing and reading one frame at a time costs.

`EchoFrames` drives the transport alone; `Requests` goes through `FitzConnection`. Both report time
per frame, so `Concurrency = 1` is the latency of one round trip and must not get worse when the
transport is tuned for the higher levels.

### KvGetBenchmarks

One `GetAsync` on an open KV transaction with default client options and a real loopback TCP
socket. Compare the allocated bytes for a 64-byte value, a 100,000-byte value and the largest
value that fits in a response frame. The small case exposes per-request overhead. The two
large cases measure whether the decoder makes another value-sized copy.

### RouteMatchingBenchmarks

Dispatches an inbound RPC request to a local worker and records a span with a route template.
Each case matches the last of 1 or 64 patterns. Compare allocation as the number of patterns
grows to detect repeated splitting of routes and patterns.

### HotPathComponentBenchmarks

Per-component costs used to attribute the end-to-end totals: request encode, single-frame
decode, pooled frame lifetime, and the per-send cancellation plumbing.

### MultiplexerHotPathBenchmarks

Request enqueue, dispatch and completion against the real `Multiplexer`, including the
cancellation-then-next-dispatch path.

### DispatchScanBenchmarks

How one correlated dispatch scales with the number of requests in flight. Lookup is by
correlation identifier, so the cost should stay flat as depth grows.

### NotificationFanoutBenchmarks

What the receive loop pays to hand one notification frame to N subscribers. Cost is flat in
subscriber count: the fan-out array is cached per message type and the pump, not the receive loop,
invokes the handlers.

Do not wait on a delivery count in a benchmark here. The pump queue is bounded and written with
`TryWrite`, so a burst larger than the queue discards the overflow instead of applying
backpressure, and waiting for every notification deadlocks.

### NotificationContentionBenchmarks

Measures the cost per request and notification pair when the two compete for the multiplexer
lock. Each invocation dispatches 64 notifications of 128 or 100,000 bytes alongside 64
correlated requests. It drains the batch before starting the next one to keep the queue below
capacity.

### FrameCodecBenchmarks

TLV encode and decode across payload sizes, including the extended message-type header.

### DomainHotPathBenchmarks

Domain clients (KV, queue, lease, notice, schedule) against stub responders, covering request
serialization and response parsing per domain.

### UnobservedOperationBenchmarks

One operation sequence per domain with no activity or meter listener. Compare `Allocated` across
revisions: instrumentation must add no allocation when nothing is listening.

## Interpreting results

There is no automated performance gate. Treat latency and allocation goals as hypotheses until
repeatable runs support them; record the runtime, hardware, and BenchmarkDotNet job with any
reported result. See [performance guidance](../../docs/performance.md).

## Adding a benchmark

Measure code in `src/`. If a benchmark would pass with the client's own logic deleted, it belongs
in a runtime experiment, not here. State the target it defends in a docstring, and add it to the
class list above.
