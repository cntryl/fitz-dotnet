namespace Cntryl.Fitz;

/// <summary>
/// Controls bounded asynchronous callback execution.
/// </summary>
/// <param name="MaxConcurrency">
/// Maximum callbacks running at once per domain dispatcher. Must be positive when set.
/// <see langword="null"/> means the processor count, except that RPC handlers are then limited
/// only by each worker's own <c>RpcWorkerOptions.MaxConcurrency</c>. A value set here is shared by
/// every RPC worker on the client, so a handler that calls another worker on the same client can
/// wait for a slot it holds itself.
/// </param>
/// <param name="Timeout">
/// Deadline for a single callback. <see langword="null"/> means callbacks have no deadline;
/// configure a finite value only when callback cancellation is an explicit application policy.
/// </param>
/// <param name="QueueCapacity">
/// Depth of the callback delivery queue. Overflow ends the delivery that needed it, such as a
/// stream read that follows new records, with <c>AsyncHandlerOverflowException</c>.
/// </param>
/// <param name="SubscriptionBufferCapacity">
/// Notification buffer depth per subscription, and response frame buffer depth per RPC call.
/// Overflow terminates that handle or call with <c>SubscriptionBackpressureException</c>
/// without affecting others.
/// </param>
/// <remarks>
/// Dispatch is bounded per domain rather than client-wide: each lazily created domain
/// dispatcher gets its own concurrency and queue capacity.
/// </remarks>
public sealed record AsyncHandlerOptions(
    int? MaxConcurrency = null,
    TimeSpan? Timeout = null,
    int QueueCapacity = 1024,
    int SubscriptionBufferCapacity = 256
);
