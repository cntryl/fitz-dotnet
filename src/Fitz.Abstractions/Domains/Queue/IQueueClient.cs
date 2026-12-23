namespace Cntryl.Fitz;

/// <summary>
/// Enqueues work and reserves it for processing.
/// </summary>
public interface IQueueClient
{
    /// <summary>
    /// Appends a message to a queue.
    /// </summary>
    /// <param name="route">Concrete <c>queue://</c> route to enqueue on.</param>
    /// <param name="body">Opaque message payload.</param>
    /// <param name="delay">
    /// Delivery delay. Accepted only in whole seconds; a value that is not a whole number of
    /// seconds is rejected rather than silently rounded.
    /// </param>
    /// <param name="ct">Cancellation token for the enqueue.</param>
    /// <returns>The broker-assigned message identifier.</returns>
    Task<ulong> EnqueueAsync(
        string route,
        ReadOnlyMemory<byte> body,
        TimeSpan? delay = null,
        CancellationToken ct = default
    );

    /// <summary>
    /// Appends a message to a queue with publication controls such as a message lifetime.
    /// </summary>
    /// <param name="route">Concrete <c>queue://</c> route to enqueue on.</param>
    /// <param name="body">Opaque message payload.</param>
    /// <param name="options">Delivery delay and time-to-live.</param>
    /// <param name="ct">Cancellation token for the enqueue.</param>
    /// <returns>The broker-assigned message identifier.</returns>
    /// <exception cref="NotSupportedException">
    /// A time-to-live was requested but the connected broker did not negotiate queue TTL support.
    /// A call made while the client connects or reconnects waits for the session first.
    /// </exception>
    Task<ulong> EnqueueAsync(
        string route,
        ReadOnlyMemory<byte> body,
        QueueEnqueueOptions options,
        CancellationToken ct = default
    );

    /// <summary>
    /// Reserves messages for processing, leasing them for a visibility window.
    /// </summary>
    /// <param name="route">
    /// An exact route or whole-segment pattern capable of matching three segments.
    /// </param>
    /// <param name="lease">Visibility timeout for each reserved message. Must be a whole number of seconds.</param>
    /// <param name="batchSize">Maximum messages to reserve.</param>
    /// <param name="wait">
    /// How long to wait for a message when the queue is empty, using the broker-native
    /// RESERVE wait field. A broker that rejects the field fails the request; the client
    /// does not fall back to polling.
    /// </param>
    /// <param name="ct">Cancellation token for the reserve.</param>
    /// <returns>
    /// The reserved messages, each carrying its concrete matched route. Dispose any item you
    /// do not complete. If any item carries an invalid route the whole response fails;
    /// partial reservations are never returned.
    /// </returns>
    /// <remarks>
    /// Cancellation and the request timeout end only your wait: the broker cannot take back a
    /// RESERVE it has received. The client returns messages that arrive afterwards with NACK, so
    /// another consumer can reserve them at once. Each returned message has still used one delivery
    /// attempt. A broker without NACK (capability 2) keeps them hidden until their lease expires.
    /// </remarks>
    Task<IQueueReservedItem[]> ReserveAsync(
        string route,
        TimeSpan lease,
        int batchSize = 1,
        TimeSpan? wait = null,
        CancellationToken ct = default
    );

    /// <summary>
    /// Subscribes to availability changes for queues matching a pattern.
    /// </summary>
    /// <param name="pattern">
    /// An exact route or whole-segment pattern capable of matching three segments.
    /// Wildcard patterns consume the broker's per-domain quota.
    /// </param>
    /// <param name="ct">Cancellation token for the subscribe request.</param>
    /// <returns>
    /// A handle yielding availability events with ready, delayed, and inflight counts.
    /// </returns>
    Task<QueueSubscription> SubscribeAsync(
        string pattern,
        CancellationToken ct = default
    );
}

/// <summary>
/// Represents a reserved message from the queue lease operation.
/// </summary>
/// <remarks>
/// Complete the item or dispose it asynchronously. Disposal releases local lifecycle resources;
/// call NackAsync explicitly to relinquish a live reservation.
/// </remarks>
public interface IQueueReservedItem : IAsyncDisposable
{
    /// <summary>Relinquishes this reservation, optionally delaying the next visibility.</summary>
    /// <param name="visibilityDelay">Nonnegative delay in whole seconds; zero makes it ready immediately.</param>
    /// <param name="ct">Cancellation token.</param>
    /// <returns>A task completing after the broker acknowledges NACK.</returns>
    Task NackAsync(TimeSpan visibilityDelay = default, CancellationToken ct = default);
    /// <summary>The concrete route this message was reserved from, never the request pattern.</summary>
    string Route { get; }

    /// <summary>The opaque message payload.</summary>
    ReadOnlyMemory<byte> Body { get; }

    /// <summary>
    /// Extends this message's visibility timeout.
    /// </summary>
    /// <param name="lease">Additional time to hold the reservation. Must be a whole number of seconds.</param>
    /// <param name="ct">Cancellation token for the extend request.</param>
    /// <returns>A task that completes once the broker accepts the extension.</returns>
    Task ExtendAsync(TimeSpan lease, CancellationToken ct = default);

    /// <summary>
    /// Acknowledges the message, removing it from the queue permanently.
    /// </summary>
    /// <param name="ct">Cancellation token for the complete request.</param>
    /// <returns>A task that completes once the broker accepts the completion.</returns>
    Task CompleteAsync(CancellationToken ct = default);

    /// <summary>
    /// Acknowledges the message using an explicit completion token.
    /// </summary>
    /// <param name="token">Completion token issued with the reservation.</param>
    /// <param name="ct">Cancellation token for the complete request.</param>
    /// <returns>A task that completes once the broker accepts the completion.</returns>
    Task CompleteWithTokenAsync(ulong token, CancellationToken ct = default);
}
