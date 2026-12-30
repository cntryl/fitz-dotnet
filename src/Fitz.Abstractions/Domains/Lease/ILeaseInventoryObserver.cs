namespace Cntryl.Fitz;

/// <summary>
/// A race-safe, high-level view over every lease matching a patterned selector.
/// </summary>
/// <remarks>
/// Owns the bootstrap sequence required to build a consistent view (subscribe, buffer
/// notifications, LIST to completion, install, drain), reconciles with a fresh LIST after
/// each notification so every item retains its complete opaque holder metadata, backstops with a
/// periodic full relist, and rebuilds from scratch whenever the underlying connection
/// reconnects. Dispose to stop all background work and unsubscribe.
/// </remarks>
public interface ILeaseInventoryObserver : IAsyncDisposable
{
    /// <summary>
    /// The current observed view: route to its most recently known <see cref="LeaseListItem"/>.
    /// This is a live snapshot reference that is safe to read concurrently with updates. It keeps
    /// the last known inventory while <see cref="IsReady"/> is <see langword="false"/>.
    /// </summary>
    IReadOnlyDictionary<string, LeaseListItem> View { get; }

    /// <summary>
    /// <see langword="true"/> once the initial bootstrap (subscribe, list, drain) has completed
    /// and <see cref="View"/> reflects a consistent snapshot. Goes back to <see langword="false"/>
    /// as soon as the connection is lost or notifications may have been missed, and stays so until
    /// the next complete LIST has been installed.
    /// </summary>
    /// <remarks>
    /// A reconnect does not wait for that LIST, so the client can be connected while the observer is
    /// not ready yet. While the observer is ready, <see cref="View"/> can trail a change by the LIST
    /// that picks it up. A LIST that fails is repeated with a growing delay of at most a few seconds.
    /// </remarks>
    bool IsReady { get; }

    /// <summary>
    /// Steady-state changes applied to <see cref="View"/> after the initial bootstrap. Full
    /// relists (the post-bootstrap drain, periodic reconciliation, and reconnect rebootstrap) are
    /// not individually reported here. This stream is bounded and drops its oldest pending entry
    /// when full; read <see cref="View"/> for the authoritative snapshot. A relist that follows more
    /// changes than <see cref="LeaseObserveOptions.MaxPendingRouteBytes"/> can track does report its
    /// differences. The stream ends with <see cref="SubscriptionBackpressureException"/> if the
    /// client's receive buffer cannot hold even the latest change.
    /// </summary>
    IAsyncEnumerable<LeaseInventoryUpdate> Updates { get; }
}
