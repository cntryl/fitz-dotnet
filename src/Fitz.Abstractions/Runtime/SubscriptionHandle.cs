using Cntryl.Fitz.Abstractions;

namespace Cntryl.Fitz;

/// <summary>
/// Base class for subscription handles: owns the pattern, the completion signal, and
/// exactly-once unsubscribe.
/// </summary>
/// <remarks>
/// Disposal unsubscribes on a bounded best-effort basis and never replaces an exception
/// already leaving an <c>await using</c> scope. Unsubscribing twice is safe.
/// </remarks>
public abstract class SubscriptionHandle : IAsyncDisposable
{
    static readonly TimeSpan CleanupBudget = TimeSpan.FromSeconds(5);

    readonly Func<CancellationToken, ValueTask> _unsubscribe;
    readonly TaskCompletionSource? _ownedCompletion;
    readonly SemaphoreSlim _unsubscribeGate = new(1, 1);
    readonly CancellationTokenSource _closing = new();
    readonly CancellationToken _closingToken;
    readonly TimeProvider _time;
    Action? _discardBufferedNotifications;
    bool _unsubscribed;
    bool _disposed;

    /// <summary>
    /// Initializes the handle.
    /// </summary>
    /// <param name="pattern">Route or pattern this subscription was registered with.</param>
    /// <param name="unsubscribe">
    /// Callback that withdraws the registration from the broker. If it fails during disposal it
    /// is called once more with an already canceled token, to end the registration locally.
    /// </param>
    /// <param name="completion">
    /// Externally owned completion signal, or <see langword="null"/> to have the handle own one.
    /// </param>
    /// <param name="timeProvider">The clock that bounds cleanup on disposal; the system clock by default.</param>
    protected SubscriptionHandle(
        string pattern,
        Func<CancellationToken, ValueTask> unsubscribe,
        Task? completion = null,
        TimeProvider? timeProvider = null
    )
    {
        Pattern = pattern;
        _time = timeProvider ?? TimeProvider.System;
        _unsubscribe = unsubscribe;
        _closingToken = _closing.Token;

        if (completion is null)
        {
            _ownedCompletion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            Completion = _ownedCompletion.Task;
        }
        else
        {
            Completion = completion;
        }
    }

    internal void SetBufferedNotificationCleanup(Action discard) => _discardBufferedNotifications = discard;

    /// <summary>The route or pattern this subscription was registered with.</summary>
    public string Pattern { get; }

    /// <summary>
    /// Completes after normal unsubscribe or when the client closes, and faults if local
    /// notification delivery terminates, such as when this handle's buffer overflows.
    /// </summary>
    public Task Completion { get; }

    /// <summary>
    /// Withdraws the registration from the broker. Safe to call more than once.
    /// </summary>
    /// <param name="ct">Cancellation token bounding the unsubscribe request.</param>
    /// <returns>A task that completes once the broker accepts the unsubscribe.</returns>
    /// <remarks>
    /// An unsubscribe the broker rejects remains retryable. Once the handle is disposed this
    /// returns without contacting the broker, because disposal already unsubscribed.
    /// </remarks>
    public async ValueTask UnsubscribeAsync(CancellationToken ct = default)
    {
        if (Volatile.Read(ref _unsubscribed))
            return;

        if (!await _unsubscribeGate.TryEnterAsync(_closingToken, ct).ConfigureAwait(false))
            return;

        try
        {
            await UnsubscribeOnceAsync(ct).ConfigureAwait(false);
        }
        finally
        {
            _unsubscribeGate.Release();
        }
    }

    /// <summary>
    /// Unsubscribes on a best-effort basis, bounded to five seconds, and swallows failures.
    /// </summary>
    /// <returns>A task that completes once cleanup finishes.</returns>
    /// <remarks>
    /// Waits for an in-progress <see cref="UnsubscribeAsync"/> to finish first. Calls that are
    /// still queued, or that start afterwards, return without contacting the broker. The
    /// registration always ends locally, so a reconnect never restores a disposed handle.
    /// </remarks>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, true))
            return;

        GC.SuppressFinalize(this);
        await _closing.CancelAsync().ConfigureAwait(false);
        await _unsubscribeGate.DrainAndDisposeAsync().ConfigureAwait(false);
        _closing.Dispose();

        try
        {
            using var cleanupDeadline = new CancellationTokenSource(CleanupBudget, _time);
            await UnsubscribeOnceAsync(cleanupDeadline.Token).ConfigureAwait(false);
        }
        catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
        {
            // Best-effort cleanup must not replace an exception leaving an await-using scope.
            await AbandonAsync().ConfigureAwait(false);
        }
        finally
        {
            Interlocked.Exchange(ref _discardBufferedNotifications, null)?.Invoke();
        }
    }

    // Nobody can retry after disposal, so the owner must end the registration without the broker.
    async ValueTask AbandonAsync()
    {
        try
        {
            await _unsubscribe(new CancellationToken(canceled: true)).ConfigureAwait(false);
        }
        catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
        {
        }

        _ownedCompletion?.TrySetResult();
    }

    // Callers hold the gate, or have drained it during disposal.
    async ValueTask UnsubscribeOnceAsync(CancellationToken ct)
    {
        if (Volatile.Read(ref _unsubscribed))
            return;

        await _unsubscribe(ct).ConfigureAwait(false);
        Volatile.Write(ref _unsubscribed, true);
        _ownedCompletion?.TrySetResult();
    }
}

/// <summary>
/// A subscription handle that yields notifications by <c>await foreach</c>.
/// </summary>
/// <typeparam name="T">Notification type delivered by this subscription.</typeparam>
/// <remarks>
/// Each handle has its own bounded buffer. A consumer too slow to keep up terminates with
/// <see cref="SubscriptionBackpressureException"/> without affecting sibling handles.
/// Only one enumeration at a time is permitted.
/// </remarks>
public abstract class SubscriptionHandle<T> : SubscriptionHandle, IAsyncEnumerable<T>
{
    readonly IAsyncEnumerable<T> _notifications;
    bool _enumerating;

    /// <summary>
    /// Initializes the handle.
    /// </summary>
    /// <param name="pattern">Route or pattern this subscription was registered with.</param>
    /// <param name="notifications">Bounded source of notifications for this subscription.</param>
    /// <param name="unsubscribe">
    /// Callback that withdraws the registration from the broker. If it fails during disposal it
    /// is called once more with an already canceled token, to end the registration locally.
    /// </param>
    /// <param name="completion">
    /// Externally owned completion signal, or <see langword="null"/> to have the handle own one.
    /// </param>
    /// <param name="timeProvider">The clock that bounds cleanup on disposal; the system clock by default.</param>
    protected SubscriptionHandle(
        string pattern,
        IAsyncEnumerable<T> notifications,
        Func<CancellationToken, ValueTask> unsubscribe,
        Task? completion = null,
        TimeProvider? timeProvider = null
    )
        : base(pattern, unsubscribe, completion, timeProvider)
    {
        _notifications = notifications;
    }

    /// <summary>
    /// Begins enumerating notifications.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token that stops enumeration.</param>
    /// <returns>An enumerator over this subscription's notifications.</returns>
    /// <exception cref="InvalidOperationException">The handle is already being enumerated.</exception>
    public IAsyncEnumerator<T> GetAsyncEnumerator(CancellationToken cancellationToken = default)
    {
        if (Interlocked.CompareExchange(ref _enumerating, true, false))
        {
            throw new InvalidOperationException("Concurrent enumeration of a subscription is not supported.");
        }

        var transferred = false;

        try
        {
            var enumerator = new SubscriptionEnumerator(this, _notifications.GetAsyncEnumerator(cancellationToken));
            transferred = true;
            return enumerator;
        }
        finally
        {
            if (!transferred)
                Volatile.Write(ref _enumerating, false);
        }
    }

    sealed class SubscriptionEnumerator(SubscriptionHandle<T> owner, IAsyncEnumerator<T> inner) : IAsyncEnumerator<T>
    {
        bool _disposed;
        bool _released;

        public T Current => inner.Current;

        public async ValueTask<bool> MoveNextAsync()
        {
            if (Volatile.Read(ref _disposed))
                return false;

            var hasNext = false;

            try
            {
                hasNext = await inner.MoveNextAsync().ConfigureAwait(false);
                return hasNext;
            }
            finally
            {
                if (!hasNext)
                    ReleaseGuard();
            }
        }

        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, true))
                return;

            try
            {
                await inner.DisposeAsync().ConfigureAwait(false);
            }
            finally
            {
                ReleaseGuard();
            }
        }

        void ReleaseGuard()
        {
            if (!Interlocked.Exchange(ref _released, true))
                Volatile.Write(ref owner._enumerating, false);
        }
    }

    /// <summary>
    /// A notification source that completes immediately, for handles with nothing to deliver.
    /// </summary>
    /// <returns>An empty asynchronous sequence.</returns>
    protected static async IAsyncEnumerable<T> EmptyNotifications()
    {
        await Task.CompletedTask.ConfigureAwait(false);
        yield break;
    }
}

/// <summary>
/// Thrown into an enumeration when a subscription's bounded buffer overflows because the
/// consumer could not keep up. Terminates only that handle.
/// </summary>
/// <remarks>
/// Raise <c>AsyncHandlerOptions.SubscriptionBufferCapacity</c> or consume faster. The
/// default capacity is 256 notifications.
/// </remarks>
public sealed class SubscriptionBackpressureException : FitzException
{
    /// <summary>Initializes the exception with a default message.</summary>
    public SubscriptionBackpressureException()
    {
    }

    /// <summary>Initializes the exception with a message.</summary>
    /// <param name="message">Description of the overflow.</param>
    public SubscriptionBackpressureException(string message)
        : base(message)
    {
    }

    /// <summary>Initializes the exception with a message and underlying cause.</summary>
    /// <param name="message">Description of the overflow.</param>
    /// <param name="innerException">The underlying cause.</param>
    public SubscriptionBackpressureException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
}

/// <summary>
/// Ends a delivery that runs on the callback queue, such as a stream read that follows new
/// records, when that queue overflows.
/// </summary>
/// <remarks>
/// Distinct from <see cref="SubscriptionBackpressureException"/>, which is per-handle.
/// This one indicates the domain's callback queue, sized by
/// <c>AsyncHandlerOptions.QueueCapacity</c>, could not absorb delivery. A subscription handle
/// has its own buffer and does not use that queue.
/// </remarks>
public sealed class AsyncHandlerOverflowException : FitzException
{
    /// <summary>Stable error code identifying async-handler overflow.</summary>
    public const string ErrorCode = "ASYNC_HANDLER_OVERFLOW";

    /// <summary>Initializes the exception with a default message.</summary>
    public AsyncHandlerOverflowException()
        : this("The async handler queue overflowed.")
    {
    }

    /// <summary>Initializes the exception with a message.</summary>
    /// <param name="message">Description of the overflow.</param>
    public AsyncHandlerOverflowException(string message)
        : base(message)
    {
        Domain = "unknown";
        Subscription = "unknown";
    }

    /// <summary>Initializes the exception with a message and underlying cause.</summary>
    /// <param name="message">Description of the overflow.</param>
    /// <param name="innerException">The underlying cause.</param>
    public AsyncHandlerOverflowException(string message, Exception innerException)
        : base(message, innerException)
    {
        Domain = "unknown";
        Subscription = "unknown";
    }

    /// <summary>Initializes the exception for a specific domain and subscription.</summary>
    /// <param name="domain">Domain whose handler queue overflowed.</param>
    /// <param name="subscription">Route or pattern of the affected subscription.</param>
    public AsyncHandlerOverflowException(string domain, string subscription)
        : base($"The async handler queue overflowed for {domain} subscription '{subscription}'.")
    {
        Domain = domain;
        Subscription = subscription;
    }

    /// <summary>Always <see cref="ErrorCode"/>.</summary>
    public string Code { get; } = ErrorCode;

    /// <summary>Domain whose handler queue overflowed, or <c>"unknown"</c>.</summary>
    public string Domain { get; }

    /// <summary>Route or pattern of the affected subscription, or <c>"unknown"</c>.</summary>
    public string Subscription { get; }
}
