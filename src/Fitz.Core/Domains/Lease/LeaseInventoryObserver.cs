using System.Threading.Channels;
using Cntryl.Fitz.Runtime;

namespace Cntryl.Fitz.Domains.Lease;

/// <summary>
/// Race-safe Lease inventory observer. See <see cref="ILeaseInventoryObserver"/> for the
/// guarantees this provides.
/// </summary>
sealed class LeaseInventoryObserver : ILeaseInventoryObserver
{
    const int MaxImmediateConvergencePasses = 3;

    // The most the broker returns per page. Its own default of 100 would cost more round trips.
    const int ListPageSize = 500;

    // The longest delay a timer accepts, about 49.7 days.
    static readonly TimeSpan MaxReconciliationDelay = TimeSpan.FromMilliseconds(uint.MaxValue - 1);

    readonly LeaseClient _client;
    readonly string _pattern;
    readonly LeaseObserveOptions _options;
    readonly TimeProvider _time;
    readonly Lock _gate = new();
    readonly SemaphoreSlim _refreshGate = new(1, 1);
    readonly Channel<LeaseInventoryUpdate> _updates;
    readonly CancellationTokenSource _lifetimeCts = new();

    // Captured once: the source is cancelled before it is disposed, so this token stays
    // usable (and cancelled) by callbacks that race teardown.
    readonly CancellationToken _lifetime;

    IDisposable? _reconnectRegistration;
    IDisposable? _disconnectRegistration;
    LeaseSubscription? _subscription;
    CancellationTokenSource? _consumerLoopCts;
    Task? _consumerLoopTask;
    Task? _reconciliationLoopTask;
    volatile IReadOnlyDictionary<string, LeaseListItem> _view =
        new Dictionary<string, LeaseListItem>(StringComparer.Ordinal);
    volatile bool _isReady;
    bool _disposed;

    // The fields below are guarded by _gate.

    // Routes with a notification that no completed LIST covers yet.
    readonly HashSet<string> _pendingRoutes = [with(StringComparer.Ordinal)];

    // Whether the view must be built again before it can be trusted.
    bool _rebuild = true;
    bool _replaceSubscription;

    // Advances whenever the view stops being trustworthy, so a LIST that started earlier is discarded.
    long _generation;

    // Refreshes in a row that failed or left routes pending. It paces the next one.
    int _refreshAttempt;
    Task? _refreshTask;
    bool _started;

    internal LeaseInventoryObserver(LeaseClient client, string pattern, LeaseObserveOptions options, TimeProvider time)
    {
        _client = client;
        _pattern = pattern;
        _options = options;
        _time = time;
        _lifetime = _lifetimeCts.Token;
        _updates = Channel.CreateBounded<LeaseInventoryUpdate>(new BoundedChannelOptions(
            Math.Max(1, options.UpdateBufferCapacity))
        {
            FullMode = BoundedChannelFullMode.DropOldest,
            SingleReader = false,
            SingleWriter = false,
        });
    }

    public IReadOnlyDictionary<string, LeaseListItem> View => _view;

    public bool IsReady => _isReady;

    public IAsyncEnumerable<LeaseInventoryUpdate> Updates => _updates.Reader.ReadAllAsync();

    // Callers hold _gate.
    bool HasWork => !Volatile.Read(ref _disposed) && !_lifetime.IsCancellationRequested &&
        (_rebuild || (_isReady && _pendingRoutes.Count > 0));

    internal async Task StartAsync(CancellationToken ct)
    {
        _disconnectRegistration = _client.RegisterDisconnectListener(HandleDisconnect);
        _reconnectRegistration = _client.RegisterReconnectListener(HandleReconnect);

        try
        {
            await RefreshAsync(ct).ConfigureAwait(false);
            lock (_gate)
            {
                _started = true;
                StartRefreshLoop();
            }
            _reconciliationLoopTask = Task.Run(() => ReconciliationLoopAsync(_lifetime), CancellationToken.None);
        }
        catch
        {
            await DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    // Nothing can be listed until a session is back, and the reconnect asks for the rebuild.
    void HandleDisconnect() => Invalidate(rebuild: false);

    // Runs before the new session is committed, and no domain can send a request until it is. So
    // this only marks the view out of date. The LIST that repairs it runs in the background and
    // waits for the committed session like any other request.
    void HandleReconnect() => Invalidate(rebuild: true);

    void Invalidate(bool rebuild, bool replaceSubscription = false)
    {
        lock (_gate)
        {
            _isReady = false;

            // Until the first refresh ends, a caller is waiting for the view it builds.
            _rebuild = rebuild || !_started;
            _replaceSubscription |= replaceSubscription;
            _generation++;
            _refreshAttempt = 0;
            StartRefreshLoop();
        }
    }

    // Callers hold _gate. A running loop picks up new work itself.
    void StartRefreshLoop()
    {
        if (_started && _refreshTask is null && HasWork)
            _refreshTask = RunDetached(RefreshLoopAsync);
    }

    // A reconnect listener runs in a context that lets its requests bypass the wait for a committed
    // session. Work that outlives the listener must not inherit that.
    static Task RunDetached(Func<Task> work)
    {
        if (ExecutionContext.IsFlowSuppressed())
            return Task.Run(work, CancellationToken.None);

        using var flow = ExecutionContext.SuppressFlow();
        return Task.Run(work, CancellationToken.None);
    }

    // Refreshes until no work is left. Pausing after a failure, or after changes outpaced a whole
    // refresh, keeps a busy inventory from being listed without a break.
    async Task RefreshLoopAsync()
    {
        while (true)
        {
            int attempt;
            long generation;
            lock (_gate)
            {
                if (!HasWork)
                {
                    _refreshTask = null;
                    return;
                }

                attempt = _refreshAttempt;
                generation = _generation;
            }

            try
            {
                if (attempt > 0)
                    await Task.Delay(NextRefreshDelay(attempt), _time, _lifetime).ConfigureAwait(false);

                await RefreshAsync(_lifetime).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (_lifetime.IsCancellationRequested)
            {
                return;
            }
            catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
            {
                lock (_gate)
                {
                    // A failure from before a reconnect says nothing about the new session.
                    if (_generation == generation)
                    {
                        _refreshAttempt++;

                        // The wire subscription may still be healthy, but a request that failed
                        // while the view was being rebuilt leaves that in doubt. Replacing it
                        // settles the question.
                        _replaceSubscription |= _rebuild;
                    }
                }
            }
        }
    }

    /// <summary>Lists the inventory and installs it, unless the view needs no refresh.</summary>
    /// <param name="ct">Cancellation token for the refresh.</param>
    /// <returns>A task that completes once the refresh was installed, or was superseded.</returns>
    async Task RefreshAsync(CancellationToken ct)
    {
        await _refreshGate.WaitAsync(ct).ConfigureAwait(false);

        try
        {
            bool subscribe;
            lock (_gate)
            {
                if (!HasWork)
                    return;

                subscribe = _rebuild && (_replaceSubscription || _subscription is null);
            }

            // After a reconnect the wire subscription has already been restored, into the same
            // registration and buffer. Replacing it as well would only add round trips.
            if (subscribe)
                await SubscribeAsync(ct).ConfigureAwait(false);

            await RelistAsync(ct).ConfigureAwait(false);
        }
        finally
        {
            _refreshGate.Release();
        }
    }

    // Callers hold _refreshGate.
    async Task SubscribeAsync(CancellationToken ct)
    {
        await StopConsumerLoopAsync().ConfigureAwait(false);

        if (_subscription is not null)
        {
            await _subscription.DisposeAsync().ConfigureAwait(false);
            _subscription = null;
        }

        // Wait for the acknowledgement before any LIST, so that no change can fall between the two.
        var subscription = await _client.SubscribeObserverAsync(_pattern, RecordNotification, ct).ConfigureAwait(false);
        _subscription = subscription;
        lock (_gate)
            _replaceSubscription = false;

        var consumerLoopCts = CancellationTokenSource.CreateLinkedTokenSource(_lifetime);
        _consumerLoopCts = consumerLoopCts;
        _consumerLoopTask = Task.Run(() => ConsumeNotificationsAsync(subscription, consumerLoopCts.Token), CancellationToken.None);
    }

    // Callers hold _refreshGate. A notification that crosses a pass is not covered by its result, so
    // another pass follows before anything is exposed. After a bounded number of passes the latest
    // complete snapshot is installed anyway, and the routes still pending cause another refresh.
    async Task RelistAsync(CancellationToken ct)
    {
        var affectedRoutes = new HashSet<string>(StringComparer.Ordinal);
        bool rebuilding;
        long generation;
        lock (_gate)
        {
            // The new subscription can already have failed, and then a LIST would hide that.
            if (!HasWork || _replaceSubscription)
                return;

            rebuilding = _rebuild;
            generation = _generation;
        }

        for (var pass = 1; ; pass++)
        {
            lock (_gate)
            {
                affectedRoutes.UnionWith(_pendingRoutes);
                _pendingRoutes.Clear();
            }

            Dictionary<string, LeaseListItem> refreshed;

            try
            {
                refreshed = await ListAllAsync(ct).ConfigureAwait(false);
            }
            catch
            {
                lock (_gate)
                    _pendingRoutes.UnionWith(affectedRoutes);

                throw;
            }

            lock (_gate)
            {
                // The view was invalidated or the observer disposed while LIST was in flight. This
                // result may predate that, so leave the view to the refresh that follows.
                if (Volatile.Read(ref _disposed) || _generation != generation)
                    return;

                if (_pendingRoutes.Count > 0 && pass < MaxImmediateConvergencePasses)
                    continue;

                _view = refreshed;
                _isReady = true;
                _rebuild = false;
                _refreshAttempt = _pendingRoutes.Count == 0 ? 0 : _refreshAttempt + 1;
            }

            if (!rebuilding)
                Publish(affectedRoutes, refreshed);

            return;
        }
    }

    // The buffer drops its oldest entry when full, so writing never waits.
    void Publish(HashSet<string> routes, Dictionary<string, LeaseListItem> view)
    {
        foreach (var route in routes)
            _updates.Writer.TryWrite(new LeaseInventoryUpdate(route, view.GetValueOrDefault(route)));
    }

    // Runs on the receive path, ahead of delivery, so a LIST in progress already knows about the
    // change when its result arrives.
    void RecordNotification(LeaseChangeEvent change)
    {
        lock (_gate)
            _pendingRoutes.Add(change.Route);
    }

    async Task ConsumeNotificationsAsync(LeaseSubscription subscription, CancellationToken ct)
    {
        try
        {
            await foreach (var _ in subscription.WithCancellation(ct))
            {
                lock (_gate)
                    StartRefreshLoop();
            }
        }
        catch (OperationCanceledException)
        {
            // Expected on dispose, and when the subscription is replaced.
            return;
        }
        catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
        {
            // Handler overflow/backpressure removes or invalidates the wire
            // registration. Periodic LIST-only reconciliation cannot repair
            // that gap, so immediately replace the subscription and rebuild
            // the view.
            Invalidate(rebuild: true, replaceSubscription: true);
            return;
        }

        await StopAfterSubscriptionCompletionAsync().ConfigureAwait(false);
    }

    async Task StopAfterSubscriptionCompletionAsync()
    {
        Interlocked.Exchange(ref _reconnectRegistration, null)?.Dispose();
        Interlocked.Exchange(ref _disconnectRegistration, null)?.Dispose();
        Invalidate(rebuild: false);

        try
        {
            await _lifetimeCts.CancelAsync().ConfigureAwait(false);
        }
        catch (ObjectDisposedException)
        {
            // DisposeAsync won the race.
        }

        _updates.Writer.TryComplete();
    }

    static TimeSpan NextRefreshDelay(int attempt)
    {
        const double baseMilliseconds = 50;
        const double maximumMilliseconds = 2_000;
        const int maximumDoublings = 6;
        const double jitterRatio = 0.2;
        var exponent = Math.Min(Math.Max(attempt - 1, 0), maximumDoublings);
        var capped = TimeSpan.FromMilliseconds(Math.Min(maximumMilliseconds, baseMilliseconds * Math.Pow(2, exponent)));
        var jittered = Jitter.Apply(capped, jitterRatio);
        return jittered < TimeSpan.FromMilliseconds(baseMilliseconds) ? TimeSpan.FromMilliseconds(baseMilliseconds) : jittered;
    }

    async Task ReconciliationLoopAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            var delay = NextReconciliationDelay(_options);

            try
            {
                await Task.Delay(delay, _time, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                return;
            }


            if (ct.IsCancellationRequested)
            {
                return;
            }

            try
            {
                await ReconcileAsync(ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                return;
            }
            catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
            {
                // Best effort: try again on the next interval.
            }
        }
    }

    async Task ReconcileAsync(CancellationToken ct)
    {
        await _refreshGate.WaitAsync(ct).ConfigureAwait(false);

        try
        {
            long generation;
            lock (_gate)
            {
                // A view that is not ready gets a complete LIST of its own once there is a session.
                if (!_isReady)
                    return;

                generation = _generation;
            }

            var relisted = await ListAllAsync(ct, traced: false).ConfigureAwait(false);
            lock (_gate)
            {
                if (_generation == generation && _pendingRoutes.Count == 0)
                    _view = relisted;
            }
        }
        finally
        {
            _refreshGate.Release();
        }
    }

    static TimeSpan NextReconciliationDelay(LeaseObserveOptions options)
    {
        var delay = Jitter.Apply(options.ReconciliationInterval, options.ReconciliationJitterRatio);
        return delay < MaxReconciliationDelay ? delay : MaxReconciliationDelay;
    }

    async Task<Dictionary<string, LeaseListItem>> ListAllAsync(CancellationToken ct, bool traced = true)
    {
        const int maxPages = 10_000;
        using var listDeadline = new CancellationTokenSource(_options.ListTimeout, _time);
        using var listScope = CancellationTokenSource.CreateLinkedTokenSource(ct, listDeadline.Token);
        var listToken = listScope.Token;
        var result = new Dictionary<string, LeaseListItem>(StringComparer.Ordinal);
        LeaseListCursor? cursor = null;
        var pageCount = 0;

        try
        {
            do
            {
                if (++pageCount > maxPages)
                {
                    throw new LeaseException($"LIST exceeded the {maxPages}-page safety limit", "LIST_PAGE_LIMIT_EXCEEDED");
                }

                // Periodic reconciliation is a poll, which gets no span of its own.
                LeaseListResult page;

                if (traced)
                {
                    page = await _client.ListAsync(_pattern, cursor, ListPageSize, listToken).ConfigureAwait(false);
                }
                else
                {
                    page = await _client.ListCoreAsync(_pattern, cursor, ListPageSize, listToken).ConfigureAwait(false);
                }


                foreach (var item in page.Items)
                {
                    result[item.Route] = item;
                }


                if (page.NextCursor is not null && page.NextCursor == cursor)
                {
                    throw new LeaseException("LIST returned a non-progressing continuation cursor", "LIST_NON_PROGRESSING_CURSOR");
                }

                cursor = page.NextCursor;
            } while (cursor is not null);
        }
        catch (OperationCanceledException error) when (!ct.IsCancellationRequested && listDeadline.IsCancellationRequested)
        {
            throw new LeaseException("Inventory LIST pass timed out", "LIST_TIMEOUT", error);
        }


        return result;
    }

    async Task StopConsumerLoopAsync()
    {
        var cts = _consumerLoopCts;
        var task = _consumerLoopTask;
        _consumerLoopCts = null;
        _consumerLoopTask = null;

        if (cts is null)
        {
            return;
        }

        await cts.CancelAsync().ConfigureAwait(false);

        try
        {
            if (task is not null)
            {
                await task.ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
            // Expected.
        }
        finally
        {
            cts.Dispose();
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, true))
        {
            return;
        }

        _reconnectRegistration?.Dispose();
        _disconnectRegistration?.Dispose();
        await _lifetimeCts.CancelAsync().ConfigureAwait(false);

        if (_reconciliationLoopTask is not null)
        {
            try
            {
                await _reconciliationLoopTask.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // Expected.
            }
        }

        Task? refreshTask;
        lock (_gate)
        {
            refreshTask = _refreshTask;
        }

        if (refreshTask is not null)
        {
            try
            {
                await refreshTask.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // Expected after lifetime cancellation.
            }
        }

        // _disposed is already set above, so no new refresh can start past this point. Acquiring
        // the gate here therefore just waits out one that is already in flight - once acquired, it
        // is safe to tear down (and, at the very end, dispose) the shared state without racing it.

        await _refreshGate.WaitAsync().ConfigureAwait(false);

        try
        {
            await StopConsumerLoopAsync().ConfigureAwait(false);

            if (_subscription is not null)
            {
                await _subscription.DisposeAsync().ConfigureAwait(false);
                _subscription = null;
            }
        }
        finally
        {
            _refreshGate.Release();
        }


        _updates.Writer.TryComplete();
        _lifetimeCts.Dispose();
        _refreshGate.Dispose();
    }
}
