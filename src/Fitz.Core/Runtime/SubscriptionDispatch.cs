using System.Threading.Channels;

namespace Cntryl.Fitz.Runtime;

delegate bool AsyncHandlerDispatch(
    Func<CancellationToken, ValueTask> handler,
    Action<Exception>? onRejected
);

sealed class SubscriptionRegistration<TNotification> : IDisposable
{
    internal const int DefaultCapacity = 256;

    // How long the broker-side unsubscribe after an overflow may take before it is abandoned.
    static readonly TimeSpan OverflowCleanupBudget = TimeSpan.FromSeconds(5);

    bool _disposed;
    CancellationTokenSource? _cancellationSource;
    readonly TaskCompletionSource _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
    readonly string _domain;
    readonly string _pattern;
    readonly Func<CancellationToken, ValueTask>? _overflowCleanup;
    readonly TimeProvider _time;
    readonly bool _directReader;

    internal SubscriptionRegistration(
        Channel<TNotification> channel,
        string domain = "subscription",
        string pattern = "unknown",
        Func<CancellationToken, ValueTask>? overflowCleanup = null,
        Action<TNotification>? preDispatch = null,
        TimeProvider? timeProvider = null,
        bool directReader = false,
        BufferBudget? budget = null
    )
    {
        Channel = channel;
        Buffer = new BufferedChannel<TNotification>(channel, budget)
        {
            // Ending the registration takes the locks of its table, which the budget's caller may hold.
            OnReclaimed = error => _ = BackgroundLoop.Run(() => FailAsync(error)),
        };
        _time = timeProvider ?? TimeProvider.System;
        _domain = domain;
        _pattern = pattern;
        _overflowCleanup = overflowCleanup;
        PreDispatch = preDispatch;
        _directReader = directReader;
        _ = _completion.Task.ContinueWith(
            static task => _ = task.Exception,
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }

    internal Channel<TNotification> Channel { get; }
    internal BufferedChannel<TNotification> Buffer { get; }

    internal Action<TNotification>? PreDispatch { get; }

    internal bool IsDisposed => Volatile.Read(ref _disposed);

    internal Task Completion => _completion.Task;

    internal CancellationToken CancellationToken => GetOrCreateCancellationSource().Token;

    internal static Channel<TNotification> CreateChannel(int capacity = DefaultCapacity) =>
        System.Threading.Channels.Channel.CreateBounded<TNotification>(new BoundedChannelOptions(capacity)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = true,
            SingleWriter = false,
        });

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, true))
        {
            return;
        }

        // Completion comes first, so that nothing done with the token can prevent it.
        Buffer.Complete();

        if (!_directReader)
        {
            Buffer.Discard();
        }


        _completion.TrySetResult();
        Cancel(TakeCancellationSource());
    }

    internal Task FailOverflowAsync() => FailAsync(_directReader
        ? new SubscriptionBackpressureException($"The local subscription buffer for '{_pattern}' is full")
        : new AsyncHandlerOverflowException(_domain, _pattern));

    internal async Task FailAsync(Exception error)
    {
        if (Interlocked.Exchange(ref _disposed, true))
        {
            return;
        }

        Buffer.Complete(error);

        if (!_directReader)
        {
            Buffer.Discard();
        }


        _completion.TrySetException(error);

        if (TakeCancellationSource() is { } cancellationSource)
        {
            try
            {
                await cancellationSource.CancelAsync().ConfigureAwait(false);
            }
            catch (AggregateException)
            {
                // A handler's own callback on the token failed. The broker cleanup must still run.
            }
        }

        if (_overflowCleanup is not null)
        {
            try
            {
                using var cleanupDeadline = new CancellationTokenSource(OverflowCleanupBudget, _time);
                await _overflowCleanup(cleanupDeadline.Token).ConfigureAwait(false);
            }
            catch (Exception cleanupError) when (ExceptionPolicy.IsRecoverable(cleanupError))
            {
            }
        }
    }

    CancellationTokenSource GetOrCreateCancellationSource()
    {
        var existing = Volatile.Read(ref _cancellationSource);

        if (existing is not null)
        {
            return existing;
        }


        var created = new CancellationTokenSource();
        var prior = Interlocked.CompareExchange(ref _cancellationSource, created, comparand: null);

        if (prior is not null)
        {
            created.Dispose();
            return prior;
        }


        if (IsDisposed)
        {
            created.Cancel();
        }

        return created;
    }

    // Whoever takes the source is the only one to cancel or dispose it. After canceling it is left
    // undisposed, because a reader may still be fetching its token; without a timer it holds nothing.
    CancellationTokenSource? TakeCancellationSource() => Interlocked.Exchange(ref _cancellationSource, null);

    internal void DisposeCancellationSource()
    {
        using var source = TakeCancellationSource();

        // The pump can get here after the registration ended but before it canceled the source.
        if (IsDisposed)
            Cancel(source);
    }

    static void Cancel(CancellationTokenSource? source)
    {
        try
        {
            source?.Cancel();
        }
        catch (AggregateException)
        {
            // A handler's own callback on the token failed. The subscription has ended all the same.
        }
    }
}

static class SubscriptionPump
{
    internal static void Start<TNotification>(
        SubscriptionRegistration<TNotification> registration,
        Func<TNotification, CancellationToken, ValueTask> handler,
        AsyncHandlerDispatch? dispatch = null,
        Action? onDrop = null,
        Func<bool>? isClosing = null
    )
    {
        ThreadPool.UnsafeQueueUserWorkItem(
            static state => _ = RunAsync(state.Registration, state.Handler, state.Dispatch, state.OnDrop, state.IsClosing),
            new PumpState<TNotification>(registration, handler, dispatch, onDrop, isClosing),
            preferLocal: false);
    }

    static async Task RunAsync<TNotification>(
        SubscriptionRegistration<TNotification> registration,
        Func<TNotification, CancellationToken, ValueTask> handler,
        AsyncHandlerDispatch? dispatch,
        Action? onDrop,
        Func<bool>? isClosing
    )
    {
        try
        {
            while (await registration.Buffer.WaitToReadAsync().ConfigureAwait(false))
            {
                while (registration.Buffer.TryRead(out var message, out var reserved))
                {
                    using var credit = reserved;

                    if (registration.IsDisposed)
                    {
                        onDrop?.Invoke();
                        return;
                    }


                    try
                    {
                        if (dispatch is null)
                        {
                            await handler(message, registration.CancellationToken).ConfigureAwait(false);
                        }
                        else
                        {
                            var callbackCompletion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

                            if (!dispatch(async dispatcherToken =>
                            {
                                try
                                {
                                    using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(
                                        registration.CancellationToken,
                                        dispatcherToken);
                                    await handler(message, linkedCts.Token).ConfigureAwait(false);
                                    callbackCompletion.TrySetResult();
                                }
                                catch (Exception exception) when (ExceptionPolicy.IsRecoverable(exception))
                                {
                                    callbackCompletion.TrySetException(exception);
                                    throw;
                                }
                            }, exception => callbackCompletion.TrySetException(exception)))
                            {
                                onDrop?.Invoke();

                                // The dispatcher also refuses work once the client is closing.
                                if (isClosing?.Invoke() == true)
                                    registration.Dispose();
                                else
                                    await registration.FailOverflowAsync().ConfigureAwait(false);

                                return;
                            }


                            await callbackCompletion.Task.ConfigureAwait(false);
                        }
                    }
                    catch (OperationCanceledException) when (registration.IsDisposed || isClosing?.Invoke() == true)
                    {
                        onDrop?.Invoke();
                        registration.Dispose();
                        return;
                    }
                    catch (Exception exception) when (ExceptionPolicy.IsRecoverable(exception))
                    {
                        onDrop?.Invoke();
                        await registration.FailAsync(exception).ConfigureAwait(false);
                        return;
                    }

                    if (registration.IsDisposed)
                    {
                        return;
                    }
                }
            }
        }
        catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
        {
        }
        finally
        {
            registration.DisposeCancellationSource();
        }
    }

    readonly record struct PumpState<TNotification>(
        SubscriptionRegistration<TNotification> Registration,
        Func<TNotification, CancellationToken, ValueTask> Handler,
        AsyncHandlerDispatch? Dispatch,
        Action? OnDrop,
        Func<bool>? IsClosing);
}
