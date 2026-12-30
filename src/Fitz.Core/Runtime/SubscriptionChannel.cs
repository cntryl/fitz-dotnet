using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Threading.Channels;

namespace Cntryl.Fitz.Runtime;

/// <summary>
/// A reusable async enumerable channel for server-sent subscription notifications.
/// Bridges between Multiplexer notification handlers and consumer async enumeration.
/// </summary>
sealed class SubscriptionChannel<T> : IDisposable
{
    readonly BufferedChannel<T> _channel;
    readonly BufferBudget? _budget;
    // Makes ending the channel and posting to it one order, so the first outcome is the only one.
    readonly Lock _gate = new();
    BufferedError? _terminalError;
    bool _ended;

    internal SubscriptionChannel(int capacity = SubscriptionRegistration<T>.DefaultCapacity, BufferBudget? budget = null)
    {
        _budget = budget;
        _channel = new BufferedChannel<T>(Channel.CreateBounded<T>(new BoundedChannelOptions(capacity)
        {
            SingleReader = false,
            SingleWriter = true,
            FullMode = BoundedChannelFullMode.Wait,
        }), budget);
    }

    internal bool TryReserve(long bytes, out BufferBudget.Credit credit) => _channel.TryReserve(bytes, out credit);

    internal void SetReclaimHandler(Action<Exception>? handler) => _channel.OnReclaimed = handler;

    /// <summary>
    /// Posts a notification to the channel. Called by Multiplexer notification handler.
    /// </summary>
    /// <param name="notification">The notification to deliver.</param>
    /// <param name="isLast">Whether the channel ends with this notification.</param>
    internal void PostNotification(T notification, bool isLast = false)
    {
        BufferBudget.Credit credit = default;
        PostNotification(notification, isLast, ref credit);
    }

    internal bool PostNotification(T notification, bool isLast, ref BufferBudget.Credit credit)
    {
        lock (_gate)
        {
            if (_ended)
                return false;

            var accepted = _channel.TryWrite(notification, credit.Bytes, ref credit);
            _ended = isLast || !accepted;

            if (_ended)
            {
                _channel.Complete(accepted
                    ? null
                    : new SubscriptionBackpressureException("The local RPC response buffer is full"));
            }

            return accepted;
        }
    }

    /// <summary>
    /// Gets the async enumerable for consuming notifications.
    /// </summary>
    internal async IAsyncEnumerable<T> GetEnumerableAsync(
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        while (await _channel.WaitToReadAsync(ct).ConfigureAwait(false))
        {
            while (_channel.TryRead(out var notification, out var credit))
            {
                credit.Dispose();
                yield return notification;
            }
        }

        ThrowTerminalError();
    }

    internal async ValueTask<SubscriptionReadResult<T>> ReadAsync(CancellationToken ct = default)
    {
        while (await _channel.WaitToReadAsync(ct).ConfigureAwait(false))
        {
            if (_channel.TryRead(out var notification, out var credit))
            {
                credit.Dispose();
                return new SubscriptionReadResult<T>(true, notification);
            }
        }

        ThrowTerminalError();
        return new SubscriptionReadResult<T>(false, default!);
    }

    /// <summary>
    /// Closes the channel and completes all pending enumerations.
    /// Called by subscription cleanup (on disconnect or explicit unsubscribe).
    /// </summary>
    public void Dispose()
    {
        Complete();
        _channel.Discard();
        TakeTerminalError()?.Dispose();
    }

    internal void Complete(Exception? error = null)
    {
        BufferBudget.Credit credit = default;
        Complete(error, ref credit);
    }

    internal void Complete(Exception? error, ref BufferBudget.Credit credit)
    {
        lock (_gate)
        {
            if (_ended)
                return;

            _ended = true;

            if (error is not null && credit.Bytes != 0)
            {
                // Finish the data queue first. The caller observes this error after its accepted prefix.
                _terminalError = new BufferedError(error, credit);
                _budget?.Register(_terminalError);
                credit = default;
                error = null;
            }

            _channel.Complete(error);
        }
    }

    void ThrowTerminalError()
    {
        using var error = TakeTerminalError();
        _channel.ThrowIfLost();

        if (error is not null)
        {
            ExceptionDispatchInfo.Throw(error.Consume());
        }
    }

    BufferedError? TakeTerminalError()
    {
        lock (_gate)
        {
            var error = _terminalError;
            _terminalError = null;
            return error;
        }
    }

    sealed class BufferedError(Exception error, BufferBudget.Credit credit) : IDisposable, IReclaimableBuffer
    {
        Exception? _exception = error;

        bool IReclaimableBuffer.IsEnded => true;
        long IReclaimableBuffer.HeldBytes => Volatile.Read(ref _exception) is not null ? credit.Bytes : 0;

        void IReclaimableBuffer.Reclaim(long bytesNeeded) => Take();

        ~BufferedError() => Take();

        internal Exception Consume() => Take() ?? new SubscriptionBackpressureException(
            "The final RPC error was discarded because the shared Fitz receive buffer is full.");

        public void Dispose()
        {
            Take();
            GC.SuppressFinalize(this);
        }

        Exception? Take()
        {
            var taken = Interlocked.Exchange(ref _exception, null);

            if (taken is not null)
                credit.Dispose();

            return taken;
        }
    }
}

readonly record struct SubscriptionReadResult<T>(bool HasItem, T Item);
