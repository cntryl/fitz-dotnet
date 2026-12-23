using System.Runtime.CompilerServices;
using System.Threading.Channels;

namespace Cntryl.Fitz.Runtime;

/// <summary>
/// A reusable async enumerable channel for server-sent subscription notifications.
/// Bridges between Multiplexer notification handlers and consumer async enumeration.
/// </summary>
sealed class SubscriptionChannel<T>
{
    readonly Channel<T> _channel;
    // Makes ending the channel and posting to it one order, so the first outcome is the only one.
    readonly Lock _gate = new();
    bool _ended;

    internal SubscriptionChannel(int capacity = SubscriptionRegistration<T>.DefaultCapacity)
    {
        _channel = Channel.CreateBounded<T>(new BoundedChannelOptions(capacity)
        {
            SingleReader = false,
            SingleWriter = true,
            FullMode = BoundedChannelFullMode.Wait,
        });
    }

    /// <summary>
    /// Posts a notification to the channel. Called by Multiplexer notification handler.
    /// </summary>
    /// <param name="notification">The notification to deliver.</param>
    /// <param name="isLast">Whether the channel ends with this notification.</param>
    internal void PostNotification(T notification, bool isLast = false)
    {
        lock (_gate)
        {
            if (_ended)
                return;

            var accepted = _channel.Writer.TryWrite(notification);
            _ended = isLast || !accepted;

            if (_ended)
            {
                _channel.Writer.TryComplete(accepted
                    ? null
                    : new SubscriptionBackpressureException("The local RPC response buffer is full"));
            }
        }
    }

    /// <summary>
    /// Gets the async enumerable for consuming notifications.
    /// </summary>
    internal async IAsyncEnumerable<T> GetEnumerableAsync(
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        while (await _channel.Reader.WaitToReadAsync(ct).ConfigureAwait(false))
        {
            while (_channel.Reader.TryRead(out var notification))
            {
                yield return notification;
            }
        }
    }

    internal async ValueTask<SubscriptionReadResult<T>> ReadAsync(CancellationToken ct = default)
    {
        while (await _channel.Reader.WaitToReadAsync(ct).ConfigureAwait(false))
        {
            if (_channel.Reader.TryRead(out var notification))
            {
                return new SubscriptionReadResult<T>(true, notification);
            }
        }

        return new SubscriptionReadResult<T>(false, default!);
    }

    /// <summary>
    /// Closes the channel and completes all pending enumerations.
    /// Called by subscription cleanup (on disconnect or explicit unsubscribe).
    /// </summary>
    internal void Dispose() => Complete();

    internal void Complete(Exception? error = null)
    {
        lock (_gate)
        {
            if (_ended)
                return;

            _ended = true;
            _channel.Writer.TryComplete(error);
        }
    }
}

readonly record struct SubscriptionReadResult<T>(bool HasItem, T Item);
