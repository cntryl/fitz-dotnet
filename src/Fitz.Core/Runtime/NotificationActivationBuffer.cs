namespace Cntryl.Fitz.Runtime;

// The subscription table holds its routing lock for staging and activation. Only a broker ACK
// assigns a staged ID to a selector. Matching the route merely avoids staging unrelated frames.
readonly record struct StagedNotification<T>(T Value, long Bytes, BufferBudget.Credit Credit);

sealed class NotificationActivationBuffer<TNotification>(int capacity, int maxConcurrentChanges)
{
    const int MaxTrackedOverflowIds = 1024;
    readonly HashSet<string> _pending = [with(StringComparer.Ordinal)];
    readonly Dictionary<ulong, Queue<StagedNotification<TNotification>>> _byId = [];
    readonly HashSet<ulong> _overflowed = [];
    long _count;
    Exception? _failure;

    internal void Begin(string pattern) => _pending.Add(pattern);

    internal long Buffer(DecodedNotification<TNotification> notification, long bytes, ref BufferBudget.Credit credit)
    {
        if (_failure is not null || _overflowed.Contains(notification.SubscriptionId))
            return 1;

        foreach (var pattern in _pending)
        {
            if (RouteValidation.MatchesPattern(notification.Route, pattern))
            {
                var id = notification.SubscriptionId;
                _byId.TryGetValue(id, out var frames);

                if (_count >= (long)capacity * maxConcurrentChanges || frames?.Count >= capacity)
                {
                    return Overflow(id);
                }


                if (frames is null)
                {
                    frames = new Queue<StagedNotification<TNotification>>();
                    _byId.Add(id, frames);
                }

                frames.Enqueue(new StagedNotification<TNotification>(notification.Value, bytes, credit));
                credit = default;
                _count++;
                return 0;
            }
        }

        return 1;
    }

    internal long Overflow(ulong id)
    {
        if (_pending.Count == 0 || _failure is not null || _overflowed.Contains(id))
        {
            return 1;
        }

        if (_overflowed.Count >= MaxTrackedOverflowIds)
        {
            _failure = new SubscriptionBackpressureException("The subscription activation overflow-ID tracking limit was exceeded.");
        }
        else
        {
            _overflowed.Add(id);
        }

        if (!_byId.Remove(id, out var frames))
        {
            return 1;
        }

        var dropped = frames.Count;
        Discard(frames);
        _count -= dropped;
        return dropped + 1L;
    }

    internal static void Discard(Queue<StagedNotification<TNotification>>? frames)
    {
        if (frames is null)
        {
            return;
        }

        while (frames.TryDequeue(out var frame))
        {
            frame.Credit.Dispose();
        }
    }

    internal Exception? Take(ulong id, out Queue<StagedNotification<TNotification>>? frames)
    {
        if (_byId.Remove(id, out frames))
            _count -= frames.Count;

        return _failure ?? (_overflowed.Remove(id)
            ? new SubscriptionBackpressureException("The subscription activation buffer is full.")
            : null);
    }

    internal long End(string pattern)
    {
        _pending.Remove(pattern);
        return _pending.Count == 0 ? Clear() : 0;
    }

    internal long Clear()
    {
        var dropped = _count;
        _pending.Clear();

        foreach (var frames in _byId.Values)
        {
            Discard(frames);
        }


        _byId.Clear();
        _overflowed.Clear();
        _count = 0;
        _failure = null;
        return dropped;
    }
}
