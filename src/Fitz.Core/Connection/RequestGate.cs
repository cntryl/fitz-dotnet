namespace Cntryl.Fitz.Connection;

sealed class RequestGate
{
    // Settlements granted in a row while another request could have the slot.
    const int MaxConsecutiveSettlements = 8;

    readonly Lock _gate = new();
    readonly LinkedList<RequestWaiter>[] _waiters = [new(), new(), new(), new(), new()];
    readonly int[] _active = new int[5];
    // Since when a lane's requests have had to wait without one being admitted.
    readonly long?[] _blockedSince = new long?[5];
    readonly TimeProvider _time;
    int _maxConcurrency;
    int _brokerLimit;
    readonly int _maxQueueSize;
    readonly bool _reservePriority;
    int _activeCount;
    int _queuedCount;
    int _consecutiveSettlements;
    long _arrivals;
    bool _closed;

    internal RequestGate(int maxConcurrency, int maxQueueSize, bool reservePriority = false, TimeProvider? time = null)
    {
        _time = time ?? TimeProvider.System;
        _maxConcurrency = _brokerLimit = Math.Max(1, maxConcurrency);
        _maxQueueSize = Math.Max(0, maxQueueSize);
        _reservePriority = reservePriority;
    }

    internal ValueTask<Releaser> AcquireAsync(CancellationToken ct, bool priority = false) =>
        AcquireAsync(priority ? RequestLane.Renewal : RequestLane.Ordinary, ct);

    /// <summary>Takes a slot if one is free for the lane now.</summary>
    /// <param name="lane">The kind of request that needs the slot.</param>
    /// <param name="slot">The slot, when there is one.</param>
    /// <returns>Whether a slot was taken.</returns>
    internal bool TryAcquire(RequestLane lane, out Releaser slot)
    {
        lock (_gate)
        {
            if (_closed)
            {
                throw ConnectionException.BeforeSend("Connection closed");
            }

            var admitted = HasCapacity(lane);
            slot = admitted ? TakeSlot(lane) : default;
            return admitted;
        }
    }

    internal ValueTask<Releaser> AcquireAsync(RequestLane lane, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();

        lock (_gate)
        {
            if (_closed)
            {
                throw ConnectionException.BeforeSend("Connection closed");
            }

            if (HasCapacity(lane))
            {
                return new ValueTask<Releaser>(TakeSlot(lane));
            }

            if (_queuedCount >= _maxQueueSize || (_reservePriority && lane != RequestLane.Renewal &&
                _queuedCount - _waiters[(int)RequestLane.Renewal].Count >= BulkCapacity(_maxQueueSize)))
            {
                throw new RequestQueueFullException();
            }

            var waiter = new RequestWaiter(this, lane, _arrivals++);
            _waiters[(int)lane].AddLast(waiter.Node);
            _queuedCount++;
            _blockedSince[(int)lane] ??= _time.GetTimestamp();
            waiter.RegisterCancellation(ct);
            return new ValueTask<Releaser>(waiter.Task);
        }
    }

    /// <summary>Applies the limits of a new session and admits the requests they allow.</summary>
    /// <param name="maxConcurrency">Slots for all requests.</param>
    /// <param name="brokerLimit">What the broker itself allows, when that is more.</param>
    internal void SetMaxConcurrency(int maxConcurrency, int brokerLimit = 0)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxConcurrency);
        List<RequestWaiter> granted = [];
        lock (_gate)
        {
            _maxConcurrency = maxConcurrency;
            _brokerLimit = Math.Max(maxConcurrency, brokerLimit);

            while (TakeNextWaiter() is { } waiter)
            {
                granted.Add(waiter);
            }

            ClearLanesWithRoom();
        }

        foreach (var waiter in granted)
        {
            waiter.Grant();
        }
    }

    internal void Close()
    {
        List<RequestWaiter> waiters;
        lock (_gate)
        {
            if (_closed)
            {
                return;
            }

            _closed = true;
            waiters = [.. _waiters.SelectMany(static queue => queue)];
            _queuedCount = 0;

            foreach (var queue in _waiters)
                queue.Clear();
        }

        foreach (var waiter in waiters)
        {
            waiter.Fail(ConnectionException.BeforeSend("Connection closed"));
        }
    }

    internal (int InFlight, int Queued) Snapshot()
    {
        lock (_gate)
        {
            return (_activeCount, _queuedCount);
        }
    }

    /// <summary>
    /// How long a lane has admitted nothing since one of its requests had to wait, even if every
    /// request that waited has given up.
    /// </summary>
    /// <param name="lane">The kind of request to ask about.</param>
    /// <returns>The time, or zero if the lane admitted its latest requests or has room again.</returns>
    internal TimeSpan BlockedFor(RequestLane lane)
    {
        lock (_gate)
        {
            return _blockedSince[(int)lane] is { } since ? _time.GetElapsedTime(since) : TimeSpan.Zero;
        }
    }

    internal static int BulkCapacity(int total) => Math.Max(1, total - 1);

    bool HasCapacity(RequestLane lane)
    {
        var limit = lane == RequestLane.Cancellation ? _brokerLimit : _maxConcurrency;

        if (_activeCount >= limit)
            return false;

        if (!_reservePriority || lane == RequestLane.Renewal)
            return true;

        var shared = BulkCapacity(limit);
        return _activeCount - _active[(int)RequestLane.Renewal] < shared &&
            (lane != RequestLane.LongWait || _active[(int)RequestLane.LongWait] < BulkCapacity(shared));
    }

    Releaser TakeSlot(RequestLane lane)
    {
        _activeCount++;
        _active[(int)lane]++;
        _blockedSince[(int)lane] = null;
        return new Releaser(this, lane);
    }

    RequestWaiter? TakeNextWaiter()
    {
        if (_closed || SelectWaiter() is not { } waiter)
            return null;

        _waiters[(int)waiter.Lane].Remove(waiter.Node);
        _queuedCount--;
        waiter.Slot = TakeSlot(waiter.Lane);
        return waiter;
    }

    RequestWaiter? SelectWaiter()
    {
        if ((FirstAdmissible(RequestLane.Renewal) ?? FirstAdmissible(RequestLane.Cancellation)) is { } urgent)
            return urgent;

        var ordinary = FirstAdmissible(RequestLane.Ordinary);
        var longWait = FirstAdmissible(RequestLane.LongWait);
        var earliest = ordinary is null || longWait?.Arrival < ordinary.Arrival ? longWait : ordinary;

        if (FirstAdmissible(RequestLane.Settlement) is { } settlement &&
            (earliest is null || _consecutiveSettlements < MaxConsecutiveSettlements))
        {
            _consecutiveSettlements = earliest is null ? 0 : _consecutiveSettlements + 1;
            return settlement;
        }

        _consecutiveSettlements = 0;
        return earliest;
    }

    RequestWaiter? FirstAdmissible(RequestLane lane) =>
        _waiters[(int)lane].First is { } first && HasCapacity(lane) ? first.Value : null;

    // A lane with room is no longer blocked, even if every request that waited has given up.
    void ClearLanesWithRoom()
    {
        for (var lane = 0; lane < _blockedSince.Length; lane++)
        {
            if (_blockedSince[lane] is not null && HasCapacity((RequestLane)lane))
                _blockedSince[lane] = null;
        }
    }

    void Release(RequestLane lane)
    {
        RequestWaiter? granted;
        lock (_gate)
        {
            _activeCount--;
            _active[(int)lane]--;
            granted = TakeNextWaiter();
            ClearLanesWithRoom();
        }

        granted?.Grant();
    }

    internal readonly struct Releaser(RequestGate owner, RequestLane lane) : IDisposable
    {
        public void Dispose() => owner?.Release(lane);
    }

    void Cancel(RequestWaiter waiter, CancellationToken ct)
    {
        lock (_gate)
        {
            // Removing the node claims completion. A release or Close may already own it.
            if (waiter.Node.List is not { } queue)
                return;

            queue.Remove(waiter.Node);
            _queuedCount--;
        }

        waiter.Cancel(ct);
    }

    sealed class RequestWaiter
    {
        readonly RequestGate _owner;
        readonly TaskCompletionSource<Releaser> _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
        CancellationTokenRegistration _registration;

        internal RequestWaiter(RequestGate owner, RequestLane lane, long arrival)
        {
            _owner = owner;
            Lane = lane;
            Arrival = arrival;
            Node = new LinkedListNode<RequestWaiter>(this);
        }

        internal RequestLane Lane { get; }
        internal long Arrival { get; }
        internal Releaser Slot { get; set; }
        internal LinkedListNode<RequestWaiter> Node { get; }
        internal Task<Releaser> Task => _completion.Task;

        internal void RegisterCancellation(CancellationToken ct)
        {
            _registration = ct.UnsafeRegister(static (state, token) =>
            {
                var waiter = (RequestWaiter)state!;
                waiter._owner.Cancel(waiter, token);
            }, this);
        }

        internal void Grant()
        {
            _registration.Dispose();
            _completion.SetResult(Slot);
        }

        internal void Fail(Exception exception)
        {
            _registration.Dispose();
            _completion.SetException(exception);
        }

        internal void Cancel(CancellationToken ct) => _completion.SetCanceled(ct);
    }
}
