namespace Cntryl.Fitz.Connection;

sealed class RequestGate
{
    readonly Lock _gate = new();
    readonly LinkedList<RequestWaiter> _waiters = new();
    readonly LinkedList<RequestWaiter> _priorityWaiters = new();
    int _maxConcurrency;
    readonly int _maxQueueSize;
    readonly bool _reservePriority;
    int _activeCount;
    int _activePriority;
    bool _closed;

    internal RequestGate(int maxConcurrency, int maxQueueSize, bool reservePriority = false)
    {
        _maxConcurrency = Math.Max(1, maxConcurrency);
        _maxQueueSize = Math.Max(0, maxQueueSize);
        _reservePriority = reservePriority;
    }

    internal ValueTask<Releaser> AcquireAsync(CancellationToken ct, bool priority = false)
    {
        ct.ThrowIfCancellationRequested();

        lock (_gate)
        {
            if (_closed)
            {
                throw ConnectionException.BeforeSend("Connection closed");
            }

            if (HasCapacity(priority))
            {
                return new ValueTask<Releaser>(TakeSlot(priority));
            }

            if (_waiters.Count + _priorityWaiters.Count >= _maxQueueSize ||
                (_reservePriority && !priority && _waiters.Count >= BulkCapacity(_maxQueueSize)))
            {
                throw new RequestQueueFullException();
            }

            var waiter = new RequestWaiter(this, priority);
            var queue = priority ? _priorityWaiters : _waiters;
            queue.AddLast(waiter.Node);
            waiter.RegisterCancellation(ct);
            return new ValueTask<Releaser>(waiter.Task);
        }
    }

    internal void SetMaxConcurrency(int maxConcurrency)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxConcurrency);
        List<RequestWaiter> granted = [];
        lock (_gate)
        {
            _maxConcurrency = maxConcurrency;

            while (TakeNextWaiter() is { } waiter)
            {
                granted.Add(waiter);
            }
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
            waiters = [.. _priorityWaiters, .. _waiters];
            _priorityWaiters.Clear();
            _waiters.Clear();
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
            return (_activeCount, _waiters.Count + _priorityWaiters.Count);
        }
    }

    internal static int BulkCapacity(int total) => Math.Max(1, total - 1);

    bool HasCapacity(bool priority) => _activeCount < _maxConcurrency &&
        (priority || !_reservePriority || _activeCount - _activePriority < BulkCapacity(_maxConcurrency));

    Releaser TakeSlot(bool priority)
    {
        _activeCount++;

        if (priority)
            _activePriority++;

        return new Releaser(this, priority);
    }

    RequestWaiter? TakeNextWaiter()
    {
        if (_closed || _activeCount >= _maxConcurrency)
            return null;

        var queue = _priorityWaiters.Count > 0 ? _priorityWaiters : _waiters;

        if (queue.First is not { } first || !HasCapacity(first.Value.Priority))
            return null;

        queue.RemoveFirst();
        first.Value.Slot = TakeSlot(first.Value.Priority);
        return first.Value;
    }

    void Release(bool priority)
    {
        RequestWaiter? granted;
        lock (_gate)
        {
            _activeCount--;

            if (priority)
                _activePriority--;

            granted = TakeNextWaiter();
        }

        granted?.Grant();
    }

    internal readonly struct Releaser(RequestGate owner, bool priority) : IDisposable
    {
        public void Dispose() => owner?.Release(priority);
    }

    void Cancel(RequestWaiter waiter, CancellationToken ct)
    {
        lock (_gate)
        {
            // Removing the node claims completion. A release or Close may already own it.
            if (waiter.Node.List is not { } queue)
                return;

            queue.Remove(waiter.Node);
        }

        waiter.Cancel(ct);
    }

    sealed class RequestWaiter
    {
        readonly RequestGate _owner;
        readonly TaskCompletionSource<Releaser> _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
        CancellationTokenRegistration _registration;

        internal RequestWaiter(RequestGate owner, bool priority)
        {
            _owner = owner;
            Priority = priority;
            Node = new LinkedListNode<RequestWaiter>(this);
        }

        internal bool Priority { get; }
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
