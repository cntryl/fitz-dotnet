using Cntryl.Fitz.Connection;

namespace Cntryl.Fitz;

// One writer owns the stream. Only callers that find it busy pay for a queue entry. Each
// entry belongs to a waiting caller and is removed on cancellation or disposal. The queue
// has no separate limit because every entry represents an outstanding send already retained
// by its caller. No extra frame data is copied until the bounded write is assembled.
sealed class TcpSendQueue(Func<List<TcpSendQueue.QueuedSend>, Task> write)
{
    const int MaxJoinedBytes = 64 * 1024;

    readonly Lock _gate = new();
    readonly LinkedList<QueuedSend> _waiting = new();
    bool _busy;
    bool _disposed;

    // A null result grants the caller the stream. Otherwise the current writer will send
    // this frame along with any adjacent frames that share its session.
    internal Task? Enter(
        ReadOnlyMemory<byte> data,
        IWriteObserver? observer,
        CancellationToken session,
        CancellationToken admission
    )
    {
        QueuedSend send;
        lock (_gate)
        {
            if (_disposed)
                throw ConnectionException.BeforeSend("Transport is closed.");

            if (!_busy)
            {
                _busy = true;
                return null;
            }

            send = new QueuedSend(this, data, observer, session, admission);
            send.Node = _waiting.AddLast(send);
        }

        return send.WaitAsync();
    }

    internal Task EnterForCloseAsync(CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        QueuedSend close;
        lock (_gate)
        {
            if (!_busy)
            {
                _busy = true;
                return Task.CompletedTask;
            }

            close = new QueuedSend(this, ct);
            close.Node = _waiting.AddLast(close);
        }

        return close.WaitAsync();
    }

    internal void Exit()
    {
        lock (_gate)
        {
            if (_waiting.Count == 0)
            {
                _busy = false;
                return;
            }
        }

        // Start the next write immediately. The drain owns the stream until it is empty
        // or hands it to a closer. Synchronous writes can finish here, but a stalled write
        // never holds up completion of the original sender.
        _ = DrainAsync();
    }

    internal void FailQueued()
    {
        lock (_gate)
        {
            Volatile.Write(ref _disposed, true);

            for (var node = _waiting.First; node is not null;)
            {
                var next = node.Next;

                if (!node.Value.IsClose)
                {
                    _waiting.Remove(node);
                    node.Value.Reject(ConnectionException.BeforeSend("Transport is closed."));
                }

                node = next;
            }
        }
    }

    async Task DrainAsync()
    {
        var run = new List<QueuedSend>();

        while (DequeueRun(run))
        {
            if (run[0].IsClose)
            {
                if (run[0].TryTake())
                {
                    // The closer now owns the stream and will call Exit.
                    run[0].Finish(null);
                    return;
                }
            }
            else
            {
                Exception? failure = null;

                try
                {
                    await write(run).ConfigureAwait(false);
                }
                catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
                {
                    // Forward the original exception. A canceled Task alone loses the
                    // distinction between a withdrawn send and a partial socket write.
                    failure = error;
                }

                foreach (var send in run)
                    send.Finish(failure);
            }

            run.Clear();
        }
    }

    bool DequeueRun(List<QueuedSend> run)
    {
        lock (_gate)
        {
            if (_waiting.First is not { } first)
            {
                _busy = false;
                return false;
            }

            _waiting.RemoveFirst();
            run.Add(first.Value);
            long bytes = first.Value.WireLength;

            while (!first.Value.IsClose &&
                _waiting.First is { Value: { IsClose: false } next } &&
                next.Session == first.Value.Session &&
                bytes + next.WireLength <= MaxJoinedBytes)
            {
                _waiting.RemoveFirst();
                run.Add(next);
                bytes += next.WireLength;
            }

            return true;
        }
    }

    internal sealed class QueuedSend
    {
        static readonly Action<object?, CancellationToken> CancelEntry =
            static (state, token) => ((QueuedSend)state!).Cancel(token);

        readonly TcpSendQueue _owner;
        readonly TaskCompletionSource _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
        readonly IWriteObserver? _observer;
        readonly CancellationToken _admission;
        bool _claimed;
        bool _taken;

        internal QueuedSend(
            TcpSendQueue owner,
            ReadOnlyMemory<byte> data,
            IWriteObserver? observer,
            CancellationToken session,
            CancellationToken admission
        )
        {
            _owner = owner;
            Data = data;
            _observer = observer;
            _admission = admission;
            Session = session;
            WireLength = checked(data.Length + TcpTransport.PrefixSize);
        }

        internal QueuedSend(TcpSendQueue owner, CancellationToken ct)
        {
            _owner = owner;
            _admission = ct;
            Session = ct;
            IsClose = true;
        }

        internal LinkedListNode<QueuedSend>? Node { get; set; }
        ReadOnlyMemory<byte> Data { get; }
        internal bool IsClose { get; }
        internal CancellationToken Session { get; }
        internal int WireLength { get; }
        internal bool Prepared => _taken && !_completion.Task.IsCompleted;

        internal async Task WaitAsync()
        {
            using var admission = _admission.UnsafeRegister(CancelEntry, this);
            using var session = Session == _admission ? default : Session.UnsafeRegister(CancelEntry, this);
            await _completion.Task.ConfigureAwait(false);
        }

        // Once claimed, only the writer can return the caller's memory. Cancellation
        // can still withdraw a prepared frame until its observer is notified.
        internal bool TryTake()
        {
            if (_admission.IsCancellationRequested)
                Cancel(_admission);
            else if (Session.IsCancellationRequested)
                Cancel(Session);

            _taken = !Interlocked.Exchange(ref _claimed, true);
            return _taken;
        }

        internal bool TryCopy(Span<byte> destination)
        {
            if (!TryTake())
                return false;

            try
            {
                TcpTransport.CopyFrame(Data.Span, destination);
                return true;
            }
            catch (Exception error) when (ExceptionPolicy.IsRecoverable(error))
            {
                // A caller-supplied memory manager can fail to supply its span. That
                // caller alone failed, and no frame has been marked as started.
                _completion.TrySetException(error);
                return false;
            }
        }

        internal bool TryStart()
        {
            if (Volatile.Read(ref _owner._disposed))
            {
                _completion.TrySetException(ConnectionException.BeforeSend("Transport is closed."));
                return false;
            }

            if (_admission.IsCancellationRequested || Session.IsCancellationRequested)
            {
                _completion.TrySetCanceled(_admission.IsCancellationRequested ? _admission : Session);
                return false;
            }

            _observer?.WriteStarted();
            return true;
        }

        internal void Finish(Exception? failure)
        {
            if (!_taken && Interlocked.Exchange(ref _claimed, true))
                return;

            if (failure is null)
                _completion.TrySetResult();
            else
                _completion.TrySetException(failure);
        }

        internal void Reject(Exception error)
        {
            if (!Interlocked.Exchange(ref _claimed, true))
                _completion.TrySetException(error);
        }

        void Cancel(CancellationToken token)
        {
            if (Interlocked.Exchange(ref _claimed, true))
                return;

            lock (_owner._gate)
            {
                if (Node?.List is not null)
                    _owner._waiting.Remove(Node);
            }

            _completion.TrySetCanceled(token);
        }
    }
}
