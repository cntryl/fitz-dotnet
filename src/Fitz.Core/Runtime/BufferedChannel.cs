using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Threading.Channels;

namespace Cntryl.Fitz.Runtime;

// Tracks the bytes that remain in a channel. Reading transfers the credit to the consumer,
// which can release it immediately or keep it for the lifetime of an active callback.
// When the budget runs out it may empty the channel and report the loss to its reader. A lossy
// channel first gives up older entries while it can still keep its latest entry.
sealed class BufferedChannel<T>(Channel<T> channel, BufferBudget? budget, bool lossy = false) : IReclaimableBuffer
{
    readonly QueuedCredits? _queued = budget is null ? null : new();
    SubscriptionBackpressureException? _lost;
    bool _ended;
    bool _registered;

    /// <summary>Runs after the budget emptied and ended the channel. It must not block or take a lock.</summary>
    internal Action<Exception>? OnReclaimed { get; set; }

    public bool IsEnded => Volatile.Read(ref _ended);

    long IReclaimableBuffer.HeldBytes
    {
        get
        {
            lock (_queued!.Gate)
                return _queued.Bytes;
        }
    }

    void IReclaimableBuffer.Reclaim(long bytesNeeded)
    {
        SubscriptionBackpressureException error;

        lock (_queued!.Gate)
        {
            while (lossy && bytesNeeded > 0 && _queued.Entries.Count > 1 && TryRead(out _, out var credit))
            {
                bytesNeeded -= credit.Bytes;
                credit.Dispose();
            }

            if (bytesNeeded <= 0 || _queued.Entries.Count == 0)
                return;

            // An earlier end stays the outcome, but the reader must still learn of the loss.
            error = new SubscriptionBackpressureException(
                "Unread messages were discarded because the shared Fitz receive buffer is full.");
            Volatile.Write(ref _lost, error);
            Complete(error);
            Discard();
        }

        OnReclaimed?.Invoke(error);
    }

    internal bool TryWrite(T value, long bytes, ref BufferBudget.Credit credit)
    {
        if (credit.Bytes != 0 || budget is null)
        {
            if (!TryEnqueue(value, credit))
                return false;

            if (budget is not null)
                credit = default;

            return true;
        }

        // Taken outside the queue's lock, because the budget may have to empty other queues.
        if (!TryReserve(bytes, out var taken))
            return false;

        if (TryEnqueue(value, taken))
            return true;

        taken.Dispose();
        return false;
    }

    internal bool TryReserve(long bytes, out BufferBudget.Credit credit)
    {
        credit = default;
        return !IsEnded && (budget is null || budget.TryTake(bytes, control: false, out credit, requester: this));
    }

    /// <summary>Writes a value, dropping the oldest ones to make room.</summary>
    /// <param name="value">The value to write.</param>
    /// <param name="bytes">What the value takes from the budget.</param>
    /// <returns>Whether the value was written. If not, no older value is left either.</returns>
    internal bool TryWriteDroppingOldest(T value, long bytes)
    {
        if (_queued is null)
            return WriteLatest(value, bytes);

        lock (_queued.Gate)
            return WriteLatest(value, bytes);
    }

    bool WriteLatest(T value, long bytes)
    {
        while (!IsEnded)
        {
            BufferBudget.Credit credit = default;

            // These updates can give up their own entries. They never evict another reader.
            if (budget is null || budget.TryTakeWithoutReclaim(bytes, out credit))
            {
                if (TryEnqueue(value, credit))
                    return true;

                credit.Dispose();
            }

            if (!TryRead(out _, out var discarded))
                return budget is null && channel.Writer.TryWrite(value);

            discarded.Dispose();
        }

        return false;
    }

    bool TryEnqueue(T value, BufferBudget.Credit credit)
    {
        if (_queued is null)
            return channel.Writer.TryWrite(value);

        lock (_queued.Gate)
        {
            if (!channel.Writer.TryWrite(value))
                return false;

            _queued.Entries.Enqueue(credit);
            _queued.Bytes += credit.Bytes;

            if (!_registered)
            {
                _registered = true;
                budget!.Register(this);
            }

            return true;
        }
    }

    internal bool TryRead(out T value, out BufferBudget.Credit credit)
    {
        credit = default;

        if (_queued is null)
        {
            return channel.Reader.TryRead(out value!);
        }


        lock (_queued.Gate)
        {
            if (!channel.Reader.TryRead(out value!))
            {
                return false;
            }

            credit = _queued.Entries.Dequeue();
            _queued.Bytes -= credit.Bytes;
            return true;
        }
    }

    internal void Discard()
    {
        while (TryRead(out _, out var credit))
        {
            credit.Dispose();
        }
    }

    internal ValueTask<bool> WaitToReadAsync(CancellationToken ct = default) => channel.Reader.WaitToReadAsync(ct);

    internal bool Complete(Exception? error = null)
    {
        Volatile.Write(ref _ended, true);
        return channel.Writer.TryComplete(error);
    }

    /// <summary>Reports entries the budget took from a channel that had already ended normally.</summary>
    /// <exception cref="SubscriptionBackpressureException">Entries were lost.</exception>
    internal void ThrowIfLost()
    {
        if (Volatile.Read(ref _lost) is { } error)
            ExceptionDispatchInfo.Throw(error);
    }

    internal async IAsyncEnumerable<T> ReadAllAsync([EnumeratorCancellation] CancellationToken ct = default)
    {
        while (await WaitToReadAsync(ct).ConfigureAwait(false))
        {
            while (TryRead(out var item, out var credit))
            {
                credit.Dispose();
                yield return item;
            }
        }

        ThrowIfLost();
    }

    // A completed enumerator's accepted prefix can survive disconnect. If the application abandons
    // it without disposing it, reclamation of the queue also returns its remaining allowance.
    sealed class QueuedCredits
    {
        internal Lock Gate { get; } = new();
        internal Queue<BufferBudget.Credit> Entries { get; } = new();
        internal long Bytes { get; set; }

        ~QueuedCredits()
        {
            while (Entries.TryDequeue(out var credit))
            {
                credit.Dispose();
            }
        }
    }
}
