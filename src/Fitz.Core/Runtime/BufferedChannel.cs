using System.Runtime.CompilerServices;
using System.Threading.Channels;

namespace Cntryl.Fitz.Runtime;

// Tracks the bytes that remain in a channel. Reading transfers the credit to the consumer,
// which can release it immediately or keep it for the lifetime of an active callback.
sealed class BufferedChannel<T>(Channel<T> channel, BufferBudget? budget)
{
    readonly QueuedCredits? _queued = budget is null ? null : new();

    internal bool TryWrite(T value, long bytes, ref BufferBudget.Credit credit)
    {
        if (_queued is null)
        {
            return channel.Writer.TryWrite(value);
        }

        lock (_queued.Gate)
        {
            var borrowed = credit.Bytes != 0;
            var entry = credit;

            if (!borrowed && !budget!.TryTake(bytes, false, out entry))
            {
                return false;
            }


            if (!channel.Writer.TryWrite(value))
            {
                if (!borrowed)
                {
                    entry.Dispose();
                }

                return false;
            }

            _queued.Entries.Enqueue(entry);
            credit = default;
            return true;
        }
    }

    internal bool TryWriteDroppingOldest(T value, long bytes)
    {
        BufferBudget.Credit credit = default;

        if (TryWrite(value, bytes, ref credit))
        {
            return true;
        }


        if (TryRead(out _, out var discarded))
        {
            discarded.Dispose();
        }

        return TryWrite(value, bytes, ref credit);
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

    internal bool Complete(Exception? error = null) => channel.Writer.TryComplete(error);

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
    }

    // A completed enumerator's accepted prefix can survive disconnect. If the application abandons
    // it without disposing it, reclamation of the queue also returns its remaining allowance.
    sealed class QueuedCredits
    {
        internal Lock Gate { get; } = new();
        internal Queue<BufferBudget.Credit> Entries { get; } = new();

        ~QueuedCredits()
        {
            while (Entries.TryDequeue(out var credit))
            {
                credit.Dispose();
            }
        }
    }
}
