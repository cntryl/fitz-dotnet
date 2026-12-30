using System.Runtime.CompilerServices;

namespace Cntryl.Fitz.Runtime;

/// <summary>A queue that a budget may empty when something else needs the bytes it holds.</summary>
interface IReclaimableBuffer
{
    /// <summary>Bytes held by entries nobody has read yet.</summary>
    long HeldBytes { get; }

    /// <summary>Whether nothing more will be written, so that only unread entries would be lost.</summary>
    bool IsEnded { get; }

    /// <summary>Gives bytes back without calling into reclamation again.</summary>
    void Reclaim(long bytesNeeded);
}

// Nonblocking admission. An ordinary reservation must also fit below the control allowance.
sealed class BufferBudget(long capacity, long reserved = 0)
{
    readonly Lock _reclaimGate = new();
    // Weak, so that a queue its application abandoned can still be collected.
    ConditionalWeakTable<IReclaimableBuffer, object?>? _buffers;
    long _used;

    internal long Used => Volatile.Read(ref _used);

    internal static long FrameCharge(int bytes) => 128L + bytes;

    /// <summary>Lets the budget empty <paramref name="buffer"/> when it runs out.</summary>
    /// <param name="buffer">The queue, which the budget does not keep alive.</param>
    internal void Register(IReclaimableBuffer buffer) =>
        LazyInitializer.EnsureInitialized(ref _buffers, static () => []).AddOrUpdate(buffer, null);

    /// <summary>Takes bytes, emptying the queues that hold the most if there are too few.</summary>
    /// <param name="bytes">How many bytes to take.</param>
    /// <param name="control">Whether the reserved allowance may be used.</param>
    /// <param name="credit">The bytes, when they were taken.</param>
    /// <param name="requester">The queue the bytes are for. It is refused before others are emptied for it.</param>
    /// <returns>Whether the bytes were taken.</returns>
    internal bool TryTake(long bytes, bool control, out Credit credit, IReclaimableBuffer? requester = null)
    {
        var limit = control ? capacity : capacity - reserved;
        return TryReserve(bytes, limit, out credit) ||
            (TryReclaim(bytes, limit, requester) && TryReserve(bytes, limit, out credit));
    }

    internal bool TryTakeWithoutReclaim(long bytes, out Credit credit) => TryReserve(bytes, capacity - reserved, out credit);

    // One consumer that stopped reading must not starve everything else on the connection. Queues
    // that have ended go first, because emptying one of those ends nothing that still works.
    bool TryReclaim(long bytes, long limit, IReclaimableBuffer? requester)
    {
        if (Volatile.Read(ref _buffers) is not { } buffers || bytes > limit)
            return false;

        lock (_reclaimGate)
        {
            if (requester is { IsEnded: true })
                return false;

            var holders = buffers
                .Select(static entry => (Buffer: entry.Key, Held: entry.Key.HeldBytes))
                .Where(static holder => holder.Held > 0)
                .OrderByDescending(static holder => holder.Buffer.IsEnded)
                .ThenByDescending(static holder => holder.Held)
                .ToList();

            // Only queues ahead of the requester are eligible. Check them before discarding anything.
            var available = limit - Used;

            foreach (var (buffer, held) in holders)
            {
                if (available >= bytes || ReferenceEquals(buffer, requester))
                    break;

                available += held;
            }

            if (available < bytes)
                return false;

            foreach (var (buffer, _) in holders)
            {
                var bytesNeeded = bytes - (limit - Used);

                if (bytesNeeded <= 0)
                    return true;

                if (ReferenceEquals(buffer, requester) || requester is { IsEnded: true })
                    return false;

                buffer.Reclaim(bytesNeeded);
            }

            return bytes <= limit - Used;
        }
    }

    bool TryReserve(long bytes, long limit, out Credit credit)
    {
        var used = Volatile.Read(ref _used);

        while (bytes <= limit - used)
        {
            var observed = Interlocked.CompareExchange(ref _used, used + bytes, used);

            if (observed == used)
            {
                credit = new Credit(this, bytes);
                return true;
            }


            used = observed;
        }


        credit = default;
        return false;
    }

    internal Credit Take(long bytes, bool control = false)
    {
        if (!TryTake(bytes, control, out var credit))
            throw new RequestQueueFullException("The Fitz send buffer is full.");

        return credit;
    }

    // Ownership moves with a buffer. The owner disposes the credit exactly once.
    internal readonly struct Credit(BufferBudget budget, long bytes) : IDisposable
    {
        internal long Bytes => bytes;

        public void Dispose()
        {
            if (budget is not null)
                Interlocked.Add(ref budget._used, -bytes);
        }
    }
}
