namespace Cntryl.Fitz.Runtime;

// Nonblocking admission. An ordinary reservation must also fit below the control allowance.
sealed class BufferBudget(long capacity, long reserved = 0)
{
    long _used;

    internal long Used => Volatile.Read(ref _used);

    internal static long FrameCharge(int bytes) => 128L + bytes;

    internal bool TryTake(long bytes, bool control, out Credit credit)
    {
        var limit = control ? capacity : capacity - reserved;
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
