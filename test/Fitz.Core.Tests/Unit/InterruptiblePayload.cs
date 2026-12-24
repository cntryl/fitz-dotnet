using System.Buffers;

namespace Cntryl.Fitz.Core.Tests.Unit;

// Run a callback at a chosen access to the caller's buffer. Notification dispatch
// checks for an RPC acknowledgement before copying, so its copy is the second access.
sealed class InterruptiblePayload(Action onCopy, int trigger = 2) : MemoryManager<byte>
{
    readonly byte[] _data = [1];
    int _reads;

    internal ReadOnlyMemory<byte> Bytes => CreateMemory(_data.Length);

    public override Span<byte> GetSpan()
    {
        if (++_reads == trigger)
            onCopy();

        return _data;
    }

    public override MemoryHandle Pin(int elementIndex = 0) => throw new NotSupportedException();

    public override void Unpin() { }

    protected override void Dispose(bool disposing) { }
}
