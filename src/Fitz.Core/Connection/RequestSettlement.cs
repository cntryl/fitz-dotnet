namespace Cntryl.Fitz.Connection;

// Optional lifetime for session resources used by a request that can outlive its caller.
sealed class RequestSettlement(Action<ReadOnlyMemory<byte>?> complete)
{
    Action<ReadOnlyMemory<byte>?>? _complete = complete;
    bool _attached;

    internal void Attach() => Volatile.Write(ref _attached, true);

    internal void EndIfUnattached()
    {
        if (!Volatile.Read(ref _attached))
        {
            End(null);
        }
    }

    // Null means the request was withdrawn or the owning session ended. A final response is
    // borrowed for the callback, including when it arrives after the caller timed out.
    internal void End(ReadOnlyMemory<byte>? response) => Interlocked.Exchange(ref _complete, null)?.Invoke(response);
}
