namespace Cntryl.Fitz;

/// <summary>Identifies request failures the SDK can prove occurred before transmission.</summary>
public static class FitzRequestOutcome
{
    static readonly object NotSentMarker = new();

    /// <summary>Returns whether this request failed before it was sent to the broker.</summary>
    /// <param name="error">The exception reported by the SDK.</param>
    /// <returns>True for a confirmed pre-send failure. False does not establish whether the request was sent.</returns>
    public static bool WasNotSent(Exception? error) =>
        error is FitzException { RequestWasNotSent: true } ||
        error is ObjectDisposedException disposed && disposed.Data.Contains(NotSentMarker) ||
        error is TimeoutException timeout && timeout.Data.Contains(NotSentMarker);

    internal static void ThrowIfDisposed(bool disposed, object instance)
    {
        if (disposed)
        {
            throw Disposed(instance.GetType().FullName);
        }
    }

    internal static void MarkNotSent(Exception error) => error.Data[NotSentMarker] = true;

    internal static ObjectDisposedException Disposed(string? objectName, string? message = null)
    {
        var error = new ObjectDisposedException(objectName, message);
        MarkNotSent(error);
        return error;
    }
}
