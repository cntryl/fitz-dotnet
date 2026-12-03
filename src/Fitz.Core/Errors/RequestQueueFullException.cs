namespace Cntryl.Fitz;

/// <summary>
/// Reports that the client rejected a request before sending it because its admission queue was full.
/// </summary>
public sealed class RequestQueueFullException : FitzException
{
    /// <summary>Initializes the exception with a message.</summary>
    /// <param name="message">Description of the failure.</param>
    public RequestQueueFullException(string message)
        : base(message)
    {
        RequestWasNotSent = true;
    }

    /// <summary>Initializes the exception with a message and underlying cause.</summary>
    /// <param name="message">Description of the failure.</param>
    /// <param name="innerException">The underlying cause.</param>
    public RequestQueueFullException(string message, Exception innerException)
        : base(message, innerException)
    {
        RequestWasNotSent = true;
    }

    /// <summary>Initializes the exception with a default message.</summary>
    public RequestQueueFullException()
        : this("The Fitz request queue is full.")
    {
    }
}
