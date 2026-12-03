namespace Cntryl.Fitz;

/// <summary>
/// Base class for every exception raised by the Fitz client.
/// </summary>
public class FitzException : Exception
{
    /// <summary>Structured error class supplied by the broker, when present.</summary>
    public byte? ErrorClass { get; init; }

    /// <summary>Application-effect value supplied by the broker, when present.</summary>
    public byte? ErrorEffect { get; init; }

    /// <summary>Whether the SDK determined that this request was not sent to the broker.</summary>
    public bool RequestWasNotSent { get; protected init; }

    /// <summary>Whether the broker refused a subscription or worker registration because a limit was reached.</summary>
    public bool IsRegistrationLimit { get; protected init; }

    /// <summary>Initializes the exception with a message.</summary>
    /// <param name="message">Description of the failure.</param>
    public FitzException(string message)
        : base(message)
    {
    }

    /// <summary>Initializes the exception with a message and underlying cause.</summary>
    /// <param name="message">Description of the failure.</param>
    /// <param name="innerException">The underlying cause.</param>
    public FitzException(string message, Exception innerException)
        : base(message, innerException)
    {
    }

    /// <summary>Initializes the exception with a default message.</summary>
    public FitzException()
    {
    }
}
