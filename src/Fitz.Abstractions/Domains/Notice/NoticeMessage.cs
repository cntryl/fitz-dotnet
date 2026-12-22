using System.Diagnostics;
namespace Cntryl.Fitz;

/// <summary>
/// Notice message received from a published route.
/// Received via Subscribe on notice patterns.
/// </summary>
public sealed record NoticeMessage(string Route, ReadOnlyMemory<byte> Body)
{
    /// <summary>
    /// The publisher's trace context, when the broker delivered one. Use it as the parent of the
    /// activity that processes this message, or as a link when processing several together.
    /// </summary>
    public ActivityContext? TraceContext
    {
        get => (ActivityContext?)_traceContext;
        init => _traceContext = value;
    }

    // Boxed only when a context was delivered, so other messages grow by one reference.
    readonly object? _traceContext;
}
