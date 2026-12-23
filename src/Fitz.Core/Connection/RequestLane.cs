namespace Cntryl.Fitz.Connection;

/// <summary>How a request competes for the session's in-flight slots.</summary>
enum RequestLane
{
    /// <summary>The broker answers without waiting for anything.</summary>
    Ordinary,

    /// <summary>The broker may hold the request, so these never take the last slot short requests share.</summary>
    LongWait,

    /// <summary>Ends or extends work the broker will otherwise take back, so it passes waiting requests.</summary>
    Settlement,

    /// <summary>
    /// Ends an RPC call that holds a slot itself. It may exceed the configured limit, or full slots
    /// could never be freed, but not the broker's.
    /// </summary>
    Cancellation,

    /// <summary>Keeps or gives back a lease this client holds, and may use the reserved slot.</summary>
    Renewal,
}
