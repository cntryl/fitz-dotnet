namespace Cntryl.Fitz;

/// <summary>
/// Options for an RPC worker registration.
/// </summary>
public sealed class RpcWorkerOptions
{
    /// <summary>
    /// Maximum invocations the worker handles concurrently. Defaults to one, which
    /// processes requests strictly in order. Raising it lets the broker dispatch more
    /// invocations before the handler returns.
    /// </summary>
    /// <remarks>
    /// The processor count does not limit this. A configured <c>AsyncHandlerOptions.MaxConcurrency</c>
    /// also applies, across every RPC worker on the client.
    /// </remarks>
    public uint MaxConcurrency { get; init; } = 1;
}
