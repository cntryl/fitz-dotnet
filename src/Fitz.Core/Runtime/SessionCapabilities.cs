using Cntryl.Fitz.Connection;

namespace Cntryl.Fitz.Runtime;

/// <summary>Reads negotiated capabilities from a ready session.</summary>
/// <remarks>
/// A connection holds no capabilities between HELLO frames, so reading them while it connects or
/// reconnects reports a broker that supports everything as one that supports nothing.
/// </remarks>
static class SessionCapabilities
{
    /// <summary>Waits for a ready session, then tests whether it negotiated a capability.</summary>
    /// <param name="connection">The connection to wait for.</param>
    /// <param name="capability">Registered capability identifier.</param>
    /// <param name="ct">Cancellation token for the wait.</param>
    /// <returns>Whether the broker of that session supports the capability.</returns>
    internal static async ValueTask<bool> SupportsWhenReadyAsync(FitzConnection connection, uint capability, CancellationToken ct)
    {
        while (true)
        {
            var session = await connection.WaitUntilReadyAsync(connection.Timeout, ct).ConfigureAwait(false);
            var supported = connection.Capabilities.SupportsCapability(capability);

            // Trust the answer only if the session was still current after reading it.
            if (connection.IsRequestSessionCurrent(session))
                return supported;
        }
    }
}
