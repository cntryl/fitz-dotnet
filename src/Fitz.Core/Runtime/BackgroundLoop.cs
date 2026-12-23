namespace Cntryl.Fitz.Runtime;

/// <summary>Starts loops that outlive the call that starts them.</summary>
static class BackgroundLoop
{
    /// <summary>Queues a loop to the thread pool without the caller's execution context.</summary>
    /// <remarks>
    /// With it, the loop would keep the caller's <see cref="System.Diagnostics.Activity"/> current long
    /// after that activity ended, and spans and requests started by the loop would join its trace.
    /// </remarks>
    /// <param name="loop">The loop to run.</param>
    /// <returns>A task that completes when the loop ends.</returns>
    internal static Task Run(Func<Task> loop)
    {
        // Suppressing twice throws.
        if (ExecutionContext.IsFlowSuppressed())
            return Task.Run(loop);

        using (ExecutionContext.SuppressFlow())
            return Task.Run(loop);
    }
}
