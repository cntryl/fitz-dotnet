namespace Cntryl.Fitz.Core.Tests.Unit;

/// <summary>Blocks a real socket's writes by sending to a peer that never reads.</summary>
static class StalledWrite
{
    /// <summary>A frame that fills the buffers of both sockets on its own, or with one more like it.</summary>
    internal const int FrameSize = 64 * 1024 * 1024;

    const int MaxFrames = 8;
    static readonly TimeSpan Settle = TimeSpan.FromMilliseconds(500);

    /// <summary>
    /// Sends frames until one is still unfinished after a while, and returns that one. Windows
    /// buffers a first write of any size and blocks the next; other systems block the first.
    /// </summary>
    internal static async Task<Task> StartAsync(Func<Task> sendFrame)
    {
        for (var frame = 0; frame < MaxFrames; frame++)
        {
            var send = sendFrame();

            try
            {
                await send.WaitAsync(Settle);
            }
            catch (TimeoutException) when (!send.IsCompleted)
            {
                return send;
            }
        }

        throw new InvalidOperationException($"The socket accepted {MaxFrames} frames without blocking.");
    }
}
