namespace Cntryl.Fitz.Connection;

/// <summary>Learns when a frame may have reached the broker.</summary>
interface IWriteObserver
{
    /// <summary>
    /// Runs once, after the last check that could still withdraw the frame and before its first byte.
    /// </summary>
    void WriteStarted();
}

/// <summary>
/// A transport that separates waiting for the turn to write from the write itself, so a sender that
/// gives up while it waits costs nothing and one that gives up later interrupts nobody else.
/// </summary>
interface ITrackedTransport : ITransport
{
    /// <summary>Sends one encoded frame.</summary>
    /// <param name="data">The encoded frame. Must remain valid until the task completes.</param>
    /// <param name="observer">Told when the write starts.</param>
    /// <param name="session">Ends the wait and a started write.</param>
    /// <param name="admission">
    /// Ends only the wait. The send then fails with an <see cref="OperationCanceledException"/>,
    /// nothing was written, and the transport stays usable.
    /// </param>
    /// <returns>A task that completes once the write has ended.</returns>
    Task SendAsync(ReadOnlyMemory<byte> data, IWriteObserver observer, CancellationToken session, CancellationToken admission);
}
