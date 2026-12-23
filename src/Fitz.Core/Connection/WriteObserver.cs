namespace Cntryl.Fitz.Connection;

/// <summary>Runs an optional callback when a frame's write starts.</summary>
sealed class WriteObserver(Action? started) : IWriteObserver
{
    internal static readonly WriteObserver None = new(null);

    public void WriteStarted() => started?.Invoke();
}
