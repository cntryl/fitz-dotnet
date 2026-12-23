using Cntryl.Fitz.Connection;

namespace Cntryl.Fitz.Core.Tests.Unit;

/// <summary>Counts write starts, and can act at the moment a write starts.</summary>
sealed class RecordingWriteObserver(Action? onStarted = null) : IWriteObserver
{
    internal int Starts { get; private set; }

    public void WriteStarted()
    {
        Starts++;
        onStarted?.Invoke();
    }
}
