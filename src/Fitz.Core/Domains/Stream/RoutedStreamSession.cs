using Cntryl.Fitz.Runtime;

namespace Cntryl.Fitz.Domains.Stream;

/// <summary>
/// A session that remembers its route, for a client whose spans record routes or match them
/// against templates. Other sessions do not pay for the reference.
/// </summary>
sealed class RoutedStreamSession(
    Func<ushort, ReadOnlyMemory<byte>, CancellationToken, ValueTask<ReadOnlyMemory<byte>>> request,
    ulong sessionId,
    Func<Action, IDisposable>? registerOnDisconnect,
    HandleContext context,
    string route
) : StreamSession(request, sessionId, registerOnDisconnect, context)
{
    private protected override string? ObservedRoute => route;
}
