using System.Net.WebSockets;
using System.Text;

namespace Cntryl.Fitz.Core.Tests.Unit;

/// <summary>
/// A socket whose sends stay pending until released. It reads the caller's memory only then, as a
/// native socket may while a control frame is being written.
/// </summary>
sealed class GatedWebSocket : WebSocket
{
    WebSocketState _state = WebSocketState.Open;

    internal TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    internal TaskCompletionSource Aborted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    internal List<string> Sent { get; } = [];

    /// <summary>Whether the peer answers a close frame.</summary>
    internal bool AnswersClose { get; init; } = true;

    public override WebSocketCloseStatus? CloseStatus => null;
    public override string? CloseStatusDescription => null;
    public override WebSocketState State => _state;
    public override string? SubProtocol => null;

    public override async Task SendAsync(
        ArraySegment<byte> buffer,
        WebSocketMessageType messageType,
        bool endOfMessage,
        CancellationToken cancellationToken
    )
    {
        var finished = await Task.WhenAny(Release.Task, Aborted.Task).WaitAsync(cancellationToken);

        if (finished == Aborted.Task)
        {
            throw new WebSocketException(WebSocketError.ConnectionClosedPrematurely);
        }

        await finished;
        Sent.Add(Encoding.UTF8.GetString(buffer));
    }

    public override async Task CloseAsync(
        WebSocketCloseStatus closeStatus,
        string? statusDescription,
        CancellationToken cancellationToken
    )
    {
        if (!AnswersClose)
        {
            await Aborted.Task.WaitAsync(cancellationToken);
        }

        _state = WebSocketState.Closed;
    }

    public override Task CloseOutputAsync(
        WebSocketCloseStatus closeStatus,
        string? statusDescription,
        CancellationToken cancellationToken
    ) => CloseAsync(closeStatus, statusDescription, cancellationToken);

    public override Task<WebSocketReceiveResult> ReceiveAsync(ArraySegment<byte> buffer, CancellationToken cancellationToken) =>
        throw new NotSupportedException();

    public override void Abort()
    {
        _state = WebSocketState.Aborted;
        Aborted.TrySetResult();
    }

    public override void Dispose() => Abort();
}
