using System.Threading.Channels;
using Cntryl.Fitz.Protocol;

namespace Cntryl.Fitz.Core.Tests.Unit;

/// <summary>Lets a test await the frames a client writes, in order, instead of polling for them.</summary>
sealed class SentFrameReader
{
    static readonly TimeSpan Deadline = TimeSpan.FromSeconds(10);

    readonly Channel<Frame> _frames = Channel.CreateUnbounded<Frame>();
    readonly TestQueuedTransport _transport;

    internal SentFrameReader(TestQueuedTransport transport)
    {
        _transport = transport;
        transport.AfterSend = count => _frames.Writer.TryWrite(FrameCodec.DecodeStrict(transport.SentFrames[count - 1]));
    }

    /// <summary>Waits for the next frame of one type, skipping frames of other types.</summary>
    /// <param name="messageType">The message type to wait for.</param>
    /// <returns>The frame, or a test failure if the client does not send one.</returns>
    internal async Task<Frame> NextAsync(ushort messageType)
    {
        using var deadline = new CancellationTokenSource(Deadline);

        try
        {
            while (true)
            {
                var frame = await _frames.Reader.ReadAsync(deadline.Token);

                if (frame.MessageType == messageType)
                    return frame;
            }
        }
        catch (OperationCanceledException)
        {
            Assert.Fail($"The client did not send a frame of message type {messageType}.");
            throw;
        }
    }

    /// <summary>Counts every frame of one type written so far.</summary>
    /// <param name="messageType">The message type to count.</param>
    /// <returns>The number of frames.</returns>
    internal int Count(ushort messageType) =>
        _transport.SentFrames.Count(frame => FrameCodec.DecodeStrict(frame).MessageType == messageType);
}
